// appendEntries.go - Log Replication & Heartbeat Mechanism for Raft
//
// This file implements the core log replication protocol:
// 1. AppendEntries RPC Handler - Processes incoming log entries from leader
// 2. sendAppendEntries - Leader sends log entries to a specific peer
// 3. advanceCommitIndex - Leader commits entries replicated on majority
// 4. startHeartbeat - Periodic heartbeat goroutine (leader only)
//
// Key Invariants:
// - Log Matching Property: If two logs contain an entry with the same index and term,
//   then the logs are identical in all entries up through that index.
// - Leader Append-Only: A leader never overwrites or deletes entries in its log.
// - Commit Safety: Only entries from the current term can advance commitIndex.
//
// Data Flow:
//   Leader                          Follower
//     |                                |
//     |--AppendEntries(entries[])----->|
//     |                                | (validates prevLog, appends)
//     |<-------Ack/Nack + Term---------|
//     |                                |
//     | (if majority Ack, commit)      |

package raft

import (
	"net"
	"net/rpc"
	"time"
)

// AppendEntriesArgs contains arguments for the AppendEntries RPC.
// This RPC serves dual purpose: (1) heartbeat, (2) log replication.
type AppendEntriesArgs struct {
	LeaderId string // Leader's ID so follower can redirect clients
	Term     int    // Leader's term - used for leader legitimacy check

	// Log consistency check fields (Log Matching Property):
	PrevLogIndex int // Index of log entry immediately preceding new ones (0 if none)
	PrevLogTerm  int // Term of prevLogIndex entry (used to detect divergence)

	// Payload:
	Entries      []LogEntry // Log entries to store (empty for heartbeat)
	LeaderCommit int        // Leader's commitIndex - tells follower what's safe to apply
}

// AppendEntriesReply contains the response to an AppendEntries RPC.
type AppendEntriesReply struct {
	Ack  bool // Success: true if follower contained entry matching prevLogIndex/prevLogTerm
	Term int  // Follower's currentTerm - for leader to update itself if stale

	// Optimization fields for accelerated log backtracking (not in original Raft paper):
	// Instead of decrementing nextIndex by 1, leader can skip entire conflicting terms
	ConflictIndex int // First index of the conflicting term (for fast rollback)
	ConflictTerm  int // Term of the conflicting entry at prevLogIndex
}

// AppendEntries is the RPC handler for log replication requests.
// Invoked by leader to: (1) replicate log entries, (2) send heartbeats.
//
// Implements Raft Paper Figure 2 - AppendEntries RPC Receiver Implementation:
//  1. Reply false if term < currentTerm
//  2. Reply false if log doesn't contain entry at prevLogIndex with prevLogTerm
//  3. If existing entry conflicts with new one, delete it and all following
//  4. Append any new entries not already in the log
//  5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
//
// Complexity: O(n) where n = number of entries to append + conflict search depth
func (node *RaftNode) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	node.mu.Lock()
	defer node.mu.Unlock()

	reply.Term = node.currentTerm // Always include current term in reply for leader to update itself if stale
	reply.Ack = false             // Default to false, set to true at end if all checks pass
	// RULE 1: Term validity check (§5.1)

	// Reject RPCs from stale leaders. A leader in an old term has been superseded.
	// This prevents partitioned old leaders from corrupting the log.
	if args.Term < node.currentTerm {
		return nil
	}

	node.resetElectionTimer() // Valid RPC from leader resets election timer (proves leader is alive)
	node.leaderId = args.LeaderId // track who the leader is for client redirects

	// RULE 2: Term update and state transition

	// If we see a higher term, our term is stale. Update and convert to follower.
	// This handles: candidates seeing new leader, old leaders rejoining cluster.
	if args.Term > node.currentTerm {
		if err := node.becomeFollower(args.Term); err != nil {
			return err
		}
	}

	// Even if terms are equal, a valid AppendEntries means there's a legitimate leader.
	// Candidates must step down; this node should be a follower.
	if node.state != FOLLOWER {
		if err := node.becomeFollower(node.currentTerm); err != nil {
			return err
		}
	}

	reply.Term = node.currentTerm

	// ========================================================================
	// RULE 3: Log consistency check (Log Matching Property - §5.3)
	// ========================================================================
	// Verify that our log contains an entry at prevLogIndex with matching prevLogTerm.
	// This ensures logs are identical up to prevLogIndex before we append new entries.
	//
	// Case A: prevLogIndex > len(logs) → We're missing entries (lagging follower)
	// Case B: logs[prevLogIndex].Term != prevLogTerm → Divergent history (need backtrack)
	if args.PrevLogIndex > 0 {
		// Case A: Log is too short - we don't have prevLogIndex entry
		// Tell leader to start from where our log ends
		if args.PrevLogIndex > len(node.logs) {
			reply.ConflictIndex = len(node.logs) + 1 // Next index we need
			reply.ConflictTerm = 0                   // 0 indicates "log too short"
			Logger.Println("Node", node.Id, "rejected AppendEntries: missing logs. Have:", len(node.logs), "Need:", args.PrevLogIndex)
			return nil
		}

		// Case B: Entry exists but term doesn't match - divergent histories
		// Need to find where our logs diverged and backtrack
		if node.logs[args.PrevLogIndex-1].Term != args.PrevLogTerm {
			conflictTerm := node.logs[args.PrevLogIndex-1].Term

			// Optimization: Find first index of the conflicting term.
			// This allows leader to skip entire term in one round-trip (vs decrement by 1).
			// Scan backwards to find where this term starts in our log.
			conflictIndex := args.PrevLogIndex
			for i := args.PrevLogIndex - 2; i >= 0; i-- {
				if node.logs[i].Term != conflictTerm {
					break
				}
				conflictIndex = i + 1 // Convert 0-indexed to 1-indexed
			}

			reply.ConflictTerm = conflictTerm
			reply.ConflictIndex = conflictIndex
			Logger.Println("Node", node.Id, "rejected AppendEntries: term mismatch at index", args.PrevLogIndex)
			return nil
		}
	}

	// ========================================================================
	// RULE 4: Append new entries (§5.3)
	// ========================================================================
	// If we reach here, logs are consistent up to prevLogIndex.
	// Truncate any conflicting entries (from prevLogIndex onwards) and append new ones.
	// Note: Truncation handles case where follower has extra entries from old leader.
	if len(args.Entries) > 0 {
		for i, entry := range args.Entries {
			localIndex := args.PrevLogIndex + i + 1

			if localIndex <= len(node.logs) {
				if node.logs[localIndex-1].Term != entry.Term {
					node.logs = node.logs[:localIndex-1]
					node.logs = append(node.logs, args.Entries[i:]...)
					Logger.Println("Node", node.Id, "replaced conflicting log suffix from index", localIndex, "total logs now:", len(node.logs))
					break
				}
				continue
			}

			node.logs = append(node.logs, args.Entries[i:]...)
			Logger.Println("Node", node.Id, "appended", len(args.Entries[i:]), "entries. Total logs now:", len(node.logs))
			break
		}
		if err := node.persist(); err != nil {
			return err
		}
	}

	// ========================================================================
	// RULE 5: Update commitIndex (§5.3)
	// ========================================================================
	// Leader's commitIndex tells us what's safe to apply to state machine.
	// We can only commit up to what we actually have in our log.
	// commitIndex = min(leaderCommit, len(logs))
	if args.LeaderCommit > node.commitIndex {
		node.commitIndex = args.LeaderCommit
		if node.commitIndex > len(node.logs) {
			node.commitIndex = len(node.logs)
		}
		Logger.Println("Node", node.Id, "updated commitIndex to", node.commitIndex)
	}

	// ========================================================================
	// Success - acknowledge the AppendEntries
	// ========================================================================
	reply.Ack = true

	return nil
}

// sendAppendEntries sends an AppendEntries RPC to a single peer.
// Called by: Leader (from heartbeat goroutine or after receiving client command)
//
// This function implements the sender side of log replication:
// 1. Build AppendEntries args using nextIndex[peer] to determine what to send
// 2. Send RPC and process response
// 3. On success: advance nextIndex and matchIndex for this peer
// 4. On failure: backtrack nextIndex using conflict info for faster convergence
//
// Thread safety:
// - Acquires lock to read state, releases before RPC (to avoid blocking)
// - Re-acquires lock to process response (state may have changed!)
//
// Note: This runs in a goroutine per peer, called from startHeartbeat()
func (node *RaftNode) sendAppendEntries(peer string) {
	// ========================================================================
	// STEP 1: Establish RPC connection
	// ========================================================================
	conn, err := net.DialTimeout("tcp", "localhost:"+peer, 500*time.Millisecond)
	if err != nil {
		// Peer unreachable - could be crashed or network partition.
		// Heartbeat will retry; log replication will resume when peer returns.
		Logger.Println("Error dialing peer for AppendEntries", peer, ":", err)
		return
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	// ========================================================================
	// STEP 2: Snapshot current state under lock
	// ========================================================================
	// Copy state to avoid holding lock during RPC (which could take 100s of ms).
	// This is a critical optimization for distributed systems.
	node.mu.Lock()
	term := node.currentTerm
	nextIdx := node.nextIndex[peer] // Index of next entry to send to this peer
	logsCopy := make([]LogEntry, len(node.logs))
	copy(logsCopy, node.logs) // Deep copy to avoid data races
	commitIdx := node.commitIndex
	node.mu.Unlock()

	// ========================================================================
	// STEP 3: Compute prevLogIndex and prevLogTerm
	// ========================================================================
	// prevLogIndex: index of entry immediately before the ones we're sending
	// prevLogTerm: term of that entry (for log matching check)
	//
	// Example: If nextIdx=5, we send entries[5:], and prevLogIndex=4
	//          Follower must have entry at index 4 with matching term
	prevLogIndex := nextIdx - 1
	prevLogTerm := 0
	if prevLogIndex > 0 && prevLogIndex <= len(logsCopy) {
		prevLogTerm = logsCopy[prevLogIndex-1].Term // Convert to 0-indexed: entry at index 4 is logsCopy[3]
	}

	// ========================================================================
	// STEP 4: Extract entries to send
	// ========================================================================
	// Send all entries from nextIndex onwards.
	// For heartbeats (peer is caught up), this slice will be empty.
	var entriesToSend []LogEntry

	if nextIdx <= len(logsCopy) {
		// Example: nextIdx=3, logs=[a,b,c,d,e] → send [c,d,e] (indices 3,4,5)
		entriesToSend = logsCopy[nextIdx-1:]
	}

	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     node.Id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entriesToSend, // Empty slice for heartbeat, non-empty for replication
		LeaderCommit: commitIdx,     // Tell follower what's safe to apply
	}

	reply := &AppendEntriesReply{}

	// ========================================================================
	// STEP 5: Send RPC
	// ========================================================================
	err = client.Call("RaftNode.AppendEntries", args, reply)
	if err != nil {
		Logger.Println("Error calling AppendEntries on peer", peer, ":", err)
		return
	}

	// ========================================================================
	// STEP 6: Handle stale term response
	// ========================================================================

	node.mu.Lock()
	defer node.mu.Unlock()

	// If peer has higher term, we're a stale leader. Step down immediately.
	// This handles network partitions where a new leader was elected.
	if reply.Term > node.currentTerm {
		if err := node.becomeFollower(reply.Term); err != nil {
			Logger.Println("Error persisting state in sendAppendEntries:", err)
		}
		Logger.Println("Node", node.Id, "converting to follower from", node.state, "for term", args.Term)
		return
	}

	// ========================================================================
	// STEP 7: Validate we're still leader in same term
	// ========================================================================
	// State could have changed while RPC was in flight (e.g., we stepped down).
	// Ignore stale responses to avoid corrupting state.
	if node.state != LEADER || term != node.currentTerm {
		return
	}

	// ========================================================================
	// STEP 8: Process reply - update nextIndex and matchIndex
	// ========================================================================
	if reply.Ack {
		// SUCCESS: Follower accepted entries. Update tracking indices.
		// nextIndex[peer] = nextIdx + len(entries sent)
		// matchIndex[peer] = nextIndex[peer] - 1 (highest index replicated)
		matchedUpTo := prevLogIndex + len(entriesToSend)
		newNextIndex := matchedUpTo + 1
		if newNextIndex > node.nextIndex[peer] {
			node.nextIndex[peer] = newNextIndex
		}
		if matchedUpTo > node.matchIndex[peer] {
			node.matchIndex[peer] = matchedUpTo
			Logger.Println("Node", node.Id, "- peer", peer, "now has matchIndex:", node.matchIndex[peer])
		}
	} else {
		// FAILURE: Log inconsistency detected. Backtrack nextIndex.
		// Use conflict info for accelerated backtracking (skip entire terms).
		//
		// ConflictTerm > 0: Follower has entry with different term
		//   → Jump to follower's ConflictIndex (first entry of that term)
		// ConflictTerm = 0: Follower's log is too short
		//   → ConflictIndex tells us where follower's log ends
		if reply.ConflictTerm > 0 {
			fallbackIndex := reply.ConflictIndex
			node.nextIndex[peer] = fallbackIndex
			for i := len(node.logs) - 1; i >= 0; i-- {
				if node.logs[i].Term == reply.ConflictTerm {
					node.nextIndex[peer] = i + 2
					break
				}
			}
		} else {
			node.nextIndex[peer] = reply.ConflictIndex
		}

		// Safety: nextIndex must be >= 1 (log indices are 1-based)
		if node.nextIndex[peer] < 1 {
			node.nextIndex[peer] = 1
		}

		Logger.Println("Node", node.Id, "AppendEntries rejected by peer", peer, "backtracking nextIndex to", node.nextIndex[peer])
	}

	// ========================================================================
	// STEP 9: Try to advance commit index
	// ========================================================================
	// After updating matchIndex, check if we can commit more entries.
	node.advanceCommitIndex()
}

// advanceCommitIndex attempts to commit entries that have been replicated on a majority.
// Called by: Leader after successful AppendEntries responses.
//
// Raft Commit Rule (§5.4.2):
//   - A log entry is committed once replicated on a majority of servers.
//   - CRITICAL SAFETY: Only commit entries from the CURRENT term.
//     (Entries from previous terms are committed indirectly when a current-term entry commits)
//
// This prevents the "Figure 8" scenario from the Raft paper where committing
// entries from old terms can lead to inconsistency after leader changes.
//
// Algorithm:
// - Iterate N from the highest log index down to current commitIndex+1
// - For each N, count how many peers have matchIndex >= N
// - If majority AND entry N is from current term → commit
//
// Complexity: O(len(logs) * len(peers)) in worst case, typically O(1) in steady state
func (node *RaftNode) advanceCommitIndex() {
	// Only leader can advance commitIndex
	if node.state != LEADER {
		return
	}

	// Try to find the highest N where:
	// 1. N > commitIndex (not already committed)
	// 2. the majority of matchIndex[peer] >= N (replicated on majority)
	// 3. logs[N].Term == currentTerm (safety check - only commit current term entries)
	for N := len(node.logs); N > node.commitIndex; N-- {
		replicaCount := 1 // Count self (leader has all its own entries)

		for _, peer := range node.peers {
			if node.matchIndex[peer] >= N {
				replicaCount++
			}
		}

		// Majority check: replicaCount > total_nodes / 2
		// With 5 nodes: need > 2.5 = 3 nodes
		// With 3 nodes: need > 1.5 = 2 nodes
		//
		// SAFETY: logs[N-1].Term == currentTerm ensures we only commit current term entries.
		// Previous term entries get committed when a current term entry after them commits.
		if replicaCount > (len(node.peers)+1)/2 && node.logs[N-1].Term == node.currentTerm {
			node.commitIndex = N
			Logger.Println("Node", node.Id, "advanced commitIndex to", node.commitIndex)
			return
		}
	}
}

// startHeartbeat runs the leader's heartbeat loop.
// Called by: becomeLeader() - starts a goroutine with this function.
//
// Purpose:
// 1. Prevent election timeouts on followers (maintain leadership)
// 2. Replicate new log entries to followers
// 3. Propagate commitIndex updates to followers
//
// Heartbeats are AppendEntries RPCs with empty Entries[] slice.
// The LeaderCommit field still gets sent, allowing followers to advance their commitIndex.
//
// Timing:
// - Heartbeat interval: 100ms (must be << election timeout to prevent spurious elections)
// - Election timeout: 150-300ms (configured in election.go)
// - Rule of thumb: heartbeat interval ≤ election_timeout / 3
//
// Shutdown:
// - Stops when 'stop' channel is closed (triggered by becomeFollower())
// - Ticker is properly cleaned up via defer
func (node *RaftNode) startHeartbeat(stop <-chan struct{}) {
	// 100ms heartbeat interval - sends AppendEntries to all peers periodically
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop() // Clean up ticker when goroutine exits

	for {
		select {
		case <-ticker.C:
			// Send AppendEntries to all peers in parallel (non-blocking)
			// Each peer gets its own goroutine to avoid one slow peer blocking others
			for _, peer := range node.peers {
				go node.sendAppendEntries(peer)
			}
		case <-stop:
			// Leader stepped down - stop sending heartbeats
			return
		}
	}
}
