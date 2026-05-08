// election.go - Leader Election Logic for Raft Consensus Algorithm
//
// This file implements the leader election mechanism:
// 1. RequestVote RPC - handled by nodes receiving vote requests
// 2. sendRequestVote - sends vote requests to peers
// 3. startElection - initiates an election when timeout fires
// 4. Timer management - election timeout handling
//
// Election Flow:
//   FOLLOWER --[timeout]--> CANDIDATE --[majority votes]--> LEADER
//       ^                       |
//       |_____[higher term]_____|

package raft

import (
	"math/rand"
	"net"
	"net/rpc"
	"time"
)

// RequestVoteArgs contains the arguments sent by a candidate requesting votes
// Sent from: Candidate
// Sent to: All other nodes (peers)
type RequestVoteArgs struct {
	Term         int    // Candidate's current term (used to compare who is more up-to-date)
	CandidateId  string // ID (port) of candidate requesting the vote
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply contains the response to a RequestVote RPC
type RequestVoteReply struct {
	Term        int  // Responder's current term (so candidate can update itself if stale)
	VoteGranted bool // True if the responder voted for this candidate
}

func (node *RaftNode) lastLogInfo() (int, int) {
	lastLogIndex := len(node.logs)
	lastLogTerm := 0
	if lastLogIndex > 0 {
		lastLogTerm = node.logs[lastLogIndex-1].Term
	}
	return lastLogIndex, lastLogTerm
}

func isLogUpToDate(candidateLastLogIndex int, candidateLastLogTerm int, localLastLogIndex int, localLastLogTerm int) bool {
	if candidateLastLogTerm != localLastLogTerm {
		return candidateLastLogTerm > localLastLogTerm
	}
	return candidateLastLogIndex >= localLastLogIndex
}

// RequestVote is the RPC handler for vote requests (runs on the node RECEIVING the request)
//
// Raft Rules for granting votes:
// 1. Reject if candidate's term < my current term (stale candidate)
// 2. If candidate's term > my term, I'm stale - become follower first
// 3. Grant vote if: (a) haven't voted this term, OR (b) already voted for this candidate
// 4. Only one vote per term per node (prevents split-brain)
func (node *RaftNode) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	node.mu.Lock()
	defer node.mu.Unlock()

	// Rule 1: Reject stale candidates
	// If the candidate is in an older term, they shouldn't be running for election
	if args.Term < node.currentTerm {
		reply.VoteGranted = false
		reply.Term = node.currentTerm
		return nil
	}

	// Rule 2: Step down if we see a higher term
	// This ensures nodes with outdated terms recognize newer leaders/candidates
	if args.Term > node.currentTerm {
		if err := node.becomeFollower(args.Term); err != nil {
			return err
		}
	}

	lastLogIndex, lastLogTerm := node.lastLogInfo()
	upToDate := isLogUpToDate(args.LastLogIndex, args.LastLogTerm, lastLogIndex, lastLogTerm)

	// Rule 3: Grant vote if we haven't voted yet OR we already voted for this candidate
	// The second condition handles RPC retries (idempotent voting)
	if (node.votedFor == "" || node.votedFor == args.CandidateId) && upToDate {
		node.votedFor = args.CandidateId
		if err := node.persist(); err != nil {
			return err
		}
		reply.VoteGranted = true
		// Reset election timer when granting vote - gives the candidate time to win
		node.resetElectionTimer()
		Logger.Println("Node", node.Id, "voted for", args.CandidateId, "for term", args.Term)
	} else {
		// Already voted for someone else this term - deny
		reply.VoteGranted = false
	}

	reply.Term = node.currentTerm
	return nil
}

// sendRequestVote sends a RequestVote RPC to a single peer
// Called by: Candidate (from startElection, one goroutine per peer)
//
// Flow:
// 1. Dial the peer via RPC
// 2. Send RequestVote with our term and ID
// 3. Process the reply:
//   - If peer has higher term → we're stale, become follower
//   - If vote granted → increment vote count
//   - If majority reached → become leader!
func (node *RaftNode) sendRequestVote(peer string) {
	// Step 1: Establish RPC connection to peer (with timeout to avoid hanging)
	conn, err := net.DialTimeout("tcp", "localhost:"+peer, 500*time.Millisecond)
	if err != nil {
		// Peer might be down - that's OK, we can still win with other votes
		Logger.Println("Error dialing peer while requesting vote:", peer, ":", err)
		return
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	// Step 2: Build the request (grab current term under lock)
	node.mu.Lock()
	term := node.currentTerm
	lastLogIndex, lastLogTerm := node.lastLogInfo()
	node.mu.Unlock()

	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  node.Id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}
	reply := &RequestVoteReply{}

	// Step 3: Make the RPC call
	err = client.Call("RaftNode.RequestVote", args, reply)
	if err != nil {
		Logger.Println("Error calling RequestVote on peer", peer, ":", err)
		return
	}
	Logger.Println("Node", node.Id, "received vote reply from", peer, "for term", term, "VoteGranted:", reply.VoteGranted)

	// Step 4: Process the reply
	node.mu.Lock()
	defer node.mu.Unlock()

	// Safety check: If peer has a higher term, we're outdated
	// We must step down immediately - there might be a newer leader
	if reply.Term > node.currentTerm {
		if err := node.becomeFollower(reply.Term); err != nil {
			Logger.Println("Error persisting state in sendRequestVote:", err)
		}
		return // No point counting votes anymore
	}

	// Only count vote if we're still a candidate
	// (We might have already become leader or stepped down)
	if !reply.VoteGranted {
		Logger.Println("Node", node.Id, "vote DENIED by", peer, "for term", term, "(peer term:", reply.Term, ")")
		return
	}
	if reply.VoteGranted && node.state == CANDIDATE && term == node.currentTerm {
		node.votesReceived++

		// Majority calculation: for N nodes, need > N/2 votes
		// With 3 nodes: need > 1.5 = 2 votes (self + 1 peer)
		// With 5 nodes: need > 2.5 = 3 votes (self + 2 peers)
		totalNodes := len(node.peers) + 1
		majorityNeeded := (totalNodes / 2) + 1
		Logger.Println("Node", node.Id, "received vote from", peer, "votes:", node.votesReceived, "majority needed:", majorityNeeded)

		if node.votesReceived >= majorityNeeded {
			Logger.Println("Node", node.Id, "WON ELECTION with", node.votesReceived, "votes!")
			node.becomeLeader()
		}
	}
}

// startElection initiates a new election
// Called when: Election timeout fires (no heartbeat from leader)
//
// Steps (from Raft paper):
// 1. Transition to CANDIDATE state
// 2. Increment currentTerm (new election = new term)
// 3. Vote for self
// 4. Reset election timer (in case we need to retry)
// 5. Send RequestVote RPCs to all peers in parallel
func (node *RaftNode) startElection() {
	node.mu.Lock()
	defer node.mu.Unlock()

	// Step 1: Become a candidate
	node.state = CANDIDATE

	// Step 2: Increment term - each election has a unique term number
	node.currentTerm++

	// Step 3: Vote for ourselves (candidates always vote for themselves)
	node.votedFor = node.Id
	node.votesReceived = 1 // Our own vote
	if err := node.persist(); err != nil {
		Logger.Println("Error persisting state in startElection:", err)
		node.state = FOLLOWER
		node.resetElectionTimer()
		return
	}

	// Step 4: Reset election timer
	// This prevents immediate re-election if voting takes time
	// The timer drain pattern ensures no stale timer events
	node.resetElectionTimer()

	Logger.Println("Node", node.Id, "starting election for term", node.currentTerm)

	totalNodes := len(node.peers) + 1
	majorityNeeded := (totalNodes / 2) + 1
	if node.votesReceived >= majorityNeeded {
		node.becomeLeader()
		return
	}

	// Step 5: Request votes from all peers in parallel
	// Using goroutines so we don't block waiting for slow/dead peers
	for _, peer := range node.peers {
		go node.sendRequestVote(peer)
	}
}

// =============================================================================
// TIMER MANAGEMENT
// =============================================================================

// resetElectionTimer resets the election timeout to a new random value
//
// Why random timeout?
// - Prevents all nodes from timing out simultaneously (split vote)
// - Range: 150ms to (150 + ELECTION_TIMEOUT)ms
// - Randomness ensures one node usually times out first and wins
//
// Called when:
// - Receiving valid AppendEntries (heartbeat) from leader
// - Granting a vote to a candidate
// - Starting a new election
func (node *RaftNode) resetElectionTimer() {
	duration := time.Duration(rand.Intn(ELECTION_TIMEOUT)+150) * time.Millisecond
	if node.electionTimer == nil {
		node.electionTimer = time.NewTimer(duration)
		return
	}

	// Drain any pending timer event to avoid race conditions
	// Pattern: Stop() returns false if timer already fired, then drain channel
	if !node.electionTimer.Stop() {
		select {
		case <-node.electionTimer.C:
			// Timer had fired, drained the channel
		default:
			// Timer hadn't fired, nothing to drain
		}
	}
	// Reset with random duration: 150ms + random(0 to ELECTION_TIMEOUT)ms
	node.electionTimer.Reset(duration)
}

// stopElectionTimer stops the election timer (used when becoming leader)
// Leaders don't need election timeouts - they send heartbeats instead
func (node *RaftNode) stopElectionTimer() {
	if node.electionTimer != nil {
		node.electionTimer.Stop()
	}
}
