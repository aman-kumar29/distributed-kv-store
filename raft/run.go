package raft

import "time"

func (node *RaftNode) Run(stop <-chan struct{}) {
	if node.state == LEADER {
		Logger.Println("Node", node.Id, "is starting as leader for term", node.currentTerm)
	}

	node.mu.Lock()
	if node.electionTimer == nil {
		node.electionTimer = time.NewTimer(time.Duration(node.electionTimeout) * time.Millisecond)
	}
	node.mu.Unlock()

	// NEW: Ticker for applying committed entries
	applyTicker := time.NewTicker(50 * time.Millisecond)
	defer applyTicker.Stop()

	for {
		select {
		case <-node.electionTimer.C:
			Logger.Println("No leader detected by node", node.Id, "Election Begins. Becoming candidate")
			node.mu.Lock()
			if node.state != LEADER {
				node.mu.Unlock()
				node.startElection()
			} else {
				node.mu.Unlock()
			}

		case <-applyTicker.C:
			node.applyCommittedEntries()

		case <-stop:
			Logger.Println("Stopping node:", node.Id)
			node.mu.Lock()
			if node.heartbeatStop != nil {
				close(node.heartbeatStop)
			}
			node.mu.Unlock()
			return
		}
	}
}

func (node *RaftNode) applyCommittedEntries() {
	node.mu.Lock()
	defer node.mu.Unlock()

	applied := false
	for node.lastApplied < node.commitIndex {
		node.lastApplied++
		entry := node.logs[node.lastApplied-1]
		if node.OnApply != nil {
			result := node.OnApply(entry.Command)
			Logger.Println("Node", node.Id, "APPLIED entry:", entry.Command, "=> result:", result, "at index:", entry.Index, "term:", entry.Term)
		} else {
			Logger.Println("Node", node.Id, "APPLIED entry:", entry.Command, "at index:", entry.Index, "term:", entry.Term)
		}
		applied = true
	}
	if applied {
		if err := node.persist(); err != nil {
			Logger.Println("Error persisting after apply:", err)
		}
	}
}
