package raft

import "time"

type SubmitCommandArgs struct {
	Command string
}

type SubmitCommandReply struct {
	Success  bool
	LeaderId string // so client can redirect if this node isn't leader
}

func (node *RaftNode) SubmitCommand(args *SubmitCommandArgs, reply *SubmitCommandReply) error {
	node.mu.Lock()

	if node.state != LEADER {
		reply.Success = false
		reply.LeaderId = node.leaderId
		return nil
	}

	entry := LogEntry{
		Term:    node.currentTerm,
		Command: args.Command,
		Index:   len(node.logs) + 1,
	}
	node.logs = append(node.logs, entry)
	if err := node.persist(); err != nil {
		return err
	}

	entryIndex := entry.Index

	node.mu.Unlock()

	timeout := time.After(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)

	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			node.mu.Lock()
			if node.commitIndex >= entryIndex {
				node.mu.Unlock()
				reply.Success = true
				return nil
			}
			if node.state != LEADER {
				// we lost leadership while waiting
				node.mu.Unlock()
				reply.Success = false
				return nil
			}
			node.mu.Unlock()

		case <-timeout:
			reply.Success = false
			return nil
		}
	}
}
