package main

import (
	"flag"
	"fmt"
	"net/rpc"
	"strings"
)

// Raft RPC types (must match raft package)
type SubmitCommandArgs struct {
	Command string
}

type SubmitCommandReply struct {
	Success  bool
	LeaderId string
}

// KV Query RPC types (must match kv_store package)
type QueryArgs struct {
	Key string
}

type QueryReply struct {
	Value string
	Found bool
}

// node represents a cluster member with both its raft and kv ports
type node struct {
	host     string
	raftPort string
	kvPort   string
}

// parseNodes parses "host:raftport:kvport,..." into a slice of nodes.
// Shorthand: "8000:9000" is treated as "localhost:8000:9000".
func parseNodes(raw string) []node {
	var nodes []node
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.Split(entry, ":")
		switch len(parts) {
		case 2: // raftport:kvport
			nodes = append(nodes, node{host: "localhost", raftPort: parts[0], kvPort: parts[1]})
		case 3: // host:raftport:kvport
			nodes = append(nodes, node{host: parts[0], raftPort: parts[1], kvPort: parts[2]})
		default:
			fmt.Printf("Warning: skipping invalid node entry %q (expected host:raftport:kvport)\n", entry)
		}
	}
	return nodes
}

func main() {
	nodesFlag := flag.String("nodes", "8000:9000,8001:9001,8002:9002", "Cluster nodes as raftport:kvport or host:raftport:kvport (comma-separated)")
	cmd := flag.String("cmd", "", "Command: SET key value | GET key | DELETE key")
	flag.Parse()

	if *cmd == "" {
		fmt.Println("Usage: client -nodes \"8000:9000,8001:9001,8002:9002\" -cmd \"SET key value\"")
		fmt.Println("       client -nodes \"8000:9000,8001:9001,8002:9002\" -cmd \"GET key\"")
		fmt.Println("       client -nodes \"8000:9000,8001:9001,8002:9002\" -cmd \"DELETE key\"")
		return
	}

	nodes := parseNodes(*nodesFlag)
	if len(nodes) == 0 {
		fmt.Println("Error: no valid nodes provided")
		return
	}

	// build a lookup from raft port → node (for leader redirects)
	raftToNode := make(map[string]node)
	for _, n := range nodes {
		raftToNode[n.raftPort] = n
	}

	cmdParts := strings.Fields(*cmd)
	op := strings.ToUpper(cmdParts[0])

	if op == "GET" {
		if len(cmdParts) < 2 {
			fmt.Println("Usage: GET key")
			return
		}
		// Try each node's KV server until one responds
		for _, n := range nodes {
			addr := n.host + ":" + n.kvPort
			client, err := rpc.Dial("tcp", addr)
			if err != nil {
				continue
			}
			args := &QueryArgs{Key: cmdParts[1]}
			reply := &QueryReply{}
			err = client.Call("KVServer.Query", args, reply)
			client.Close()
			if err != nil {
				continue
			}
			if reply.Found {
				fmt.Println(reply.Value)
			} else {
				fmt.Println("(not found)")
			}
			return
		}
		fmt.Println("Error: could not reach any node")
		return
	}

	// SET / DELETE — find the leader automatically
	tried := make(map[string]bool)
	current := nodes[0] // start with the first node

	for attempts := 0; attempts < len(nodes)+1; attempts++ {
		addr := current.host + ":" + current.raftPort
		if tried[addr] {
			// we've looped back, try next untried node
			found := false
			for _, n := range nodes {
				a := n.host + ":" + n.raftPort
				if !tried[a] {
					current = n
					found = true
					break
				}
			}
			if !found {
				break
			}
		}

		addr = current.host + ":" + current.raftPort
		tried[addr] = true

		client, err := rpc.Dial("tcp", addr)
		if err != nil {
			continue // node is down, try another
		}

		args := &SubmitCommandArgs{Command: *cmd}
		reply := &SubmitCommandReply{}
		err = client.Call("RaftNode.SubmitCommand", args, reply)
		client.Close()

		if err != nil {
			continue
		}

		if reply.Success {
			fmt.Println("OK")
			return
		}

		// Not the leader — follow redirect if we got a leader hint
		if reply.LeaderId != "" {
			if n, ok := raftToNode[reply.LeaderId]; ok {
				current = n
				continue
			}
		}
	}

	fmt.Println("FAILED: could not find a leader (cluster may be electing)")
}
