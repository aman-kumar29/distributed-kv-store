package main

import (
	"flag"
	"fmt"
	"net"
	"net/rpc"
	"raft/raft"
	"strings"
)

func main() {
	port := flag.String("port", "8000", "Raft port to listen on")
	kvport := flag.String("kvport", "9000", "KV query server port")
	peers := flag.String("peers", "", "Comma-separated list of peer Raft ports")
	flag.Parse()

	peerList := []string{}
	for _, peer := range strings.Split(*peers, ",") {
		peer = strings.TrimSpace(peer)
		if peer == "" || peer == *port {
			continue
		}
		peerList = append(peerList, peer)
	}

	raft.Logger.Printf("Starting KV-Raft node on port: %s", *port)
	fmt.Printf("Peers: %v\n", peerList)

	// 1. Create the KV store (state machine)
	store := NewKVStore()

	// 2. Create the Raft node
	node := raft.NewRaftNode(*port, peerList)

	// 3. Wire them together: Raft calls store.Apply when entries are committed
	node.OnApply = store.Apply

	// 4. Start Raft RPC server
	rpc.Register(node)
	listener, err := net.Listen("tcp", ":"+*port)
	if err != nil {
		raft.Logger.Fatal("Raft listen error:", err)
	}
	go rpc.Accept(listener)

	// 5. Start KV query server
	if err := StartKVServer(store, *kvport); err != nil {
		raft.Logger.Fatal(err)
	}

	// 6. Start Raft main loop
	stop := make(chan struct{})
	go node.Run(stop)

	select {} // block forever
}
