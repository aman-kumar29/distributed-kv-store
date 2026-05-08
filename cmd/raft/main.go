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
	port := flag.String("port", "8000", "Port to listen on")
	peers := flag.String("peers", "", "Comma Separated list of peer ports")

	flag.Parse()
	peerList := []string{}
	for _, peer := range strings.Split(*peers, ",") {
		peer = strings.TrimSpace(peer)
		if peer == "" || peer == *port {
			continue
		}
		peerList = append(peerList, peer)
	}
	raft.Logger.Printf("Starting node on port: %s", *port)
	fmt.Printf("Peers: %v\n", peerList)

	node := raft.NewRaftNode(*port, peerList)
	stop := make(chan struct{})

	//start rpc server
	rpc.Register(node)
	listener, err := net.Listen("tcp", ":"+*port)
	if err != nil {
		raft.Logger.Fatal("Listen error:", err)
	}

	go rpc.Accept(listener)

	go node.Run(stop)
	select {} // block forever
}
