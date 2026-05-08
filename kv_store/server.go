package main

import (
	"fmt"
	"net"
	"net/rpc"
)

// KVServer wraps a RaftNode with a KVStore state machine.
// It registers itself as an RPC service so clients can query the KV store directly.
//
// Architecture:
//
//	Client → SubmitCommand("SET x 42") → RaftNode (consensus) → onApply → KVStore.Apply()
//	Client → KVServer.Query("x")       → KVStore.Get() (direct read, no consensus needed)
type KVServer struct {
	store *KVStore
}

// QueryArgs contains arguments for the Query RPC.
type QueryArgs struct {
	Key string
}

// QueryReply contains the response to a Query RPC.
type QueryReply struct {
	Value string
	Found bool
}

func NewKVServer(store *KVStore) *KVServer {
	return &KVServer{store: store}
}

// Query reads a key from the KV store.
// This is a direct read — it does NOT go through Raft consensus.
//
// Trade-off: This provides fast reads but may return stale data if
// the node is a follower that hasn't applied the latest commits yet.
// For linearizable reads, you'd need to route through the leader.
func (s *KVServer) Query(args *QueryArgs, reply *QueryReply) error {
	val, ok := s.store.Get(args.Key)
	reply.Value = val
	reply.Found = ok
	return nil
}

// StartKVServer creates the KV server, registers it for RPC, and starts listening
// on the given kvPort so it doesn't conflict with Raft RPCs.
func StartKVServer(store *KVStore, kvPort string) error {
	server := NewKVServer(store)

	kvRPC := rpc.NewServer()
	kvRPC.Register(server)

	listener, err := net.Listen("tcp", ":"+kvPort)
	if err != nil {
		return fmt.Errorf("kv server listen error: %w", err)
	}

	go kvRPC.Accept(listener)
	fmt.Printf("KV Server listening on port %s\n", kvPort)
	return nil
}
