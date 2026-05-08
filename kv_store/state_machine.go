package main

import (
	"fmt"
	"strings"
	"sync"
)

// KVStore is the state machine that sits on top of Raft.
// Raft ensures all nodes apply the same commands in the same order.
// This store just executes them against a map.
type KVStore struct {
	mu    sync.RWMutex
	store map[string]string
}

func NewKVStore() *KVStore {
	return &KVStore{
		store: make(map[string]string),
	}
}

// Apply executes a command against the KV store.
// Called by Raft's applyCommittedEntries() via the onApply callback.
//
// Supported commands:
//   - SET key value  → stores key=value, returns "OK"
//   - GET key        → returns the value or "(not found)"
//   - DELETE key     → removes the key, returns "OK" or "(not found)"
//
// This function must be deterministic — same command sequence = same state.
func (kv *KVStore) Apply(command string) string {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	parts := strings.Fields(command)
	if len(parts) == 0 {
		return "ERR: empty command"
	}

	switch strings.ToUpper(parts[0]) {
	case "SET":
		if len(parts) < 3 {
			return "ERR: SET requires key and value"
		}
		key := parts[1]
		value := strings.Join(parts[2:], " ")
		kv.store[key] = value
		return "OK"

	case "GET":
		if len(parts) < 2 {
			return "ERR: GET requires key"
		}
		key := parts[1]
		if val, ok := kv.store[key]; ok {
			return val
		}
		return "(not found)"

	case "DELETE":
		if len(parts) < 2 {
			return "ERR: DELETE requires key"
		}
		key := parts[1]
		if _, ok := kv.store[key]; ok {
			delete(kv.store, key)
			return "OK"
		}
		return "(not found)"

	default:
		return fmt.Sprintf("ERR: unknown command '%s'", parts[0])
	}
}

// Get reads a key directly from the store (for read-only queries).
// Uses RLock so multiple reads can happen concurrently.
func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	val, ok := kv.store[key]
	return val, ok
}
