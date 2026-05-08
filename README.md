# Raft Distributed KV Store (Go)

A **from-scratch implementation of the Raft consensus algorithm** with a **distributed key-value store** built on top, written in Go.

---

## What's Implemented

### Raft Consensus Layer (`raft/`)
- Leader election with randomized timeouts
- Log replication with consistency checks
- Persistence (currentTerm, votedFor, logs, lastApplied)
- Atomic file writes (write-to-temp-then-rename)
- Safety guarantees (election restriction, commit rule, Figure 8 protection)
- Dial timeouts to prevent hanging RPCs
- Proper error propagation (no `log.Fatal` in hot paths)

### Distributed KV Store (`kv_store/`)
- `SET key value` / `GET key` / `DELETE key`
- Writes go through Raft consensus (all nodes agree)
- Reads go directly to the local store (fast, eventually consistent)
- Pluggable state machine via `OnApply` callback

### Client CLI (`client/`)
- Command-line tool for interacting with the cluster

---

## Project Structure

```
raft_algo-develop/
├── raft/                    # Consensus library (package raft)
│   ├── raft.go              #   RaftNode, persist, readPersist, becomeFollower/Leader
│   ├── run.go               #   Run() loop, applyCommittedEntries()
│   ├── election.go          #   RequestVote, startElection, timer management
│   ├── appendEntries.go     #   AppendEntries, log replication, heartbeat
│   ├── client_rpc.go        #   SubmitCommand RPC
│   └── constant.go          #   Constants (timeouts, states)
│
├── kv_store/                # Distributed KV store (application layer)
│   ├── state_machine.go     #   KVStore: Apply(), Get()
│   ├── server.go            #   KVServer: Query RPC (reads on -kvport)
│   └── main.go              #   Entry point: wires Raft + KVStore
│
├── cmd/raft/                # Standalone Raft server (no KV store)
│   └── main.go
│
├── client/                  # CLI client
│   └── main.go              #   SET/GET/DELETE commands
│
├── docs/                    # Documentation
│   ├── RAFT_ALGORITHM_GUIDE.md  # Complete implementation guide
│   └── testing-guide.md         # Step-by-step manual testing
│
├── raft-data/               # Persistence files (created at runtime)
└── go.mod
```

---

## Quick Start

### Build

```bash
go build -o bin/kvraft ./kv_store/
go build -o bin/client ./client/
```

### Start a 3-Node Cluster

```bash
# Terminal 1
./bin/kvraft -port 8000 -kvport 9000 -peers "8001,8002"

# Terminal 2
./bin/kvraft -port 8001 -kvport 9001 -peers "8000,8002"

# Terminal 3
./bin/kvraft -port 8002 -kvport 9002 -peers "8000,8001"
```

Wait for a leader to be elected (check logs for "became LEADER").

### Use the KV Store

```bash
# Write (send to the leader)
./bin/client -port 8000 -cmd "SET name alice"

# Read (works on any node — uses -kvport)
./bin/client -kvport 9001 -cmd "GET name"

# Delete
./bin/client -port 8000 -cmd "DELETE name"
```

---

## How It Works

```
Client ──SET x 42──> Raft Leader ──replicates──> Followers
                          │                         │
                     commit (majority)          commit
                          │                         │
                     OnApply callback           OnApply callback
                          │                         │
                     KVStore.Apply()            KVStore.Apply()
                     store["x"]="42"            store["x"]="42"
```

- **Writes** go through Raft consensus — all nodes agree on the order
- **Reads** go directly to the local KV store (`-kvport`) — fast but eventually consistent
- **Persistence** saves `currentTerm`, `votedFor`, `logs`, and `lastApplied` to `./raft-data/`

---

## Documentation

- **[RAFT_ALGORITHM_GUIDE.md](docs/RAFT_ALGORITHM_GUIDE.md)** — Complete walkthrough of every concept, function, and design decision
- **[testing-guide.md](docs/testing-guide.md)** — Step-by-step manual testing scenarios