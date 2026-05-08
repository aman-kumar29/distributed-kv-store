# Raft Consensus Algorithm - Complete Implementation Guide

*Read this document to refresh everything about what this codebase does, how it works, and why every decision was made.*

---

## What is Raft?

Raft is a **distributed consensus algorithm**. You have N servers (nodes). Some may crash. The surviving nodes must still agree on a shared, ordered log of commands. Raft ensures:

- All non-crashed nodes see the **same log in the same order**
- The system tolerates up to **(N-1)/2** node failures (3-node cluster survives 1 crash, 5-node survives 2)
- A single **leader** coordinates everything — clients talk to the leader, the leader replicates to followers

---

## Architecture Overview

This project has two layers:

```
┌─────────────────────────────────────────────┐
│              Client (client/)                │
│    SET x 42  /  GET x  /  DELETE x          │
└────────────────┬──────────────┬─────────────┘
                 │ Raft RPC     │ KV Query RPC
                 │ (port)       │ (kvport)
┌────────────────▼──────────────▼─────────────┐
│           kv_store/ (application layer)       │
│  KVStore (map[string]string)                 │
│  KVServer (Query RPC for reads)              │
│  Wires OnApply callback into Raft            │
└────────────────┬────────────────────────────┘
                 │ OnApply callback
┌────────────────▼────────────────────────────┐
│           raft/ (consensus layer)            │
│  Leader Election · Log Replication           │
│  Persistence · Safety Guarantees             │
│  Treats commands as opaque strings           │
└─────────────────────────────────────────────┘
```

**Key separation:** The `raft/` package knows nothing about keys, values, or what commands mean. It ensures all nodes agree on the **same sequence** of commands. The `kv_store/` package interprets those commands (SET/GET/DELETE) against a `map[string]string`. You could swap the KV store for any other state machine (lock service, config store, etc.) without touching the Raft code.

---

## The 3 Pillars

### 1. Leader Election

Only **one leader per term**. All client requests go through the leader.

```
FOLLOWER ──[election timeout]──> CANDIDATE ──[majority votes]──> LEADER
    ^                                |                              |
    |________[higher term]___________|______________________________|
```

**How it works in this codebase:**

1. Every node starts as `FOLLOWER` with a random election timeout (150ms to 5150ms)
2. If the timer fires without receiving a heartbeat → `startElection()` in `raft/election.go`
3. The candidate increments `currentTerm`, votes for itself, sends `RequestVote` RPCs to all peers
4. Each peer grants **at most one vote per term** (persisted to disk so a crash can't cause double-voting)
5. If the candidate gets votes from a **majority** (>N/2) → `becomeLeader()`
6. If it sees a higher term from anyone → `becomeFollower()`
7. If the election times out (split vote) → the `Run()` loop fires the timer again, starting a new election

**Why random timeouts?** If all nodes timed out simultaneously, they'd all become candidates and split votes forever. Randomness ensures one node usually times out first.

**Dial timeout (500ms):** `sendRequestVote` and `sendAppendEntries` use `net.DialTimeout` instead of `rpc.Dial` to prevent RPC calls from hanging indefinitely when a peer is down. Without this, vote responses could arrive after the election timer fires again, causing rapid term inflation.

### 2. Log Replication

The leader receives commands, appends them to its log, and replicates to followers.

```
Index:   1        2        3        4
Term:   [1]      [1]      [2]      [2]
Cmd:   "SET x"  "SET y"  "DEL x"  "SET z"
```

**How it works in this codebase:**

1. Client calls `SubmitCommand` RPC on the leader (`raft/client_rpc.go`)
2. Leader appends a `LogEntry{Term, Command, Index}` to `node.logs`
3. Leader's heartbeat loop (`startHeartbeat` in `raft/appendEntries.go`) sends `AppendEntries` RPCs every 100ms
4. Each `sendAppendEntries` includes entries from `nextIndex[peer]` onwards, plus `prevLogIndex`/`prevLogTerm` for consistency checking
5. Follower validates the prev entry matches, appends new entries, ACKs
6. Leader tracks `matchIndex[peer]` — when a **majority** have replicated entry N, it's **committed**
7. `advanceCommitIndex()` scans from the top of the log down, finding the highest N where majority has it AND `logs[N].Term == currentTerm`
8. Leader sends its `commitIndex` in every heartbeat → followers update theirs
9. `applyCommittedEntries()` runs every 50ms on all nodes, executing entries between `lastApplied` and `commitIndex`
10. If `OnApply` callback is set (e.g., by `kv_store/`), each applied command is passed to the state machine

**The Log Matching Property:** If two logs contain an entry with the same index and term, all preceding entries are identical. This is enforced by the `prevLogIndex`/`prevLogTerm` check — a follower rejects AppendEntries if the check fails, and the leader backs up `nextIndex` and retries.

### 3. Safety Guarantees

| Guarantee | What it means | How this code enforces it |
|---|---|---|
| **Election Safety** | At most one leader per term | One vote per term, persisted to disk |
| **Leader Append-Only** | Leader never overwrites its log | Only followers truncate in `AppendEntries` handler |
| **Log Matching** | Same index+term → identical prefix | `prevLogIndex`/`prevLogTerm` check before appending |
| **Leader Completeness** | Committed entries exist in future leaders | `isLogUpToDate()` — only vote for candidates with logs at least as complete |
| **Commit Safety** | Only commit entries from current term | `logs[N-1].Term == currentTerm` check in `advanceCommitIndex()` |

The **commit safety** rule (Figure 8 in the Raft paper) is subtle: a new leader cannot commit entries from previous terms directly. It must wait until it commits an entry from its own term, which indirectly commits all preceding entries.

---

## Data Structures

### What each field means

```go
type RaftNode struct {
    mu               sync.Mutex     // Protects all fields below. Every read/write of shared state must hold this.
    Id               string         // This node's port number (e.g., "8000"). Exported for RPC registration.
    state            string         // "Follower", "Candidate", or "Leader"
    heartbeatTimeout int            // Not actively used (timeout is hardcoded at 100ms in startHeartbeat)
    electionTimeout  int            // Initial election timeout in ms (randomized at startup)
    electionTimer    *time.Timer    // Fires when no heartbeat received → triggers election
    votesReceived    int            // Vote count during an ongoing election (reset on state change)
    peers            []string       // List of other node port numbers (e.g., ["8001", "8002"])
    heartbeatStop    chan struct{}   // Closed to signal the heartbeat goroutine to stop (leader only)

    // Leader-only volatile state (reinitialized in becomeLeader)
    nextIndex  map[string]int       // Per-peer: next log index to send (starts at len(logs)+1)
    matchIndex map[string]int       // Per-peer: highest log index confirmed replicated (starts at 0)

    commitIndex int                 // Highest log index known committed (advanced by leader, propagated to followers)
    lastApplied int                 // Highest log index applied to state machine (always <= commitIndex)

    // Callback for state machine integration — set by kv_store/ or any other application
    OnApply func(command string) string

    // Persistent state (survives crashes — saved to ./raft-data/raft-{id}.json)
    currentTerm int                 // Monotonically increasing. Higher term always wins.
    votedFor    string              // Who we voted for in currentTerm ("" if no vote yet)
    logs        []LogEntry          // The replicated log. 0-indexed in Go, but 1-indexed in Raft paper.
}

type LogEntry struct {
    Term    int                     // The term when this entry was created by the leader
    Command string                  // The client command (e.g., "SET x 42")
    Index   int                     // 1-based position in the log
}
```

### Persistent vs Volatile — why it matters

After a crash and restart:
- `currentTerm` and `votedFor` **must** survive — otherwise a node could vote twice in the same term, violating election safety
- `logs` **must** survive — otherwise committed entries could be lost
- `lastApplied` is persisted (pragmatic choice) — prevents re-application of already-committed entries on restart. On restore, `commitIndex` is set to `lastApplied` so no entries are re-applied; the leader's heartbeats will advance `commitIndex` beyond `lastApplied` only for genuinely new commits
- `nextIndex`/`matchIndex` are volatile — only the leader uses them, and `becomeLeader()` reinitializes them

---

## Persistence — How It Works

### What gets saved

Four fields: `currentTerm`, `votedFor`, `logs`, `lastApplied`. Saved as JSON to `./raft-data/raft-{node.Id}.json`.

### When `persist()` is called

Every time any persistent field changes:
- **`becomeFollower()`** — changes `currentTerm` and `votedFor`
- **`startElection()`** — increments `currentTerm`, sets `votedFor = self`
- **`RequestVote` handler** — sets `votedFor` when granting a vote
- **`AppendEntries` handler** — modifies `logs` (via `becomeFollower` for term changes, directly for log appends)
- **`SubmitCommand`** — leader appends a new entry to `logs`
- **`applyCommittedEntries()`** — advances `lastApplied` after applying entries

### Atomic writes (write-to-temp-then-rename)

```
persist() writes to:    raft-8000.json.tmp
then renames it to:     raft-8000.json
```

If the process crashes mid-write, the `.tmp` file is corrupt but the original `.json` is untouched. `os.Rename` is atomic on POSIX systems, so the final file is always either the old valid state or the new valid state — never a half-written mess.

The `f.Sync()` call before rename forces the OS to flush buffered writes to physical disk. Without it, the data might still be in OS buffers when the rename happens — a power failure could lose it.

### `readPersist()` — startup recovery

Called once in `NewRaftNode()` after setting defaults. If the file doesn't exist (`os.IsNotExist`), it's a fresh boot — the defaults are fine. If the file exists, it overwrites the defaults with the saved state. It also restores `lastApplied` and sets `commitIndex = lastApplied` to prevent re-applying entries. Uses `Logger.Fatal` on decode errors because a node that can't read its state file is fundamentally broken.

### Go-specific detail: unexported fields and JSON

Go's `encoding/json` can only serialize **exported** (capitalized) struct fields. But `currentTerm`, `votedFor`, `logs` are lowercase (unexported) on `RaftNode` — they're internal state. Solution: `persist()` copies them into an **anonymous struct** with exported fields and JSON tags:

```go
data := struct {
    CurrentTerm int        `json:"currentTerm"`
    VotedFor    string     `json:"votedFor"`
    Logs        []LogEntry `json:"logs"`
    LastApplied int        `json:"lastApplied"`
}{
    CurrentTerm: node.currentTerm,
    VotedFor:    node.votedFor,
    Logs:        node.logs,
    LastApplied: node.lastApplied,
}
```

The `` `json:"currentTerm"` `` tag controls the JSON key name. `LogEntry` fields (`Term`, `Command`, `Index`) are already exported, so they serialize directly.

---

## The KV Store State Machine (`kv_store/`)

### How the layers connect

The Raft layer treats commands as opaque strings. The KV store interprets them:

```
Raft: applyCommittedEntries() → calls node.OnApply("SET x 42")
                                        ↓
KV:   KVStore.Apply("SET x 42") → kv.store["x"] = "42" → returns "OK"
```

The bridge is a single callback: `node.OnApply = store.Apply`, set in `kv_store/main.go`.

### `KVStore` (`kv_store/state_machine.go`)

```go
type KVStore struct {
    mu    sync.RWMutex
    store map[string]string
}
```

- **`Apply(command string) string`** — Parses and executes the command. Must be deterministic — same command sequence = same state on all nodes.
  - `SET key value` → stores key=value, returns `"OK"`
  - `GET key` → returns the value or `"(not found)"`
  - `DELETE key` → removes the key, returns `"OK"` or `"(not found)"`
- **`Get(key string) (string, bool)`** — Direct read using `RLock` (multiple concurrent reads allowed)

### `KVServer` (`kv_store/server.go`)

Exposes a `Query` RPC on a separate port (`-kvport` flag) for direct reads:

```go
func (s *KVServer) Query(args *QueryArgs, reply *QueryReply) error
```

- **Trade-off:** Fast reads but may return stale data if the node is a follower that hasn't applied the latest commits. For linearizable reads, you'd route through the leader.
- Uses a separate `rpc.NewServer()` so it doesn't conflict with Raft RPCs on the main port.

### Why reads don't go through Raft

SET/DELETE must go through Raft (all nodes must agree). GET is a read — it doesn't change state. Sending reads through Raft consensus would work (linearizable reads) but adds latency. The current design trades consistency for speed: reads go directly to the local KV store.

---

## Error Handling Strategy

### The problem with `log.Fatal`

`log.Fatal` calls `os.Exit(1)` immediately. Deferred functions don't run, no cleanup happens. In a distributed system, you often want to degrade gracefully rather than crash on a single I/O error.

### What this codebase does

| Function | Error strategy | Why |
|---|---|---|
| `persist()` | Returns `error` | Callers decide what to do |
| `readPersist()` | `Logger.Fatal` | Startup path — can't run without state |
| `becomeFollower()` | Returns `error` (from `persist()`) | Callers propagate it |
| RPC handlers (`RequestVote`, `AppendEntries`, `SubmitCommand`) | Return the `error` | Go's `net/rpc` sends it back to the caller, who retries |
| Goroutines (`sendRequestVote`, `sendAppendEntries`) | Log the error | Can't return from a goroutine |
| `startElection()` | Logs error, reverts to follower | Safe degradation — try again next timeout |

### Go-specific: `fmt.Errorf` with `%w`

```go
return fmt.Errorf("persist: open temp file: %w", err)
```

The `%w` verb **wraps** the original error. Callers can unwrap it with `errors.Is()` or `errors.As()`. The string prefix creates a chain showing where the error originated:

```
becomeFollower: persist: open temp file: permission denied
```

---

## Concurrency Model

### The single mutex pattern

Every function that reads or writes `RaftNode` fields acquires `node.mu.Lock()`. This is the simplest correct approach — no field-level locks, no lock ordering issues.

### Lock-release-before-RPC pattern

In `sendRequestVote()` and `sendAppendEntries()`:
1. **Lock** → snapshot the state we need (term, log entries, etc.)
2. **Unlock** → make the RPC call (could take 100s of ms over the network)
3. **Lock** → process the reply

If we held the lock during the RPC, the entire node would be frozen — no heartbeats, no elections, no other RPCs. This is critical for liveness.

### Goroutine-per-peer pattern

```go
for _, peer := range node.peers {
    go node.sendRequestVote(peer)
}
```

Each peer gets its own goroutine. A slow or crashed peer blocks only its goroutine, not the others. The `go` keyword launches a lightweight green thread (~2KB stack).

### `chan struct{}` for signaling

```go
heartbeatStop chan struct{}
```

A channel of empty structs is the Go idiom for pure signaling (no data). `close(node.heartbeatStop)` broadcasts to all receivers — the heartbeat goroutine's `select` case `<-stop` fires and it exits.

### Timer drain pattern

```go
if !node.electionTimer.Stop() {
    select {
    case <-node.electionTimer.C:
    default:
    }
}
node.electionTimer.Reset(duration)
```

`time.Timer` in Go is tricky: after `Stop()` returns `false` (timer already fired), there might be a value sitting in the channel. If you don't drain it, the next `select` on `electionTimer.C` fires immediately. The `select` with `default` drains it non-blockingly.

---

## RPC System

### How Go's `net/rpc` works

1. **Server side**: `rpc.Register(node)` registers all exported methods on `*RaftNode` that match the signature `func (t *T) MethodName(args *Args, reply *Reply) error`
2. **Client side**: `rpc.Dial("tcp", addr)` connects, then `client.Call("RaftNode.MethodName", args, reply)` makes a blocking call
3. If the server method returns a non-nil `error`, the client sees it in the `err` return of `Call()`

### Our RPCs

| RPC | File | Sender → Receiver | Purpose |
|---|---|---|---|
| `RequestVote` | `raft/election.go` | Candidate → All peers | Ask for votes |
| `AppendEntries` | `raft/appendEntries.go` | Leader → All peers | Heartbeat + log replication |
| `SubmitCommand` | `raft/client_rpc.go` | Client → Leader | Submit a new command |
| `KVServer.Query` | `kv_store/server.go` | Client → Any node | Read a key directly (no consensus) |

### How SubmitCommand waits for commit

Unlike the other RPCs which return immediately, `SubmitCommand` **blocks until the entry is committed** (or times out after 5 seconds). It does this by:

1. Appending the entry and noting its index
2. Releasing the lock (so replication can proceed)
3. Polling every 10ms: is `commitIndex >= entryIndex`?
4. If yes → `Success: true`. If we lost leadership → `Success: false`. If 5s passes → `Success: false`.

---

## Directory & File Walkthrough

### Project Structure

```
raft_algo-develop/
├── raft/                      # Consensus layer (package raft — importable library)
│   ├── constant.go            #   Constants: FOLLOWER/CANDIDATE/LEADER, timeouts
│   ├── raft.go                #   RaftNode struct, persist/readPersist, NewRaftNode,
│   │                          #     becomeFollower, becomeLeader, LogEntry, Logger
│   ├── run.go                 #   Run() main loop, applyCommittedEntries()
│   ├── election.go            #   RequestVote RPC, sendRequestVote, startElection,
│   │                          #     resetElectionTimer, isLogUpToDate, lastLogInfo
│   ├── appendEntries.go       #   AppendEntries RPC, sendAppendEntries,
│   │                          #     advanceCommitIndex, startHeartbeat
│   └── client_rpc.go          #   SubmitCommand RPC (client → leader)
│
├── kv_store/                  # Application layer (distributed key-value store)
│   ├── state_machine.go       #   KVStore struct, Apply(), Get()
│   ├── server.go              #   KVServer struct, Query RPC, StartKVServer()
│   └── main.go                #   Entry point: creates RaftNode + KVStore, wires them
│
├── cmd/raft/                  # Standalone Raft server (no KV store)
│   └── main.go                #   Entry point: creates RaftNode, starts RPC + Run()
│
├── client/                    # CLI client for interacting with the cluster
│   └── main.go                #   Supports SET/GET/DELETE commands via RPC
│
├── docs/                      # Documentation
│   ├── RAFT_ALGORITHM_GUIDE.md  # This file
│   └── testing-guide.md        # Step-by-step manual testing instructions
│
├── raft-data/                 # Persistence directory (created at runtime)
│   └── raft-{port}.json       #   Per-node persisted state
│
└── go.mod                     # Go module: "raft"
```

### `raft/constant.go` — Configuration

```go
const HEARTBEAT_TIMEOUT = 5000    // Not actively used in code (heartbeat is hardcoded 100ms)
const ELECTION_TIMEOUT = 5000     // Upper bound for random election timeout (150ms to 5150ms)
const FOLLOWER = "Follower"
const CANDIDATE = "Candidate"
const LEADER = "Leader"
```

### `raft/raft.go` — Core Node Definition

**What's here:** `RaftNode` struct, `LogEntry` struct, `Logger` (package-level), `persist()`, `readPersist()`, `NewRaftNode()`, `becomeFollower()`, `becomeLeader()`

**Key flows:**
- `NewRaftNode()` → creates node with defaults → calls `readPersist()` to restore saved state → returns the node
- `becomeFollower(term)` → resets state, persists, stops heartbeat if was leader, resets election timer
- `becomeLeader()` → reinitializes `nextIndex`/`matchIndex`, starts heartbeat goroutine

**Why `becomeFollower` returns `error` but `becomeLeader` doesn't:** `becomeFollower` calls `persist()` (writes to disk, can fail). `becomeLeader` doesn't modify any persistent state — it only changes volatile fields.

**Exported vs unexported:** `Id`, `OnApply`, `Logger` are exported so external packages (like `kv_store/`, `cmd/raft/`) can access them. Internal state like `currentTerm`, `votedFor`, `logs`, `state` remain unexported — only the Raft package should touch them.

### `raft/run.go` — Main Loop & Apply

**What's here:** `Run()`, `applyCommittedEntries()`

**Run loop (`select` statement):**
- `electionTimer.C` fires → start election (if not already leader)
- `applyTicker.C` fires (every 50ms) → apply committed entries
- `stop` channel closes → clean shutdown

**`applyCommittedEntries()`:** Iterates from `lastApplied+1` to `commitIndex`. For each entry:
- If `OnApply` is set → calls `node.OnApply(entry.Command)` and logs the result
- If not set → just logs "APPLIED" (standalone Raft mode)
- After applying, calls `persist()` to save the updated `lastApplied`

### `raft/election.go` — Leader Election

**What's here:** `RequestVote` RPC handler, `sendRequestVote`, `startElection`, `resetElectionTimer`, `stopElectionTimer`, `lastLogInfo`, `isLogUpToDate`

**Key flows:**
- Election timer fires → `startElection()` → increments term, votes for self, persists, sends `RequestVote` to all peers in parallel goroutines
- Each `sendRequestVote` goroutine dials the peer (with 500ms timeout), sends the RPC, processes the reply
- If a peer has a higher term → `becomeFollower`. If vote granted → increment counter. If majority → `becomeLeader`

**Log up-to-date check (`isLogUpToDate`):** A candidate's log is "at least as up-to-date" if:
1. Its last log entry has a **higher term**, OR
2. Same last term but **longer or equal length**

This ensures that a node with stale logs can never become leader, protecting committed entries.

**Single-node cluster edge case:** After voting for itself, `startElection` checks if `votesReceived >= majorityNeeded`. With 1 node (0 peers), majority is 1 — it immediately becomes leader without sending any RPCs.

### `raft/appendEntries.go` — Log Replication & Heartbeat

**What's here:** `AppendEntries` RPC handler, `sendAppendEntries`, `advanceCommitIndex`, `startHeartbeat`

**AppendEntries handler (5 rules from Raft paper Figure 2):**

1. **Term check** — reject if `args.Term < node.currentTerm`
2. **Step down** — if higher term or we're not follower, call `becomeFollower`
3. **Log consistency check** — verify `prevLogIndex`/`prevLogTerm` match:
   - Log too short → `ConflictIndex = len(logs) + 1`, `ConflictTerm = 0`
   - Term mismatch → scan back to find first index of conflicting term (accelerated backtracking)
4. **Append entries** — for each new entry, check if we already have it (same index+term). If conflict, truncate from that point and append the rest. Persist only if entries were actually added.
5. **Update commitIndex** — `min(leaderCommit, len(logs))`

**sendAppendEntries (leader side):**

Uses the lock-release-before-RPC pattern. Copies `logs` into `logsCopy` to avoid data races. Uses `net.DialTimeout` (500ms) to avoid hanging on unreachable peers. On success, advances `nextIndex`/`matchIndex`. On failure, uses `ConflictTerm`/`ConflictIndex` to skip entire terms (instead of decrementing by 1).

**advanceCommitIndex:**

Scans from the top of the log downward. For each index N, counts how many peers have `matchIndex >= N`. If majority AND the entry is from `currentTerm` → commit. The term check is critical — it prevents the Figure 8 bug.

**startHeartbeat:**

A goroutine that ticks every 100ms. On each tick, launches a goroutine per peer to send `AppendEntries`. Heartbeats are just AppendEntries with empty `Entries[]` — they still carry `LeaderCommit` so followers can advance their commit index.

### `raft/client_rpc.go` — Client Command Interface

**What's here:** `SubmitCommand` RPC handler, `SubmitCommandArgs`, `SubmitCommandReply`

This is the entry point for clients to submit commands. Only the leader accepts commands. The handler appends the entry, persists, then **releases the lock and polls** until the entry is committed or a timeout/leadership-loss occurs.

### `kv_store/state_machine.go` — KV Store State Machine

**What's here:** `KVStore` struct, `NewKVStore()`, `Apply()`, `Get()`

The state machine that sits on top of Raft. `Apply()` is the core function — it parses a command string (`SET key value`, `GET key`, `DELETE key`) and executes it against the internal `map[string]string`. This function must be **deterministic**: same command sequence = same state on every node. Uses `sync.RWMutex` — write lock for `Apply()`, read lock for `Get()`.

### `kv_store/server.go` — KV Query Server

**What's here:** `KVServer` struct, `NewKVServer()`, `Query` RPC, `StartKVServer()`, `QueryArgs`, `QueryReply`

Starts a separate RPC server on the port specified by `-kvport` for direct key reads. The `Query` RPC calls `KVStore.Get()` and returns the value. This bypasses Raft consensus for read performance.

### `kv_store/main.go` — KV-Raft Entry Point

**What's here:** `main()` function that composes the full system

**Startup sequence:**
1. Parse `-port`, `-kvport`, and `-peers` flags
2. `NewKVStore()` → creates the state machine
3. `raft.NewRaftNode()` → creates the consensus node, restores persisted state
4. `node.OnApply = store.Apply` → wires the state machine callback
5. `rpc.Register(node)` → registers Raft RPCs
6. `StartKVServer()` → starts KV query server on `-kvport`
7. `go node.Run(stop)` → starts the Raft main loop
8. `select{}` → block forever

### `cmd/raft/main.go` — Standalone Raft Entry Point

**What's here:** `main()` function for running Raft without the KV store

Same as `kv_store/main.go` but without the KVStore or KVServer. Commands are applied but only logged (no state machine). Useful for testing Raft consensus in isolation.

### `client/main.go` — CLI Client

**What's here:** `main()` function for sending commands to the cluster

**Commands:**
- `SET key value` → goes through Raft consensus via `SubmitCommand` RPC (port)
- `DELETE key` → same as SET, through Raft consensus
- `GET key` → goes directly to the KV query server via `KVServer.Query` RPC (`-kvport`)

---

## The Complete Flow — End to End

```
┌──────────────────────────────────────────────────────────────────┐
│ 1. STARTUP                                                        │
│    main() → NewRaftNode() → readPersist() → rpc.Register()       │
│    → node.OnApply = store.Apply → StartKVServer() → go Run()     │
│    All nodes start as FOLLOWER with random election timeout       │
└──────────────────────────┬───────────────────────────────────────┘
                           ↓
┌──────────────────────────────────────────────────────────────────┐
│ 2. ELECTION                                                       │
│    Timer fires → startElection() → term++, votedFor=self          │
│    → persist() → send RequestVote to all peers                    │
│    Peers check term + log up-to-date → grant/deny vote            │
│    → persist votedFor                                             │
│    Candidate gets majority → becomeLeader()                       │
└──────────────────────────┬───────────────────────────────────────┘
                           ↓
┌──────────────────────────────────────────────────────────────────┐
│ 3. STEADY STATE (Leader active)                                   │
│    Leader: startHeartbeat() ticks every 100ms                     │
│    → sendAppendEntries(peer) for each peer                        │
│    Followers: resetElectionTimer on each valid heartbeat          │
│    → no elections as long as leader is alive                      │
└──────────────────────────┬───────────────────────────────────────┘
                           ↓
┌──────────────────────────────────────────────────────────────────┐
│ 4. CLIENT COMMAND                                                 │
│    Client → SubmitCommand RPC → Leader appends LogEntry           │
│    → persist() → release lock → poll for commit                   │
│    Next heartbeat tick: sendAppendEntries includes new entry      │
│    Follower: validates prevLog, appends, ACKs                     │
│    → persist()                                                    │
│    Leader: updates matchIndex → advanceCommitIndex()              │
│    Majority have it → commitIndex advances                        │
│    SubmitCommand poll sees commitIndex >= entryIndex → Success!   │
│    applyCommittedEntries() → node.OnApply("SET x 42")            │
│    → KVStore.Apply() → kv.store["x"] = "42"                      │
└──────────────────────────────────────────────────────────────────┘
```

### What happens when the leader crashes

1. Followers stop receiving heartbeats
2. One follower's election timer fires → `startElection()`
3. It wins (has the most up-to-date log among surviving nodes)
4. New leader reinitializes `nextIndex`/`matchIndex`
5. Starts sending heartbeats → followers catch up
6. Old leader restarts → `readPersist()` restores its state (including `lastApplied` — no re-application)
7. Receives heartbeat with higher term → `becomeFollower()`
8. Catches up on missed entries via `AppendEntries`

### What happens during a network partition

- Leader in minority partition: keeps trying to send AppendEntries, but can't get majority ACKs, so nothing commits. Clients submitting commands get timeouts.
- Majority partition: elects a new leader, continues operating.
- When partition heals: old leader sees higher term → steps down. Its uncommitted entries get overwritten by the new leader's log.

---

## Index Conventions

This tripped us up, so documenting it clearly:

- **Raft paper uses 1-based indices** — log index 1 is the first entry
- **Go slices are 0-based** — `logs[0]` is the first entry
- **Conversion:** Raft index N → Go slice index `N-1`
- **`len(logs)`** = last Raft index (also = number of entries)
- **`prevLogIndex = nextIdx - 1`** — the entry right before what we're sending
- **`prevLogTerm = logs[prevLogIndex-1].Term`** — convert to 0-based to access the slice

Example with 3 entries:
```
Raft index:    1       2       3
Go index:      [0]     [1]     [2]
len(logs) = 3
```

---

## Quick Reference Table

| Concept | Remember |
|---|---|
| **Term** | Like a presidency number. Higher term always wins. Monotonically increasing. |
| **Log Matching** | `prevLogIndex` + `prevLogTerm` = "prove your log matches mine up to this point" |
| **Majority** | `(N/2) + 1` nodes must agree. 3-node cluster needs 2. 5-node needs 3. |
| **Heartbeat** | Empty `AppendEntries` every 100ms = "I'm alive, don't start an election" |
| **nextIndex[peer]** | "Next log index I should send to this peer" (optimistic, backs up on failure) |
| **matchIndex[peer]** | "Highest log index I know this peer has" (conservative, only advances on ACK) |
| **commitIndex** | "All entries up to here are safe — majority have them" |
| **lastApplied** | "I've executed everything up to here on my state machine" (persisted to prevent re-application) |
| **OnApply** | Callback connecting Raft to the state machine. Set by `kv_store/main.go`. |
| **persist()** | Called whenever `currentTerm`, `votedFor`, `logs`, or `lastApplied` change |
| **`%w` in Errorf** | Wraps the original error so callers can unwrap it. Creates error chains. |
| **`chan struct{}`** | Go idiom for signaling without data. `close()` broadcasts to all listeners. |
| **`select`** | Go's channel multiplexer. Blocks until one case is ready. |

---

## What's Not Implemented Yet

| Feature | Raft Paper Section | Status |
|---|---|---|
| Leader election | §5.2 | Done |
| Log replication | §5.3 | Done |
| Safety (election restriction, commit rule) | §5.4 | Done |
| Persistence (including lastApplied) | §5.4 | Done |
| Client command submission | §8 | Done (basic — no redirect, no dedup) |
| State machine (KV store) | §5.3 | Done (SET/GET/DELETE on map[string]string) |
| Leader ID tracking | — | Not done (followers can't redirect clients) |
| Log compaction / snapshots | §7 | Not done |
| Cluster membership changes | §6 | Not done |
| Linearizable reads | §8 | Not done (current reads are eventually consistent) |
| Client command deduplication | §8 | Not done |
| KV store persistence | — | Not done (KV map is in-memory only, rebuilt from Raft log on restart) |
