# Testing the Raft + KV Store Implementation

This guide walks you through manually testing the full system — leader election, log replication, persistence, the KV store state machine, and client commands.

## Prerequisites

- Go 1.20+
- 3 terminal windows (one per node)
- 1 additional terminal for the client

## 1. Build

From the project root:

```bash
# Build all three binaries
go build -o bin/kvraft ./kv_store/    # KV-Raft server (main binary)
go build -o bin/raft ./cmd/raft/      # Standalone Raft server (no KV)
go build -o bin/client ./client/      # CLI client
```

## 2. Clean Persistence Files (fresh start)

```bash
rm -rf ./raft-data/
```

## 3. Start a 3-Node KV-Raft Cluster

Open 3 terminals and run one command in each:

**Terminal 1 (Node 8000):**
```bash
./bin/kvraft -port 8000 -kvport 9000 -peers "8001,8002"
```

**Terminal 2 (Node 8001):**
```bash
./bin/kvraft -port 8001 -kvport 9001 -peers "8000,8002"
```

**Terminal 3 (Node 8002):**
```bash
./bin/kvraft -port 8002 -kvport 9002 -peers "8000,8001"
```

> **Flags:** `-port` is the Raft consensus port, `-kvport` is the KV query server port (for GET reads). They default to `8000` and `9000` respectively.

## 4. Verify Leader Election

**What to look for:**

After starting all 3 nodes, within ~5 seconds you should see one node log:
```
Node XXXX WON ELECTION with 2 votes!
Node XXXX became LEADER for term 1 - started heartbeat loop
```

The other two nodes should show:
```
Node YYYY voted for XXXX for term 1
```

**Note the leader's port** — you'll need it for write commands.

### Troubleshooting
- If you see repeated elections (no stable leader), make sure all 3 nodes are running.
- Election timeout is 150ms–5150ms (`ELECTION_TIMEOUT=5000` in `raft/constant.go`). You can lower it for faster testing.

## 5. Test KV Store Commands

Open a 4th terminal.

### SET (write — goes through Raft consensus)

```bash
./bin/client -port <LEADER_PORT> -cmd "SET x 42"
```

> **Note:** SET and DELETE only need `-port` (Raft port). The `-kvport` flag is only used for GET.

**Expected output:** `OK`

**What to look for in node logs:**
```
# Leader:
Node XXXX APPLIED entry: SET x 42 => result: OK at index: 1 term: 1

# Followers:
Node YYYY APPLIED entry: SET x 42 => result: OK at index: 1 term: 1
```

### GET (read — goes directly to KV query server)

```bash
./bin/client -port <ANY_PORT> -kvport <KV_PORT> -cmd "GET x"
```

**Expected output:** `42`

> **Note:** `-kvport` must match the KV server port of the node you're connecting to. GET works on any node, not just the leader, but follower reads may be slightly stale.

### DELETE (write — goes through Raft consensus)

```bash
./bin/client -port <LEADER_PORT> -cmd "DELETE x"
```

**Expected output:** `OK`

### Error cases

| Scenario | Command | Expected output |
|---|---|---|
| Submit write to follower | `./bin/client -port <FOLLOWER_PORT> -cmd "SET y 100"` | `FAILED (node may not be leader)` |
| GET non-existent key | `./bin/client -kvport <KV_PORT> -cmd "GET nonexistent"` | `(not found)` |
| DELETE non-existent key | `./bin/client -port <LEADER_PORT> -cmd "DELETE nonexistent"` | `OK` (command is replicated but returns not found) |

## 6. Test Log Replication

Submit multiple commands to the leader:

```bash
./bin/client -port <LEADER_PORT> -cmd "SET x 42"
./bin/client -port <LEADER_PORT> -cmd "SET y 100"
./bin/client -port <LEADER_PORT> -cmd "SET z hello"
```

**Verify:** All 3 nodes should log `APPLIED` for all 3 entries in the same order.

Then read from any node:
```bash
./bin/client -kvport 9000 -cmd "GET x"    # 42
./bin/client -kvport 9001 -cmd "GET y"    # 100
./bin/client -kvport 9002 -cmd "GET z"    # hello
```

## 7. Test Persistence (Crash Recovery)

### Follower crash + restart:

1. Submit a few commands (as in step 6).
2. Kill one **follower** (Ctrl+C in its terminal).
3. Check that the persistence file exists:
   ```bash
   cat ./raft-data/raft-<PORT>.json
   ```
   You should see JSON with `currentTerm`, `votedFor`, `logs`, and `lastApplied`.
4. Restart the killed node with the same command.
5. **Verify:** The node should restore its state and catch up. It should NOT re-apply entries it already had — `lastApplied` is restored from disk.

### Leader crash:

1. Kill the **leader** (Ctrl+C).
2. Watch the other two nodes — one should win a new election:
   ```
   No leader detected by node YYYY Election Begins. Becoming candidate
   Node YYYY WON ELECTION with 2 votes!
   ```
3. Submit a command to the new leader — it should work.
4. Restart the old leader. It should:
   - Load persisted state (including `lastApplied`)
   - Discover a higher term from the new leader's heartbeats
   - Become a follower
   - Catch up on any entries it missed
   - NOT re-apply entries it had before the crash

## 8. Test Split Vote / Network Partition (Simulated)

### Kill majority (2 of 3 nodes):

1. Kill 2 nodes.
2. The surviving node will repeatedly time out and start elections, but can never win (no majority).
3. Try submitting a command to it — should get `FAILED (node may not be leader)`.
4. Restart the 2 killed nodes. A leader should be elected.

## 9. Verify Persistence File Contents

```bash
python3 -m json.tool ./raft-data/raft-8000.json
```

Expected structure:
```json
{
    "currentTerm": 3,
    "votedFor": "8001",
    "logs": [
        {"Term": 1, "Command": "SET x 42", "Index": 1},
        {"Term": 1, "Command": "SET y 100", "Index": 2}
    ],
    "lastApplied": 2
}
```

## 10. Quick Checklist

| Test | What to verify |
|---|---|
| Leader election | Exactly one leader per term |
| Heartbeats | Followers don't start elections while leader is alive |
| Log replication | All nodes have same log entries in same order |
| Commit | `APPLIED` shows on all nodes after majority replication |
| KV SET to leader | Returns `OK`, value is stored |
| KV GET from any node | Returns the correct value |
| KV DELETE to leader | Returns `OK`, key is removed |
| Write to follower | Returns `FAILED` |
| Follower crash + restart | Restores log and lastApplied, catches up, no re-application |
| Leader crash | New election, new leader, cluster continues |
| Old leader rejoin | Becomes follower, catches up |
| All nodes restart | Cluster reforms, state intact, no re-applied entries |

## Common Issues

| Symptom | Likely Cause |
|---|---|
| No leader elected | Not all nodes running, or peers misconfigured |
| Repeated elections | Heartbeat timeout too close to election timeout; or peer unreachable and blocking RPC |
| SubmitCommand hangs | Sent to follower, or not enough nodes for majority |
| `APPLIED` not showing | `commitIndex` not advancing — check majority replication |
| GET returns `(not found)` after SET | Reading from a follower that hasn't applied yet — try the leader or wait |
| Persistence file empty/missing | Check `./raft-data/` directory exists |
| Node crashes on restart | Corrupted JSON file — delete it and restart fresh |
| Entries re-applied on restart | `lastApplied` not persisted — should be fixed now |
