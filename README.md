# raft-kv-java

A fault-tolerant replicated key-value store built on the **Raft consensus algorithm**, written from scratch in Java (no frameworks).

> 🚧 **Work in progress.** Leader election, log replication and crash recovery work; networking (gRPC) and Docker are next.

## What it does so far

Three nodes run in one program and elect a leader using Raft. Clients send `PUT` and `DELETE` commands to the leader, which replicates them to the followers. A command is **committed** once a majority of nodes has it, and every node applies committed commands in the same order, so all nodes end up with the same data.

If the leader crashes, the remaining two nodes elect a new leader and keep accepting writes. When the crashed node restarts, it catches up on everything it missed.

```
CLIENT: PUT y 2
[node3 term=1] received "PUT y 2" -> stored at index 2
[node3 term=1] index 2 is on 2/3 nodes -> COMMITTED

===== 2. Crash the leader (node3) and keep writing =====
[node3 term=1] !!! CRASHED !!!
[node2 term=2] *** became LEADER with 2 votes ***
CLIENT: PUT x 5
CLIENT: DELETE y
[node2 term=2] index 4 is on 2/3 nodes -> COMMITTED

===== 3. Restart node3 =====
[node3 term=2] following leader node2
[node3 term=2] applied #3 PUT x 5 -> {x=5, y=2}
[node3 term=2] applied #4 DELETE y -> {x=5}

===== 4. Final check =====
  node1 FOLLOWER  term=2 log=4 entries, commit=4, data={x=5}
  node2 LEADER    term=2 log=4 entries, commit=4, data={x=5}
  node3 FOLLOWER  term=2 log=4 entries, commit=4, data={x=5}

OK: all nodes have the same data.
```

## How it works

| Concept | Where |
|---|---|
| **Randomized election timeouts** (150–300 ms) so nodes rarely start elections at the same time | `resetElectionTimer()` |
| **Terms**: a logical clock that increases with every election; a node seeing a higher term steps down | `stepDown()` |
| **RequestVote**: one vote per term, a candidate needs a **majority** to win | `handleRequestVote()` |
| **Heartbeats** (empty AppendEntries every 50 ms) keep followers from starting elections | `sendHeartbeats()`, `handleAppendEntries()` |
| **Log replication**: the leader sends each follower the entries it's missing, stepping back until the logs match | `sendAppendEntries()`, `handleAppendEntries()` |
| **Commitment**: an entry is committed once it's on a majority of nodes | `advanceCommitIndex()` |
| **State machine**: committed commands are applied in order to a key-value map | `applyCommitted()` |
| **Election safety**: nodes only vote for candidates whose log is at least as up to date as theirs | `handleRequestVote()` |
| **Failure simulation**: crash and restart a node | `crash()`, `restart()` |

The project is built in steps, each one runnable on its own:

| File | Adds |
|---|---|
| `src/Step1.java` | Nodes with random election timers |
| `src/Step2.java` | Voting and majority-based leader election |
| `src/Step3.java` | Heartbeats, leader crash and recovery |
| `src/Step4.java` | Log replication and the key-value store |

## Run it

Requires Java 17 or newer.

```
java src/Step4.java
```

## Roadmap

- [x] Leader election
- [x] Heartbeats
- [x] Leader failure and recovery
- [x] Log replication (`PUT` / `DELETE` committed on a majority, applied in order)
- [x] Crashed node catches up after restart
- [ ] Persistent log (survive a full restart)
- [ ] Networking between nodes with gRPC
- [ ] Run each node in its own Docker container
- [ ] Fault-injection tests (network partitions)

## Reference

Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (USENIX ATC 2014).
