# raft-kv-java

A fault-tolerant replicated key-value store built on the **Raft consensus algorithm**, written from scratch in Java (no frameworks).

> 🚧 **Work in progress.** Leader election and failure recovery are done; log replication is next.

## What it does so far

Three nodes run in one program and elect a leader using Raft. If the leader crashes, the remaining nodes detect it and elect a new one. When the old leader comes back, it sees the newer term and rejoins as a follower.

```
===== 1. Starting cluster =====
[node3 term=1] *** became LEADER with 3 votes ***
[node1 term=1] following leader node3
[node2 term=1] following leader node3

===== 2. Crashing the leader (node3) =====
[node3 term=1] !!! CRASHED !!!
[node2 term=2] no heartbeat from a leader -> became CANDIDATE
[node1 term=2] VOTED for node2
[node2 term=2] *** became LEADER with 2 votes ***

===== 3. Restarting node3 =====
[node3 term=2] following leader node2
```

## How it works

| Concept | Where |
|---|---|
| **Randomized election timeouts** (150–300 ms) so nodes rarely start elections at the same time | `resetElectionTimer()` |
| **Terms**: a logical clock that increases with every election; a node seeing a higher term steps down | `stepDown()` |
| **RequestVote**: one vote per term, a candidate needs a **majority** to win | `handleRequestVote()` |
| **Heartbeats** (empty AppendEntries every 50 ms) keep followers from starting elections | `sendHeartbeats()`, `handleAppendEntries()` |
| **Failure simulation**: crash and restart a node | `crash()`, `restart()` |

The project is built in steps, each one runnable on its own:

| File | Adds |
|---|---|
| `src/Step1.java` | Nodes with random election timers |
| `src/Step2.java` | Voting and majority-based leader election |
| `src/Step3.java` | Heartbeats, leader crash and recovery |

## Run it

Requires Java 11 or newer.

```
java src/Step3.java
```

## Roadmap

- [x] Leader election
- [x] Heartbeats
- [x] Leader failure and recovery
- [ ] Log replication (`PUT` / `GET` / `DELETE` copied to a majority before commit)
- [ ] Persistent log (survive a full restart)
- [ ] Networking between nodes with gRPC
- [ ] Run each node in its own Docker container
- [ ] Fault-injection tests (network partitions)

## Reference

Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (USENIX ATC 2014).
