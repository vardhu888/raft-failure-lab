# Raft Failure-Testing Lab

A replicated key-value store built on Raft, plus a tester that crashes nodes,
partitions the network, delays, drops and reorders messages, and then checks
that no confirmed write was lost. Pure Python 3.10+, no dependencies.

## Run

    python -m unittest -v
    python -m raftlab.chaos --runs 500
    python -m raftlab.chaos --runs 50 --bug early-ack   # should FAIL
    python -m raftlab.chaos --seed 3 --bug stale-vote   # replay one failure

## Design

    clients -> Cluster (virtual clock, faulty network) -> Node x5 -> Disk
                  chaos.py injects faults and checks results

| File | Role |
|---|---|
| `raftlab/raft.py` | Election, log replication, commit, state machine |
| `raftlab/cluster.py` | Deterministic network and crash simulation |
| `raftlab/chaos.py` | Fault schedule and safety checks |

Checks: at most one leader per term; all replicas agree after healing; every
confirmed write appears exactly once. A seed reproduces a run exactly.

## Does the tester work?

Two bugs can be switched on deliberately. In 500 runs each:

| Variant | Failed runs |
|---|---|
| Correct | 0 |
| `early-ack`: confirm before a majority has the write | 495 |
| `stale-vote`: skip Raft's up-to-date check when voting | 460 |

The correct version confirmed 127,109 writes across those runs.

## Limitations

- Network and disk are simulated; there are no real sockets or fsync.
- No snapshots, log compaction or membership changes.
- Reads are not tested, so linearizability is not verified.
- Passing runs are evidence, not proof of correctness.

## Possible next steps

TCP transport, durable write-ahead log, linearizability checking, snapshots.
# raft-failure-lab
