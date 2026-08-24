# 🗳️ DistributedKV

A **Raft-consensus distributed key-value store** — an implementation of
the Raft algorithm (Ongaro & Ousterhout's *"In Search of an
Understandable Consensus Algorithm"*), the same algorithm etcd,
CockroachDB, and Consul use for distributed agreement.

> General software-engineering portfolio project (not AI/cybersecurity)
> — the classic Google/Microsoft systems-design interview topic:
> leader election, log replication, and fault tolerance under partition.

---

## What it demonstrates

- **Leader election**: randomized election timeouts, terms, majority
  voting — exactly one leader per term (or a new election on split vote).
- **Log replication**: the leader appends client writes to its log and
  replicates to followers; an entry commits once a **majority** of nodes
  have it, then gets applied to the key-value state machine.
- **Fault tolerance**: the cluster keeps accepting writes as long as a
  majority of nodes can communicate, even if a minority is partitioned
  away — tested explicitly, not just asserted.
- **Term-based leader step-down**: a leader that discovers a higher term
  (as if outvoted by a fresher election elsewhere) steps down to
  follower immediately — the core safety property that prevents split-
  brain writes.

## A key design decision, stated upfront

This implementation **simulates the cluster in a single process** with
a deterministic logical clock (`Cluster.tick()`), instead of running
real nodes over real sockets/threads. This is a deliberate tradeoff:

- ✅ **Fully deterministic tests** — the 50-seed stress test never
  flakes, because there's no real network jitter to fight.
- ✅ **The actual consensus logic is unchanged** — `RaftNode` doesn't
  know it's being simulated; `handle_request_vote`/`handle_append_entries`
  are the same functions a networked version would call from gRPC/HTTP
  handlers.
- ❌ It is **not** a deployable multi-machine cluster as-is. To run this
  on real machines, replace `Cluster.send_request_vote`/
  `send_append_entries` (currently direct Python calls) with real RPCs
  (gRPC is the standard choice for Raft implementations) — the
  `RaftNode` class itself needs no changes.

This tradeoff is explained here explicitly rather than left for you to
discover, because "did you build a real network layer" is exactly the
kind of question a systems-design interviewer will ask — you should be
able to say precisely what's simulated and why.

## Example

```python
from raft import Cluster

cluster = Cluster(n_nodes=5)
cluster.run_until_leader_elected()

cluster.client_write("x", "42")     # replicated to majority, then committed
print(cluster.client_read("x"))     # "42"

# fault tolerance: isolate 1 of 5 nodes (a majority still remains)
cluster.partition(1, 0); cluster.partition(1, 2); cluster.partition(1, 3); cluster.partition(1, 4)
cluster.client_write("y", "still works")  # succeeds -- majority still connected
```

## Project structure

```
DistributedKV/
├── backend/
│   ├── raft.py               # Raft implementation: election + replication + partition simulation
│   ├── app.py                  # FastAPI wrapper exposing the cluster as a KV HTTP API
│   ├── tests/
│   │   └── test_raft.py          # 9 tests incl. partition tolerance + leader step-down
├── frontend/
│   └── index.html                # live cluster visualization + fault-injection demo
├── requirements.txt
└── README.md
```

## Running it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cd backend
python -m pytest tests/ -q   # 9/9 should pass
python app.py                 # FastAPI on http://localhost:8012
```

Open `frontend/index.html` — watch the 5-node cluster elect a leader,
write/read keys, and try the partition button to see the cluster keep
accepting writes as long as a majority stays connected.

## What's tested (9 tests, + a 50-seed stress run)

Leader elected in a healthy cluster, **exactly one leader per term**
(no split-brain), client writes replicating and committing, committed
writes reaching a majority of nodes, multiple writes applying in order,
**cluster tolerating a minority partition** (writes still succeed),
delete commands, **stale leader stepping down on discovering a higher
term** (the core safety property), and a smaller 3-node cluster also
working correctly.

## Honest limitations / what a real deployment adds on top

Beyond the simulated-vs-real-network point above: no log compaction/
snapshotting (the log grows unboundedly here — real Raft implementations
snapshot periodically), no persistent storage (a real node must persist
`current_term`/`voted_for`/`log` to disk before responding to RPCs, so
it can recover correctly after a crash), and no dynamic cluster
membership changes (adding/removing nodes safely is a whole additional
protocol in the Raft paper, §6, not implemented here).

## What to say about this in an interview

- "I implemented Raft's core safety properties — election safety, log
  matching, leader completeness — and tested the failure modes
  explicitly: partition tolerance and stale-leader step-down, not just
  the happy path."
- Be ready to explain *why* a majority is required for both election and
  commit (it guarantees any two majorities overlap by at least one node,
  which is what prevents split-brain).
- Be upfront that this is a simulated single-process cluster and explain
  exactly what would change for a real networked deployment — that's the
  answer that shows you understand the algorithm vs. the engineering
  around it.

## License

MIT — see `LICENSE`.
