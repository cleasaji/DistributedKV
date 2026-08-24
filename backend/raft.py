"""
raft.py -- an implementation of the Raft consensus algorithm (Ongaro &
Ousterhout, "In Search of an Understandable Consensus Algorithm"), the
same algorithm etcd, CockroachDB, and Consul use for distributed
agreement.

This implementation simulates the cluster in a single process with a
deterministic "tick"-based clock (no real threads/sockets) so tests can
be fully deterministic and fast -- see README for why, and how this
maps onto a real networked deployment.

Covers the two core Raft mechanisms:
  1. Leader election: randomized election timeouts, terms, majority
     voting -- so exactly one leader is elected per term (or no leader,
     if a split vote occurs, and a new election starts).
  2. Log replication: the leader appends client commands to its log and
     replicates to followers; an entry is committed once a majority of
     nodes have it, at which point it's applied to the state machine.

Also simulates network partitions (drop messages between specific node
pairs) to test that the cluster tolerates a minority of nodes being
cut off, and that a stale leader steps down on discovering a higher term.
"""

import random
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class NodeState(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    command: tuple  # (op, key, value) e.g. ("SET", "x", "1")


@dataclass
class RaftNode:
    node_id: int
    cluster: "Cluster" = field(repr=False, default=None)

    current_term: int = 0
    voted_for: Optional[int] = None
    log: list[LogEntry] = field(default_factory=list)
    commit_index: int = -1
    last_applied: int = -1

    state: NodeState = NodeState.FOLLOWER
    election_deadline: int = 0
    votes_received: set = field(default_factory=set)

    # leader-only state: next log index to send to each follower
    next_index: dict = field(default_factory=dict)
    match_index: dict = field(default_factory=dict)

    kv_store: dict = field(default_factory=dict)

    def reset_election_timer(self):
        self.election_deadline = self.cluster.clock + random.randint(5, 10)

    def tick(self):
        if self.state != NodeState.LEADER and self.cluster.clock >= self.election_deadline:
            self.start_election()
        if self.state == NodeState.LEADER:
            self.send_heartbeats()

    # ---------------- elections ----------------
    def start_election(self):
        self.current_term += 1
        self.state = NodeState.CANDIDATE
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}
        self.reset_election_timer()

        last_log_index = len(self.log) - 1
        last_log_term = self.log[-1].term if self.log else 0

        for peer_id in self.cluster.other_node_ids(self.node_id):
            granted = self.cluster.send_request_vote(
                self.node_id, peer_id, self.current_term, last_log_index, last_log_term
            )
            if granted:
                self.votes_received.add(peer_id)

        if len(self.votes_received) > len(self.cluster.nodes) / 2:
            self.become_leader()

    def handle_request_vote(self, candidate_id, term, last_log_index, last_log_term) -> bool:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.state = NodeState.FOLLOWER

        if term < self.current_term:
            return False

        my_last_index = len(self.log) - 1
        my_last_term = self.log[-1].term if self.log else 0
        log_ok = (last_log_term > my_last_term) or (
            last_log_term == my_last_term and last_log_index >= my_last_index
        )

        if (self.voted_for is None or self.voted_for == candidate_id) and log_ok:
            self.voted_for = candidate_id
            self.reset_election_timer()
            return True
        return False

    def become_leader(self):
        self.state = NodeState.LEADER
        for peer_id in self.cluster.other_node_ids(self.node_id):
            self.next_index[peer_id] = len(self.log)
            self.match_index[peer_id] = -1

    # ---------------- log replication ----------------
    def client_append(self, command: tuple) -> bool:
        """Only the leader can accept client writes. Returns False if
        this node isn't currently the leader (client should retry
        against whoever the cluster reports as leader)."""
        if self.state != NodeState.LEADER:
            return False
        self.log.append(LogEntry(term=self.current_term, command=command))
        return True

    def send_heartbeats(self):
        for peer_id in self.cluster.other_node_ids(self.node_id):
            next_idx = self.next_index.get(peer_id, len(self.log))
            prev_index = next_idx - 1
            prev_term = self.log[prev_index].term if prev_index >= 0 else 0
            entries = self.log[next_idx:]

            success, match_index = self.cluster.send_append_entries(
                self.node_id, peer_id, self.current_term,
                prev_index, prev_term, entries, self.commit_index,
            )
            if success:
                self.next_index[peer_id] = match_index + 1
                self.match_index[peer_id] = match_index
            else:
                self.next_index[peer_id] = max(0, self.next_index.get(peer_id, len(self.log)) - 1)

        self.advance_commit_index()
        self.apply_committed()

    def advance_commit_index(self):
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n].term != self.current_term:
                continue
            replicas = 1  # self
            for peer_id in self.cluster.other_node_ids(self.node_id):
                if self.match_index.get(peer_id, -1) >= n:
                    replicas += 1
            if replicas > len(self.cluster.nodes) / 2:
                self.commit_index = n
                break

    def handle_append_entries(self, leader_id, term, prev_index, prev_term,
                               entries: list[LogEntry], leader_commit) -> tuple[bool, int]:
        if term < self.current_term:
            return False, -1

        self.current_term = term
        self.state = NodeState.FOLLOWER
        self.voted_for = leader_id
        self.reset_election_timer()

        if prev_index >= 0:
            if prev_index >= len(self.log) or self.log[prev_index].term != prev_term:
                return False, -1

        # append new entries, truncating any conflicting suffix
        insert_at = prev_index + 1
        for i, entry in enumerate(entries):
            idx = insert_at + i
            if idx < len(self.log):
                if self.log[idx].term != entry.term:
                    self.log = self.log[:idx]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log) - 1)
        self.apply_committed()

        return True, len(self.log) - 1

    def apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            op, key, *rest = self.log[self.last_applied].command
            if op == "SET":
                self.kv_store[key] = rest[0]
            elif op == "DELETE":
                self.kv_store.pop(key, None)


class Cluster:
    """Simulates a Raft cluster of N nodes in a single process with a
    logical clock. Supports dropping messages between specific node
    pairs to simulate a network partition."""

    def __init__(self, n_nodes: int = 5, seed: int = 42):
        random.seed(seed)
        self.clock = 0
        self.nodes: dict[int, RaftNode] = {}
        self.partitioned_pairs: set[tuple[int, int]] = set()
        for i in range(n_nodes):
            node = RaftNode(node_id=i, cluster=self)
            node.reset_election_timer()
            self.nodes[i] = node

    def other_node_ids(self, node_id):
        return [nid for nid in self.nodes if nid != node_id]

    def partition(self, node_a: int, node_b: int):
        self.partitioned_pairs.add((node_a, node_b))
        self.partitioned_pairs.add((node_b, node_a))

    def heal_partition(self, node_a: int, node_b: int):
        self.partitioned_pairs.discard((node_a, node_b))
        self.partitioned_pairs.discard((node_b, node_a))

    def _connected(self, a: int, b: int) -> bool:
        return (a, b) not in self.partitioned_pairs

    def send_request_vote(self, from_id, to_id, term, last_log_index, last_log_term) -> bool:
        if not self._connected(from_id, to_id):
            return False
        return self.nodes[to_id].handle_request_vote(from_id, term, last_log_index, last_log_term)

    def send_append_entries(self, from_id, to_id, term, prev_index, prev_term,
                             entries, leader_commit) -> tuple[bool, int]:
        if not self._connected(from_id, to_id):
            return False, -1
        return self.nodes[to_id].handle_append_entries(
            from_id, term, prev_index, prev_term, entries, leader_commit
        )

    def tick(self, n: int = 1):
        for _ in range(n):
            self.clock += 1
            for node in self.nodes.values():
                node.tick()

    def leader(self) -> Optional[RaftNode]:
        leaders = [n for n in self.nodes.values() if n.state == NodeState.LEADER]
        return leaders[0] if len(leaders) == 1 else None

    def run_until_leader_elected(self, max_ticks: int = 200) -> Optional[RaftNode]:
        for _ in range(max_ticks):
            self.tick()
            leader = self.leader()
            if leader:
                return leader
        return None

    def client_write(self, key: str, value: str, max_ticks: int = 100) -> bool:
        """Writes go through the current leader; the write is committed
        once replicated to a majority. Returns True once committed."""
        leader = self.leader() or self.run_until_leader_elected()
        if leader is None:
            return False
        leader.client_append(("SET", key, value))
        target_index = len(leader.log) - 1
        for _ in range(max_ticks):
            self.tick()
            if leader.commit_index >= target_index:
                return True
            if self.leader() is not leader:
                return False  # leadership changed mid-write
        return False

    def client_read(self, key: str) -> Optional[str]:
        leader = self.leader()
        if leader is None:
            return None
        return leader.kv_store.get(key)
