import os
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from raft import Cluster, NodeState


def test_leader_elected_in_healthy_cluster():
    cluster = Cluster(n_nodes=5, seed=1)
    leader = cluster.run_until_leader_elected()
    assert leader is not None
    assert leader.state == NodeState.LEADER
    followers = [n for n in cluster.nodes.values() if n.node_id != leader.node_id]
    assert all(f.state == NodeState.FOLLOWER for f in followers)


def test_only_one_leader_per_term():
    cluster = Cluster(n_nodes=5, seed=2)
    cluster.run_until_leader_elected()
    for _ in range(50):
        cluster.tick()
        leaders_this_term = [
            n for n in cluster.nodes.values()
            if n.state == NodeState.LEADER
        ]
        # among nodes claiming leadership, no two should share the same term
        terms = [n.current_term for n in leaders_this_term]
        assert len(terms) == len(set(terms)), "two leaders in the same term!"


def test_client_write_replicates_and_commits():
    cluster = Cluster(n_nodes=5, seed=3)
    ok = cluster.client_write("x", "42")
    assert ok is True
    leader = cluster.leader()
    assert leader.kv_store.get("x") == "42"


def test_committed_write_replicated_to_majority():
    cluster = Cluster(n_nodes=5, seed=4)
    cluster.client_write("x", "42")
    cluster.tick(5)
    applied_count = sum(1 for n in cluster.nodes.values() if n.kv_store.get("x") == "42")
    assert applied_count >= 3  # majority of 5


def test_multiple_writes_applied_in_order():
    cluster = Cluster(n_nodes=5, seed=5)
    cluster.client_write("x", "1")
    cluster.client_write("x", "2")
    cluster.client_write("y", "hello")
    leader = cluster.leader()
    assert leader.kv_store["x"] == "2"
    assert leader.kv_store["y"] == "hello"


def test_cluster_tolerates_minority_partition():
    cluster = Cluster(n_nodes=5, seed=6)
    leader = cluster.run_until_leader_elected()
    # partition 2 of 5 nodes away (minority) -- cluster should still function
    other_ids = [nid for nid in cluster.nodes if nid != leader.node_id]
    isolated = other_ids[:2]
    for nid in isolated:
        for peer in cluster.nodes:
            if peer != nid:
                cluster.partition(nid, peer)

    ok = cluster.client_write("x", "still-works")
    assert ok is True


def test_delete_command_removes_key():
    cluster = Cluster(n_nodes=3, seed=7)
    cluster.client_write("x", "1")
    leader = cluster.leader()
    leader.client_append(("DELETE", "x"))
    target = len(leader.log) - 1
    for _ in range(50):
        cluster.tick()
        if leader.commit_index >= target:
            break
    assert "x" not in leader.kv_store


def test_stale_leader_steps_down_on_higher_term():
    cluster = Cluster(n_nodes=3, seed=8)
    leader = cluster.run_until_leader_elected()
    old_term = leader.current_term
    # simulate a higher-term AppendEntries arriving (as if another leader
    # was elected on the other side of a healed partition)
    leader.handle_append_entries(
        leader_id=(leader.node_id + 1) % 3, term=old_term + 5,
        prev_index=-1, prev_term=0, entries=[], leader_commit=-1,
    )
    assert leader.state == NodeState.FOLLOWER
    assert leader.current_term == old_term + 5


def test_three_node_cluster_also_works():
    cluster = Cluster(n_nodes=3, seed=9)
    ok = cluster.client_write("a", "b")
    assert ok is True
