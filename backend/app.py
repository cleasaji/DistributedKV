"""
app.py -- FastAPI service exposing the simulated Raft cluster as a
simple key-value HTTP API. Since the cluster is simulated in-process
(see raft.py's module docstring for why), this API is single-process
too -- it demonstrates the consensus algorithm and its API surface,
not a deployable multi-machine cluster. See README for the real-world
deployment path.
"""

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from raft import Cluster

app = FastAPI(title="DistributedKV", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

cluster = Cluster(n_nodes=5, seed=123)
cluster.run_until_leader_elected()


class SetRequest(BaseModel):
    key: str
    value: str


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/cluster/status")
def cluster_status():
    return {
        "nodes": [
            {"node_id": n.node_id, "state": n.state.value, "term": n.current_term,
             "log_length": len(n.log), "commit_index": n.commit_index}
            for n in cluster.nodes.values()
        ],
        "leader_id": cluster.leader().node_id if cluster.leader() else None,
    }


@app.put("/kv")
def set_key(req: SetRequest):
    ok = cluster.client_write(req.key, req.value)
    if not ok:
        raise HTTPException(503, "no leader available / write did not commit — retry")
    return {"key": req.key, "value": req.value, "committed": True}


@app.get("/kv/{key}")
def get_key(key: str):
    value = cluster.client_read(key)
    if value is None:
        raise HTTPException(404, "key not found (or no leader)")
    return {"key": key, "value": value}


@app.delete("/kv/{key}")
def delete_key(key: str):
    leader = cluster.leader()
    if leader is None:
        raise HTTPException(503, "no leader available")
    leader.client_append(("DELETE", key))
    target = len(leader.log) - 1
    for _ in range(100):
        cluster.tick()
        if leader.commit_index >= target:
            return {"key": key, "deleted": True}
    raise HTTPException(503, "delete did not commit — retry")


@app.post("/cluster/partition")
def partition_node(node_id: int):
    """Demo endpoint: isolate a node from the rest of the cluster to
    show fault tolerance (a minority partition shouldn't stop writes)."""
    for peer_id in cluster.nodes:
        if peer_id != node_id:
            cluster.partition(node_id, peer_id)
    return {"partitioned_node": node_id}


@app.post("/cluster/heal")
def heal_node(node_id: int):
    for peer_id in cluster.nodes:
        if peer_id != node_id:
            cluster.heal_partition(node_id, peer_id)
    return {"healed_node": node_id}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8012, reload=True)
