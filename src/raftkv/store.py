"""Key-value state machine wrapper (uses Raft log)."""

from __future__ import annotations

from .raft import RaftCluster


class KVStore:
    def __init__(self, cluster: RaftCluster):
        self.cluster = cluster

    def put(self, key: str, value: str) -> bool:
        return self.cluster.submit(("put", key, value))

    def delete(self, key: str) -> bool:
        return self.cluster.submit(("delete", key))

    def get(self, key: str):
        return self.cluster.get(key)