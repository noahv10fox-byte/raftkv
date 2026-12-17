from raftkv.raft import RaftCluster
from raftkv.store import KVStore


def main():
    cluster = RaftCluster(["a", "b", "c"], seed=1)
    print("leader:", cluster.run_until_leader())
    kv = KVStore(cluster)
    kv.put("hello", "world")
    cluster.run_until_converged()
    print("value:", kv.get("hello"))


if __name__ == "__main__":
    main()