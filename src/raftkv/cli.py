"""CLI for RaftKV demo."""

from __future__ import annotations

import argparse

from .raft import RaftCluster
from .store import KVStore


def main(argv=None):
    parser = argparse.ArgumentParser(prog="raftkv")
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--steps", type=int, default=50)
    args = parser.parse_args(argv)

    cluster = RaftCluster([f"n{i}" for i in range(args.nodes)])
    leader = cluster.run_until_leader()
    print(f"leader={leader}")
    kv = KVStore(cluster)
    kv.put("hello", "world")
    cluster.run_until_converged()
    print(f"hello={kv.get('hello')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())