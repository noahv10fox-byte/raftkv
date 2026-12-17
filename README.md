# RaftKV

A distributed key-value store built on Raft consensus. It supports leader election, log replication, commit, and recovery from node failures in an in-process cluster.

## Quick start

```bash
raftkv --nodes 3 --steps 50
```

## Limits

- In-process simulation; no network transport yet
- No persistence or snapshots