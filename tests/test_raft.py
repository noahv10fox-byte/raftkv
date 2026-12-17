from raftkv.raft import RaftCluster


def test_leader_election():
    c = RaftCluster(["a", "b", "c"], seed=1)
    leader = c.run_until_leader()
    assert leader in c.alive_nodes()


def test_replication():
    c = RaftCluster(["a", "b", "c"], seed=2)
    c.run_until_leader()
    assert c.submit(("put", "k", "v"))
    c.run_until_converged()
    for nid in c.alive_nodes():
        assert c.nodes[nid].store.get("k") == "v"


def test_fault_tolerance():
    c = RaftCluster(["a", "b", "c", "d", "e"], seed=3)
    c.run_until_leader()
    leader = c.leader()
    others = [n for n in c.alive_nodes() if n != leader]
    c.kill(others[0])
    c.kill(others[1])
    assert c.submit(("put", "x", "y"))
    c.run_until_converged()
    assert c.get("x") == "y"