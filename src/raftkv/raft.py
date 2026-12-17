"""A small in-process Raft implementation."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class LogEntry:
    term: int
    index: int
    command: tuple


class RaftNode:
    def __init__(self, node_id: str, peers: list[str], *, seed: int = 0):
        self.id = node_id
        self.peers = peers
        self.alive = True
        self.rng = random.Random(seed + hash(node_id))
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []
        self.commit_index = 0
        self.last_applied = 0
        self.state = "follower"  # follower, candidate, leader
        self.leader_id: str | None = None
        self.votes = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.inbox: list[tuple[str, dict]] = []
        self.election_deadline = self._new_election_deadline()
        self.heartbeat_interval = 3
        self.heartbeat_counter = 0
        self.store: dict[str, Any] = {}
        self.applied_commands: list[tuple] = []

    def _new_election_deadline(self) -> int:
        return self.rng.randint(10, 20)

    def last_log_index(self) -> int:
        return self.log[-1].index if self.log else 0

    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def tick(self, cluster: "RaftCluster", outgoing: list) -> None:
        if not self.alive:
            return
        self.election_deadline -= 1
        if self.state != "leader" and self.election_deadline <= 0:
            self._start_election(cluster, outgoing)
        if self.state == "leader":
            self.heartbeat_counter += 1
            if self.heartbeat_counter >= self.heartbeat_interval:
                self.heartbeat_counter = 0
                self._replicate(cluster, outgoing)
        self._apply()

    def process_inbox(self, cluster: "RaftCluster", outgoing: list) -> None:
        if not self.alive:
            self.inbox.clear()
            return
        for src, msg in self.inbox:
            self._handle_message(src, msg, cluster, outgoing)
        self.inbox.clear()

    def _start_election(self, cluster, outgoing):
        self.state = "candidate"
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.election_deadline = self._new_election_deadline()
        for peer in self.peers:
            if peer in cluster.nodes and cluster.nodes[peer].alive:
                outgoing.append((self.id, peer, {
                    "type": "RequestVote",
                    "term": self.current_term,
                    "candidate": self.id,
                    "last_log_index": self.last_log_index(),
                    "last_log_term": self.last_log_term(),
                }))

    def _handle_message(self, src, msg, cluster, outgoing):
        mtype = msg["type"]
        term = msg.get("term", 0)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.state = "follower"
            self.leader_id = None
        if mtype == "RequestVote":
            self._handle_vote_request(src, msg, outgoing)
        elif mtype == "RequestVoteReply":
            self._handle_vote_reply(src, msg, cluster, outgoing)
        elif mtype == "AppendEntries":
            self._handle_append(src, msg, outgoing)
        elif mtype == "AppendEntriesReply":
            self._handle_append_reply(src, msg, cluster, outgoing)

    def _handle_vote_request(self, src, msg, outgoing):
        term = msg["term"]
        candidate = msg["candidate"]
        grant = False
        if term >= self.current_term:
            if self.voted_for is None or self.voted_for == candidate:
                if msg["last_log_term"] > self.last_log_term() or (
                    msg["last_log_term"] == self.last_log_term()
                    and msg["last_log_index"] >= self.last_log_index()
                ):
                    grant = True
                    self.voted_for = candidate
                    self.current_term = term
                    self.state = "follower"
                    self.election_deadline = self._new_election_deadline()
        outgoing.append((self.id, src, {
            "type": "RequestVoteReply",
            "term": self.current_term,
            "from": self.id,
            "vote_granted": grant,
        }))

    def _handle_vote_reply(self, src, msg, cluster, outgoing):
        if self.state != "candidate":
            return
        if msg.get("vote_granted"):
            self.votes.add(msg["from"])
            majority = (len(self.peers) + 1) // 2 + 1
            if len(self.votes) >= majority:
                self._become_leader(cluster, outgoing)

    def _become_leader(self, cluster, outgoing):
        self.state = "leader"
        self.leader_id = self.id
        self.next_index = {p: self.last_log_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self._replicate(cluster, outgoing)

    def _replicate(self, cluster, outgoing):
        for peer in self.peers:
            if peer not in cluster.nodes or not cluster.nodes[peer].alive:
                continue
            ni = self.next_index.get(peer, self.last_log_index() + 1)
            prev_index = ni - 1
            prev_term = 0
            for e in self.log:
                if e.index == prev_index:
                    prev_term = e.term
            entries = [e for e in self.log if e.index >= ni]
            outgoing.append((self.id, peer, {
                "type": "AppendEntries",
                "term": self.current_term,
                "leader": self.id,
                "prev_log_index": prev_index,
                "prev_log_term": prev_term,
                "entries": [{"term": e.term, "index": e.index, "command": e.command} for e in entries],
                "leader_commit": self.commit_index,
            }))

    def _handle_append(self, src, msg, outgoing):
        term = msg["term"]
        if term < self.current_term:
            outgoing.append((self.id, src, {"type": "AppendEntriesReply", "term": self.current_term, "from": self.id, "success": False, "match_index": self.last_log_index()}))
            return
        self.current_term = term
        self.state = "follower"
        self.leader_id = msg["leader"]
        self.election_deadline = self._new_election_deadline()
        prev_index = msg["prev_log_index"]
        prev_term = msg["prev_log_term"]
        ok = True
        if prev_index > 0:
            found = None
            for e in self.log:
                if e.index == prev_index:
                    found = e
                    break
            if found is None or found.term != prev_term:
                ok = False
        if ok:
            for e in msg["entries"]:
                existing = [x for x in self.log if x.index == e["index"]]
                if existing:
                    if existing[0].term != e["term"]:
                        self.log = [x for x in self.log if x.index < e["index"]]
                if not any(x.index == e["index"] for x in self.log):
                    self.log.append(LogEntry(term=e["term"], index=e["index"], command=tuple(e["command"])))
            if msg["leader_commit"] > self.commit_index:
                self.commit_index = min(msg["leader_commit"], self.last_log_index())
        outgoing.append((self.id, src, {
            "type": "AppendEntriesReply",
            "term": self.current_term,
            "from": self.id,
            "success": ok,
            "match_index": self.last_log_index(),
            "prev_index": prev_index,
        }))

    def _handle_append_reply(self, src, msg, cluster, outgoing):
        if self.state != "leader":
            return
        peer = src
        if msg.get("success"):
            self.match_index[peer] = max(self.match_index.get(peer, 0), msg["match_index"])
            self.next_index[peer] = self.match_index[peer] + 1
        else:
            self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)
        for idx in range(self.last_log_index(), self.commit_index, -1):
            count = 1
            for peer in self.peers:
                if self.match_index.get(peer, 0) >= idx:
                    count += 1
            majority = (len(self.peers) + 1) // 2 + 1
            if count >= majority:
                entry_term = None
                for e in self.log:
                    if e.index == idx:
                        entry_term = e.term
                if entry_term == self.current_term:
                    self.commit_index = idx
                    break
        self._apply()

    def _apply(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = None
            for e in self.log:
                if e.index == self.last_applied:
                    entry = e
                    break
            if entry is not None:
                self._apply_command(entry.command)
                self.applied_commands.append(entry.command)

    def _apply_command(self, cmd):
        op = cmd[0]
        if op == "put":
            self.store[cmd[1]] = cmd[2]
        elif op == "delete":
            self.store.pop(cmd[1], None)

    def submit(self, command: tuple) -> int | None:
        if self.state != "leader":
            return None
        idx = self.last_log_index() + 1
        self.log.append(LogEntry(term=self.current_term, index=idx, command=tuple(command)))
        return idx

    def is_leader(self) -> bool:
        return self.state == "leader"


class RaftCluster:
    def __init__(self, node_ids: list[str], *, seed: int = 0):
        self.node_ids = list(node_ids)
        self.nodes = {nid: RaftNode(nid, [p for p in node_ids if p != nid], seed=seed) for nid in node_ids}
        self.ticks = 0

    def step(self, n: int = 1) -> None:
        for _ in range(n):
            outgoing = []
            for node in self.nodes.values():
                node.process_inbox(self, outgoing)
            for node in self.nodes.values():
                node.tick(self, outgoing)
            for src, dst, msg in outgoing:
                if dst in self.nodes and self.nodes[dst].alive:
                    self.nodes[dst].inbox.append((src, msg))
            self.ticks += 1

    def alive_nodes(self) -> list[str]:
        return [nid for nid, n in self.nodes.items() if n.alive]

    def leader(self) -> str | None:
        for nid, n in self.nodes.items():
            if n.alive and n.is_leader():
                return nid
        return None

    def submit(self, command: tuple) -> bool:
        lid = self.leader()
        if lid is None:
            return False
        idx = self.nodes[lid].submit(command)
        return idx is not None

    def get(self, key: str):
        lid = self.leader()
        if lid is None:
            for nid, n in self.nodes.items():
                if n.alive:
                    return n.store.get(key)
            return None
        return self.nodes[lid].store.get(key)

    def kill(self, node_id: str) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].alive = False

    def restart(self, node_id: str) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].alive = True
            self.nodes[node_id].election_deadline = self.nodes[node_id]._new_election_deadline()

    def run_until_leader(self, max_steps: int = 200) -> str | None:
        for _ in range(max_steps):
            if self.leader() is not None:
                return self.leader()
            self.step()
        return self.leader()

    def run_until_converged(self, max_steps: int = 200) -> None:
        for _ in range(max_steps):
            self.step()
            commits = {n.commit_index for n in self.nodes.values() if n.alive}
            applied = {n.last_applied for n in self.nodes.values() if n.alive}
            pending = any(n.last_log_index() > n.commit_index for n in self.nodes.values() if n.alive)
            if not pending and len(commits) == 1 and commits == applied:
                break