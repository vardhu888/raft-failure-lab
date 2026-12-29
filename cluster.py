"""Deterministic simulation: virtual clock, unreliable network, crashes."""
import random
from .raft import Node, Disk, LEADER


class Violation(Exception):
    pass


class Cluster:
    def __init__(self, size=5, seed=0, bugs=()):
        self.rng = random.Random(seed)
        self.bugs, self.ids = bugs, list(range(size))
        self.disks = {i: Disk() for i in self.ids}
        self.nodes, self.queue = {}, []
        self.now, self.drop, self.max_delay = 0, 0.0, 2
        self.group = {i: 0 for i in self.ids}
        self.acked, self.leaders = set(), {}
        for i in self.ids:
            self.restart(i)

    def restart(self, i):
        if i not in self.nodes:
            self.nodes[i] = Node(
                i, [p for p in self.ids if p != i], self.disks[i],
                lambda dst, msg, src=i: self._send(src, dst, msg),
                self.rng, self.acked.add, self.bugs)

    def crash(self, i):
        self.nodes.pop(i, None)  # memory is lost, the Disk stays

    def partition(self, side):
        self.group = {i: int(i in side) for i in self.ids}

    def heal(self):
        self.group = {i: 0 for i in self.ids}
        self.drop, self.max_delay = 0.0, 2
        for i in self.ids:
            self.restart(i)

    def _send(self, src, dst, msg):
        if self.rng.random() >= self.drop:
            due = self.now + self.rng.randint(1, self.max_delay)
            self.queue.append((due, src, dst, msg))

    def step(self):
        self.now += 1
        due = [m for m in self.queue if m[0] <= self.now]
        self.queue = [m for m in self.queue if m[0] > self.now]
        self.rng.shuffle(due)  # reordering
        for _, src, dst, msg in due:
            if dst in self.nodes and self.group[src] == self.group[dst]:
                self.nodes[dst].receive(src, msg)
        for node in list(self.nodes.values()):
            node.tick()
        for node in self.nodes.values():
            if node.role == LEADER:
                first = self.leaders.setdefault(node.disk.term, node.id)
                if first != node.id:
                    raise Violation(f"two leaders in term {node.disk.term}")

    def leader_ids(self):
        return [i for i, n in self.nodes.items() if n.role == LEADER]
