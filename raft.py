"""One Raft node. It does no I/O: the cluster feeds it ticks and messages."""
from collections import namedtuple

# op_id is None for the no-op a new leader appends
Entry = namedtuple("Entry", "term op_id key value")
FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


class Disk:
    """State that survives a crash (simulated stable storage)."""
    def __init__(self):
        self.term, self.voted_for = 0, None
        self.log = [Entry(0, None, None, None)]  # index 0 is a sentinel


class Node:
    def __init__(self, nid, peers, disk, send, rng, ack, bugs=()):
        self.id, self.peers, self.disk = nid, peers, disk
        self.send, self.rng, self.ack, self.bugs = send, rng, ack, set(bugs)
        self.role, self.commit, self.applied = FOLLOWER, 0, 0
        self.kv, self.seen = {}, set()
        self.votes, self.next, self.match = set(), {}, {}
        self._reset_timer()

    # --- timers ---
    def _reset_timer(self):
        self.timer = self.rng.randint(15, 30)

    def tick(self):
        self.timer -= 1
        if self.timer > 0:
            return
        if self.role == LEADER:
            self._broadcast()
        else:
            self._start_election()

    def _last(self):
        return len(self.disk.log) - 1

    def _majority(self, count):
        return count > (len(self.peers) + 1) // 2

    def _step_down(self, term):
        self.disk.term, self.disk.voted_for = term, None
        self.role = FOLLOWER

    # --- election ---
    def _start_election(self):
        d = self.disk
        d.term += 1
        d.voted_for, self.role, self.votes = self.id, CANDIDATE, {self.id}
        self._reset_timer()
        for p in self.peers:
            self.send(p, ("vote_req", d.term, self._last(), d.log[-1].term))

    def _become_leader(self):
        self.role = LEADER
        self.next = {p: self._last() + 1 for p in self.peers}
        self.match = {p: 0 for p in self.peers}
        # a no-op lets entries from earlier terms get committed (Raft 5.4.2)
        self.disk.log.append(Entry(self.disk.term, None, None, None))
        self._broadcast()

    # --- replication ---
    def _broadcast(self):
        self.timer = 5  # heartbeat interval
        for p in self.peers:
            self._replicate(p)

    def _replicate(self, p):
        prev = self.next[p] - 1
        self.send(p, ("append_req", self.disk.term, prev,
                      self.disk.log[prev].term,
                      tuple(self.disk.log[prev + 1:]), self.commit))

    def propose(self, op_id, key, value):
        """Client write. Returns False if this node is not the leader."""
        if self.role != LEADER:
            return False
        self.disk.log.append(Entry(self.disk.term, op_id, key, value))
        if "early-ack" in self.bugs:
            self.ack(op_id)  # WRONG: a majority does not have it yet
        self._broadcast()
        return True

    def receive(self, src, msg):
        kind, term = msg[0], msg[1]
        d = self.disk
        if term > d.term:
            self._step_down(term)
        if kind == "vote_req":
            last_index, last_term = msg[2], msg[3]
            up_to_date = (last_term, last_index) >= (d.log[-1].term, self._last())
            if "stale-vote" in self.bugs:
                up_to_date = True  # WRONG: may elect a leader missing data
            grant = term == d.term and d.voted_for in (None, src) and up_to_date
            if grant:
                d.voted_for = src
                self._reset_timer()
            self.send(src, ("vote_rep", d.term, grant))
        elif kind == "vote_rep":
            if self.role == CANDIDATE and term == d.term and msg[2]:
                self.votes.add(src)
                if self._majority(len(self.votes)):
                    self._become_leader()
        elif kind == "append_req":
            self._on_append(src, *msg[1:])
        elif kind == "append_rep" and self.role == LEADER and term == d.term:
            ok, index = msg[2], msg[3]
            if ok:
                self.match[src] = max(self.match[src], index)
                self.next[src] = self.match[src] + 1
                self._advance_commit()
            else:
                self.next[src] = max(1, min(self.next[src] - 1, index + 1))
                self._replicate(src)

    def _on_append(self, src, term, prev, prev_term, entries, leader_commit):
        d = self.disk
        if term < d.term:
            self.send(src, ("append_rep", d.term, False, 0))
            return
        self.role = FOLLOWER
        self._reset_timer()
        if prev > self._last() or d.log[prev].term != prev_term:
            self.send(src, ("append_rep", d.term, False, min(prev - 1, self._last())))
            return
        for i, entry in enumerate(entries, prev + 1):
            # truncate only on a real conflict: old messages can arrive late
            if i <= self._last() and d.log[i].term != entry.term:
                del d.log[i:]
            if i > self._last():
                d.log.append(entry)
        match = prev + len(entries)
        self.commit = max(self.commit, min(leader_commit, match))
        self._apply()
        self.send(src, ("append_rep", d.term, True, match))

    def _advance_commit(self):
        for i in range(self._last(), self.commit, -1):
            if self.disk.log[i].term != self.disk.term:
                break  # only count replicas for current-term entries
            if self._majority(1 + sum(m >= i for m in self.match.values())):
                self.commit = i
                self._apply()
                break

    def _apply(self):
        while self.applied < self.commit:
            self.applied += 1
            e = self.disk.log[self.applied]
            if e.op_id is None:
                continue
            if e.op_id not in self.seen:  # client retries apply only once
                self.seen.add(e.op_id)
                self.kv[e.key] = self.kv.get(e.key, ()) + (e.value,)
            if self.role == LEADER:
                self.ack(e.op_id)
