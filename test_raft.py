import unittest
from raftlab.chaos import run
from raftlab.cluster import Cluster


class RaftTests(unittest.TestCase):
    def test_elects_one_leader(self):
        c = Cluster(seed=1)
        for _ in range(200):
            c.step()
        self.assertEqual(len(c.leader_ids()), 1)

    def test_safe_under_faults(self):
        for seed in range(30):
            r = run(seed)
            self.assertIsNone(r["error"], f"seed {seed}: {r['error']}")
            self.assertGreater(r["confirmed"], 0)

    def test_checker_catches_planted_bugs(self):
        for bug in ("early-ack", "stale-vote"):
            with self.subTest(bug=bug):
                self.assertTrue(any(run(s, bugs=[bug])["error"] for s in range(50)))

    def test_same_seed_same_result(self):
        self.assertEqual(run(7), run(7))


if __name__ == "__main__":
    unittest.main()
