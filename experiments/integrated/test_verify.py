import gzip
import tempfile
import unittest
from pathlib import Path

from verify import INITIAL, check_sequence, describe, history, validate


class CheckTrace(unittest.TestCase):
    def trace(self, body):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "duplicate.csv.gz"
        with gzip.open(path, "wt") as out:
            out.write(body)
        return path

    def test_accounting(self):
        path = self.trace(
            "0,0,invoke,0,10,200,OK+OK,999999999\n"
            "1,0,invoke,100,150,400,UNAVAILABLE+OK,999999998\n"
            "2,0,invoke,300,-1,-1,MISSED,-1\n"
            "3,0,invoke,400,410,1100000,TIMEOUT+TIMEOUT,-1\n"
        )
        stats = describe(path, 1)
        self.assertEqual(stats["sent"], 3)
        self.assertEqual(stats["success"], 2)
        self.assertEqual(stats["p99"], 1099.6)
        self.assertEqual(stats["outcomes"], {"ok": 2, "error": 1, "missed": 1})
        balances = {0: INITIAL}
        validate(
            history([("r", path)]),
            balances,
            {
                "final": {0: INITIAL - 3},
                "resolved": [(0, "r3", INITIAL - 3)],
                "mutations": 3,
                "unresolved": 0,
            },
        )
        self.assertEqual(balances[0], INITIAL - 3)

    def test_stale_read_and_reordered_completions(self):
        earlier = self.trace(
            "1,0,invoke,1,1,2,OK,999999998\n"
            "0,0,invoke,0,0,4,OK,999999999\n"
            "2,0,invoke,3,-1,-1,MISSED,-1\n"
            "3,0,invoke,4,-1,-1,MISSED,-1\n"
            "4,0,read,5,5,6,OK,999999999\n"
        )
        with self.assertRaisesRegex(AssertionError, "stale"):
            history([("r", earlier)])

    def test_failed_window_requires_stable_receipts_and_public_balances(self):
        from failed import validate as diagnostic

        path = self.trace("0,0,invoke,0,1,2,OK,999999999\n1,0,invoke,3,4,50,UNAVAILABLE,-1\n")
        result = {
            "unchanged": True,
            "initial": {0: INITIAL},
            "final": {0: INITIAL - 1},
            "receipts": [["b0", "r0"]],
        }
        files = [("r", path)]
        for change in (
            {"unchanged": False},
            {"final": {0: INITIAL}},
            {"receipts": [["b0", "r1"]]},
            {"receipts": [["b0", "r0"], ["b0", "r0"]]},
        ):
            with self.assertRaises(AssertionError):
                diagnostic(dict(result, **change), files)
        diagnostic(result, files)

    def test_duplicate_or_lost_spend(self):
        for values, after in [([9, 9], 8), ([9, 8], 7), ([8], 9)]:
            with self.assertRaises(AssertionError):
                check_sequence(10, values, after)


class Matrix(unittest.TestCase):
    def test_suites(self):
        from types import SimpleNamespace

        from run import SCENARIOS, matrix

        args = SimpleNamespace(
            suite="quick",
            revision="test",
            stored=None,
            active=None,
            warm=None,
            seconds=None,
            reps=None,
            seed=19,
            rate=220,
            iterations=0,
        )
        quick = list(matrix(args))
        self.assertEqual(len(quick), 6)
        self.assertEqual(sum(len(points) for _, points in quick), 37)
        args.suite = "full"
        groups = list(matrix(args))
        self.assertEqual(len(groups), len(dict(groups)))
        for _, points in groups:
            self.assertEqual(len(points), 1)
            p = points[0]
            self.assertEqual(
                (p["stored"], p["active"], p["warm"], p["seconds"]), (100000, 10000, 60, 300)
            )
        for rep in range(3):
            for policy in ("hrw", "load"):
                points = [p for _, (p,) in groups if p["rep"] == rep and p["policy"] == policy]
                self.assertEqual({p["scenario"] for p in points}, set(SCENARIOS))
                for profile in (0, 6000000):
                    self.assertEqual(
                        {p["workers"] for p in points if p["iterations"] == profile}, {1, 2, 4}
                    )
