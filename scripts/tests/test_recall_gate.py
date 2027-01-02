"""Tests for the Recall@10 baseline gate (roadmap P1 recall gate).

checkpoint.compare_baseline_file historically gated on QPS/index-time only,
which rewards a disconnected graph (it reports fast). Since bench-tool gained
-recall, a Recall@10 drop of more than 1 point (absolute) must fail the
comparison regardless of QPS movement, and runs without recall data on either
side must behave exactly as before.
"""

import json
import os
import sys
import tempfile
import unittest

_HERE = os.path.dirname(os.path.abspath(__file__))
_SCRIPTS_DIR = os.path.dirname(_HERE)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

from benchmark import checkpoint


def _cfg(recall, qps=1000.0):
    mode = {"qps": qps}
    if recall is not None:
        mode["recall_at_10"] = recall
    return {
        "configs": [
            {
                "dim": 128,
                "dtype": "float32",
                "count": 10000,
                "search": {"dense": mode},
                "ingest": {"indexing_duration_seconds": 10.0},
            }
        ]
    }


class TestRecallGate(unittest.TestCase):
    def _compare(self, baseline, current):
        with tempfile.TemporaryDirectory() as d:
            b = os.path.join(d, "baseline.json")
            r = os.path.join(d, "current.json")
            with open(b, "w") as f:
                json.dump(baseline, f)
            with open(r, "w") as f:
                json.dump(current, f)
            return checkpoint.compare_baseline_file(r, b, 10.0)

    def test_recall_drop_fails_despite_qps_gain(self):
        with self.assertRaises(SystemExit) as cm:
            self._compare(_cfg(0.95), _cfg(0.90, qps=2000.0))
        self.assertEqual(cm.exception.code, 1)

    def test_small_recall_drop_passes(self):
        # 0.95 -> 0.945 is a 0.005 drop, inside the 0.01 tolerance.
        self.assertIsNone(self._compare(_cfg(0.95), _cfg(0.945)))

    def test_recall_gain_passes(self):
        self.assertIsNone(self._compare(_cfg(0.90), _cfg(0.95)))

    def test_missing_recall_behaves_as_before(self):
        # Neither side recorded recall (old baseline): QPS-only comparison.
        self.assertIsNone(self._compare(_cfg(None), _cfg(None, qps=2000.0)))
        # Only one side recorded it: no recall verdict possible.
        self.assertIsNone(self._compare(_cfg(0.95), _cfg(None)))
        self.assertIsNone(self._compare(_cfg(None), _cfg(0.10)))


if __name__ == "__main__":
    unittest.main()
