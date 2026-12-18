import unittest
from training.src.data.m4_experiment import split_rows, lookahead


def row(idx, live='live_001', run='a', label=-1):
    return dict(segment_idx=idx, start_sec=idx, end_sec=idx+1, live_id=live,
                context_run_id=run, label=label)


class ContextTests(unittest.TestCase):
    def test_live_and_run_boundaries(self):
        fit, val = split_rows([row(0), row(1, label=-2), row(3, run='b'),
                               row(0, 'live_002'), row(0, 'live_004', label=0)])
        self.assertEqual(list(map(len, fit)), [2, 1, 1])
        self.assertEqual(list(map(len, val)), [1])
        self.assertEqual(lookahead(fit, 16, 8)['p100_sec'], 1)

    def test_reject_test_gaps_and_unresolved_validation(self):
        for rows in ([row(0, 'live_003')], [row(0), row(2)], [row(0), dict(row(1), start_sec=1.1)],
                     [row(0, 'live_004')], [row(0), row(1, run='b'), row(2)], [row(1, label=2)]):
            with self.assertRaises(ValueError):
                split_rows(rows)

    def test_wait_for_last_overlapping_prediction(self):
        # [0..3], [2..5], [4..6] wait 3,2,3,2,2,1,0 s.
        runs = [[row(i) for i in range(7)]]
        self.assertEqual(lookahead(runs, 4, 2), dict(p50_sec=2, p95_sec=3, p100_sec=3))
        with self.assertRaises(ValueError):
            lookahead(runs, 4, 5)
