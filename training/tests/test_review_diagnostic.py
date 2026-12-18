import unittest
from pathlib import Path
from unittest.mock import patch

from training.src.data import review_diagnostic as diagnostic


class DiagnosticTests(unittest.TestCase):
    def test_metrics_with_ties_and_exact_threshold(self):
        result = diagnostic.metrics([(0, .5), (1, .5), (1, .1), (0, .2)])
        for k in ('tp', 'fp', 'tn', 'fn'):
            self.assertEqual(result[k], 1)
        for k in ('precision', 'recall', 'f1', 'ap'):
            self.assertEqual(result[k], .5)
        self.assertEqual(diagnostic.metrics([(0, .1), (1, .2)])['ap'], 1)
        self.assertEqual(diagnostic.metrics([(0, .1), (1, .2)])['f1'], 0)
        for bad in [[], [(0, .1)], [(1, 1), (0, float('nan'))], [(0, 2), (1, .2)]]:
            with self.assertRaises(ValueError):
                diagnostic.metrics(bad)

    def test_only_four_other_groups_reach_fit(self):
        lives = (*diagnostic.TRAIN, 'live_003', 'live_004')
        packets = {l: dict(rows=[dict(segment_idx=i, text=f'{l}:{i}') for i in range(4)],
                           quarantined_segment_indices=[]) for l in lives}
        labels = {l: {i: dict(decision=y) for i, y in enumerate(('negative', 'positive', 'uncertain'))}
                  for l in lives}
        calls = []

        def spy(texts, targets, query):
            live = query[0].split(':')[0]
            calls.append(live)
            self.assertEqual(query, [live + ':0', live + ':1'])
            self.assertEqual(texts, [f'{l}:{i}' for l in diagnostic.TRAIN if l != live for i in range(2)])
            self.assertEqual(targets, [0, 1] * 4)
            return {name: [.2, .9] for name in diagnostic.MODELS}

        with patch.object(diagnostic, 'load_release', return_value=packets), \
             patch.object(diagnostic, '_human_decisions', return_value=labels):
            result = diagnostic.diagnose(Path('.'), spy)
        self.assertEqual(calls, list(diagnostic.TRAIN))
        self.assertEqual(result['skipped_uncertain'], 5)
        self.assertFalse(result['independent_evaluation'])
        self.assertEqual(result['summary']['M1']['tp'], 5)
