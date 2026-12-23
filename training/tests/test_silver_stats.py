"""Synthetic, data-free tests of selective silver suggestion statistics."""

import copy
import json
import unittest

from training.src.data.silver_stats import summarize


class SilverStatsTests(unittest.TestCase):
    def test_mixed_counts_and_conditional_accuracy(self):
        pairs = ([(1, 'positive')] * 3 + [(0, 'positive')]
                 + [(0, 'negative')] * 2 + [(1, 'negative')]
                 + [(1, 'uncertain'), (0, 'uncertain')])
        before = copy.deepcopy(pairs)
        result = summarize(pairs)
        self.assertEqual(pairs, before)
        self.assertEqual([result[key] for key in ('n', 'decided', 'tp', 'fp', 'tn', 'fn')],
                         [9, 7, 3, 1, 2, 1])
        self.assertAlmostEqual(result['coverage'], 7 / 9)
        self.assertAlmostEqual(result['positive_precision'], 3 / 4)
        self.assertAlmostEqual(result['negative_precision'], 2 / 3)
        self.assertAlmostEqual(result['accuracy'], 5 / 7)
        # Independent reference values for two-sided 95% Wilson score intervals.
        for actual, expected in zip(result['positive_precision_ci95'],
                                    [0.300641842582402, 0.9544127391902995]):
            self.assertAlmostEqual(actual, expected)
        for actual, expected in zip(result['negative_precision_ci95'],
                                    [0.2076596008020477, 0.9385080552796037]):
            self.assertAlmostEqual(actual, expected)
        self.assertEqual(json.loads(json.dumps(result, allow_nan=False)), result)

    def test_empty(self):
        result = summarize([])
        for key in ('n', 'decided', 'tp', 'fp', 'tn', 'fn'):
            self.assertEqual(result[key], 0)
        for key in ('coverage', 'accuracy', 'positive_precision', 'negative_precision',
                    'positive_precision_ci95', 'negative_precision_ci95'):
            self.assertIsNone(result[key])

    def test_all_uncertain(self):
        result = summarize([(0, 'uncertain'), (1, 'uncertain')])
        self.assertEqual(result['n'], 2)
        self.assertEqual(result['decided'], 0)
        self.assertEqual(result['coverage'], 0)
        for key in ('accuracy', 'positive_precision', 'negative_precision',
                    'positive_precision_ci95', 'negative_precision_ci95'):
            self.assertIsNone(result[key])

    def test_single_class_and_extreme_intervals(self):
        for suggestion, gold, key, missing in (
                ('positive', 1, 'positive', 'negative'),
                ('negative', 0, 'negative', 'positive')):
            for correct in (False, True):
                with self.subTest(suggestion=suggestion, correct=correct):
                    result = summarize([(gold if correct else 1 - gold, suggestion)])
                    self.assertEqual(result[f'{key}_precision'], int(correct))
                    self.assertEqual(result['accuracy'], int(correct))
                    self.assertIsNone(result[f'{missing}_precision'])
                    self.assertIsNone(result[f'{missing}_precision_ci95'])
                    low, high = result[f'{key}_precision_ci95']
                    self.assertGreaterEqual(low, 0)
                    self.assertLessEqual(high, 1)
                    self.assertAlmostEqual(low, 0.20654931437723745 if correct else 0)
                    self.assertAlmostEqual(high, 1 if correct else 0.7934506856227626)

    def test_invalid_values(self):
        for pair in ((-1, 'positive'), (2, 'negative'), (True, 'positive'),
                     (1.0, 'positive'), ('1', 'positive'), (0, 'unknown'),
                     (0, None)):
            with self.subTest(pair=pair), self.assertRaises(ValueError):
                summarize([pair])


if __name__ == '__main__':
    unittest.main()
