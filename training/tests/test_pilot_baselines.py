"""Synthetic pilot baseline checks without datasets or encoder artifacts."""
import unittest
from unittest.mock import patch

import numpy as np

from training.src.data import diagnostic_models, m2_diagnostic, pilot_baselines


class SyntheticEncoder:
    def __init__(self):
        self.calls = []

    def encode(self, texts):
        self.calls.append(list(texts))
        return np.asarray([[float('giúp' in text), float(len(text) % 7)]
                           for text in texts], dtype=np.float64).reshape(-1, 2)


class PilotBaselinesTests(unittest.TestCase):
    def setUp(self):
        self.fit = [('giúp da đẹp', 1), ('xin chào', 0),
                    ('hẹn gặp lại', 0), ('cảm ơn', 0)]
        self.query = ['giúp dưỡng da', 'chào buổi sáng']

    def test_matches_existing_baselines_and_uses_only_fit_labels(self):
        encoder = SyntheticEncoder()
        texts, labels = map(list, zip(*self.fit))
        expected = diagnostic_models.predict(texts, labels, self.query)
        reference = SyntheticEncoder()
        x, z = reference.encode(texts), reference.encode(self.query)
        expected.update({name: m2_diagnostic.logistic(x, labels, z, balanced)
                         for name, balanced in [('M2', False), ('M2_balanced', True)]})
        with patch.object(diagnostic_models, 'predict', wraps=diagnostic_models.predict) as sparse:
            with patch.object(m2_diagnostic, 'logistic', wraps=m2_diagnostic.logistic) as dense:
                actual = pilot_baselines.predict(self.fit, self.query, encoder)
        sparse.assert_called_once_with(texts, labels, self.query)
        self.assertEqual(encoder.calls, [texts, self.query])
        self.assertEqual(dense.call_count, 2)
        for call, balanced in zip(dense.call_args_list, (False, True)):
            np.testing.assert_array_equal(call.args[0], x)
            self.assertEqual(call.args[1], labels)
            np.testing.assert_array_equal(call.args[2], z)
            self.assertEqual(call.args[3], balanced)
        self.assertEqual(set(actual), {'M0', 'M1', 'M1_balanced', 'M2', 'M2_balanced'})
        for name in expected:
            np.testing.assert_allclose(actual[name], expected[name])
            self.assertEqual(len(actual[name]), len(self.query))
            self.assertTrue(all(0 <= score <= 1 for score in actual[name]))

    def test_query_batch_does_not_change_existing_scores(self):
        first = pilot_baselines.predict(self.fit, self.query, SyntheticEncoder())
        extended = pilot_baselines.predict(
            self.fit, self.query + ['query-only vocabulary'], SyntheticEncoder())
        for name in first:
            np.testing.assert_allclose(first[name], extended[name][:len(self.query)])

    def test_empty_query(self):
        result = pilot_baselines.predict(self.fit, [], SyntheticEncoder())
        self.assertTrue(all(scores == [] for scores in result.values()))

    def test_single_class_fit_rejected_before_encoding(self):
        encoder = SyntheticEncoder()
        with self.assertRaises(ValueError):
            pilot_baselines.predict([('xin chào', 0)], self.query, encoder)
        self.assertEqual(encoder.calls, [])


if __name__ == '__main__':
    unittest.main()
