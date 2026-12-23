"""Synthetic-only checks for the source-aware M9 baselines."""
import unittest
from unittest.mock import patch

import numpy as np

from training.src.data.m2_diagnostic import logistic
from training.src.data.m6_models import predict as m6_predict
from training.src.data.m9_models import NAMES, _logistic, _weights, predict


class M9ModelsTests(unittest.TestCase):
    def setUp(self):
        self.x = np.zeros((8, 3, 3))
        self.x[:, 1, :2] = [[1, 0], [0, 1], [-1, 0], [0, -1]] * 2
        self.x[:, 0, -1] = [0, 0, 1, 1, 3, 4, 4, 4]
        self.x[:, 1, -1] = [0, 1, 1, 1, 0, 0, 1, 1]
        self.y = np.array([0, 0, 0, 0, 1, 1, 1, 1])
        self.z = self.x[:3].copy()
        self.p = np.array([[[-1., 0]], [[1., 0]]])

    def test_probability_contract_and_blind_matches_m6(self):
        result = predict(self.x, self.y, self.z, self.p)
        self.assertEqual(tuple(result), NAMES)
        blind = self.x[:, 1, -1] == 1
        expected = m6_predict(self.x[blind, :, :-1], self.y[blind],
                              self.z[:, :, :-1], self.p)['M6.4']
        np.testing.assert_allclose(result['M9.2'], expected)
        for values in result.values():
            self.assertIsInstance(values, list)
            self.assertEqual(len(values), len(self.z))
            self.assertTrue(all(type(v) is float and 0 <= v <= 1 for v in values))

    def test_weight_formulas(self):
        source, live = self.x[:, 1, -1], self.x[:, 0, -1]
        weighted = _weights(self.y, source, live)
        np.testing.assert_allclose(weighted[:4], np.array([.25, 1, 1, 1]) * .5 / 3.25)
        np.testing.assert_allclose(weighted[4:], np.array([.25, .25, 1, 1]) * .5 / 2.5)
        hierarchy = _weights(self.y, source, live, hierarchical=True)
        np.testing.assert_allclose(hierarchy, [.25, .125, .0625, .0625,
                                              .125, .125, .125, .125])
        for weights in (weighted, hierarchy):
            for label in (0, 1):
                self.assertAlmostEqual(weights[self.y == label].sum(), .5)
        np.testing.assert_allclose(_weights(np.array([0, 1]), np.array([1, 1]),
                                           np.array([0, 0]), True), [.5, .5])

    def test_optimizer_exactly_matches_m2(self):
        train = np.array([[1., 2], [0, 1], [-1, 0]])
        labels = np.array([0, 1, 1])
        scale = .5 / np.where(labels == 1, 2, 1)
        np.testing.assert_array_equal(_logistic(train, labels, train, scale),
                                      logistic(train, labels, train, balanced=True))

    def test_context_and_subset_scaling(self):
        self.x[0, 0, :2] = [1, 0]
        self.x[1, 0, :2] = [0, 1]
        self.x[1, 2, :2] = [1, 0]
        with patch('training.src.data.m9_models._logistic', return_value=[.5] * 3) as fit:
            predict(self.x, self.y, self.z, self.p)
        train, labels, _, scale = fit.call_args_list[0].args
        np.testing.assert_array_equal(labels, self.y[[1, 2, 3, 6, 7]])
        np.testing.assert_array_equal(train[0, 4:6], [.5, .5])
        np.testing.assert_allclose(train[:, [2, 3, 6, 7]].mean(axis=0), 0, atol=1e-15)
        self.assertAlmostEqual(scale[labels == 0].sum(), .5)
        self.assertEqual(train.shape[1], 8)
        self.assertEqual(fit.call_count, 3)

    def test_tags_query_batch_and_inputs_are_not_features(self):
        original = self.x.copy()
        baseline = predict(self.x, self.y, self.z, self.p)
        changed = self.x.copy()
        changed[:, 0, -1] += 100
        changed[:, 2, -1] = np.arange(len(changed)) + 99
        query = self.z.copy()
        query[:, :, -1] = 999
        self.assertEqual(baseline, predict(changed, self.y, query, self.p))
        np.testing.assert_array_equal(self.x, original)
        alone = predict(self.x, self.y, self.z[:1], self.p)
        for name in NAMES:
            self.assertAlmostEqual(alone[name][0], baseline[name][0])
        self.assertEqual(predict(self.x, self.y, np.empty((0, 3, 3)), self.p),
                         {name: [] for name in NAMES})

    def test_validation(self):
        cases = [
            (self.x[:, 1], self.y, self.z, self.p),
            (self.x, [0] * 8, self.z, self.p),
            (self.x, self.y[:-1], self.z, self.p),
            (self.x, self.y, self.z[:, :, :2], self.p),
            (self.x, self.y, self.z, np.zeros_like(self.p)),
        ]
        for coordinate, value in [((0, 0, -1), -1), ((0, 0, -1), .5),
                                  ((0, 1, -1), 2), ((0, 2, -1), np.nan),
                                  ((0, 1, 0), 2)]:
            invalid = self.x.copy()
            invalid[coordinate] = value
            cases.append((invalid, self.y, self.z, self.p))
        no_blind_positive = self.x.copy()
        no_blind_positive[4:, 1, -1] = 0
        cases.append((no_blind_positive, self.y, self.z, self.p))
        for args in cases:
            with self.subTest(shapes=[np.shape(a) for a in args]):
                with self.assertRaises(ValueError):
                    predict(*args)


if __name__ == '__main__':
    unittest.main()
