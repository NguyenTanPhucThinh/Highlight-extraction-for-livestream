"""Synthetic-only checks for frozen M6 predictors."""
import unittest
from unittest.mock import patch

import numpy as np

from training.src.data.m6_models import NAMES, predict


class M6ModelsTests(unittest.TestCase):
    def setUp(self):
        self.x = np.zeros((6, 3, 2))
        self.x[:, 1] = [[1, 0], [0, 1], [-1, 0], [0, -1], [1, 0], [-1, 0]]
        self.y = np.array([1, 1, 0, 0, 1, 0])
        self.p = np.array([[[-1., 0]], [[1., 0]]])
        self.z = self.x[:2].copy()

    def test_formula_and_probability_contract(self):
        result = predict(self.x, self.y, self.z, self.p)
        self.assertEqual(tuple(result), NAMES)
        np.testing.assert_allclose(result['M6.1'], [1 / (1 + np.exp(-20)), .5])
        for values in result.values():
            self.assertIsInstance(values, list)
            self.assertEqual(len(values), 2)
            self.assertTrue(all(type(v) is float and 0 <= v <= 1 for v in values))

    def test_knn_top_five_temperature_and_small_training_set(self):
        result = predict(self.x, self.y, self.z[:1], self.p)
        scores = np.array([1, 1, 0, 0, -1.])
        labels = np.array([1, 1, 1, 0, 0])
        weights = np.exp((scores - scores.max()) / .1)
        self.assertAlmostEqual(result['M6.2'][0], weights @ labels / weights.sum())
        result = predict(self.x[:2], [0, 1], self.z[:1], self.p)
        self.assertAlmostEqual(result['M6.2'][0], 1 / (1 + np.exp(10)))

    def test_query_batch_does_not_change_prediction(self):
        alone = predict(self.x, self.y, self.z[:1], self.p)
        together = predict(self.x, self.y, self.z, self.p)
        for name in NAMES:
            self.assertAlmostEqual(alone[name][0], together[name][0])
        empty = predict(self.x, self.y, np.empty((0, 3, 2)), self.p)
        self.assertEqual(empty, {name: [] for name in NAMES})

    def test_training_local_scaling_balancing_and_context(self):
        self.x[0, 0] = [0, 1]
        self.x[1, 0] = [1, 0]
        self.x[1, 2] = [0, 1]
        self.z[0, 2] = [0, 1]
        with patch('training.src.data.m6_models.logistic', return_value=[.5, .5]) as fit:
            predict(self.x, self.y, self.z, self.p)
        self.assertEqual(fit.call_count, 2)
        train, labels, query = fit.call_args_list[0].args
        self.assertTrue(fit.call_args_list[0].kwargs['balanced'])
        np.testing.assert_array_equal(labels, self.y)
        np.testing.assert_array_equal(train[:, :2], self.x[:, 1])
        raw = self.x[:, 1] @ self.p.reshape(2, 2).T
        expected = (self.z[:, 1] @ self.p.reshape(2, 2).T - raw.mean(0)) / raw.std(0)
        np.testing.assert_allclose(query[:, 2:], expected)
        train4, _, query4 = fit.call_args_list[1].args
        np.testing.assert_array_equal(train4[:, :4], train)
        np.testing.assert_array_equal(train4[0, 4:6], [0, 1])
        np.testing.assert_array_equal(train4[1, 4:6], [.5, .5])
        np.testing.assert_array_equal(train4[2:, 4:6], 0)
        np.testing.assert_array_equal(query4[0, 4:6], [0, 1])
        self.assertTrue(np.isfinite(train4).all())

    def test_inputs_unchanged_and_constant_features_finite(self):
        x = np.tile([[[0., 0], [1., 0], [0., 0]]], (2, 1, 1))
        original = x.copy()
        result = predict(x, [0, 1], x, self.p)
        np.testing.assert_array_equal(x, original)
        for values in result.values():
            self.assertTrue(np.isfinite(values).all())

    def test_validation(self):
        cases = [
            (self.x[:, 1], self.y, self.z, self.p),
            (self.x, [0] * 6, self.z, self.p),
            (self.x, self.y[:-1], self.z, self.p),
            (self.x, self.y, self.z[:, :, :1], self.p),
            (self.x, self.y, self.z, np.zeros((2, 1, 2))),
            (self.x, self.y, self.z, np.empty((2, 0, 2))),
            (self.x * 2, self.y, self.z, self.p),
            (np.zeros_like(self.x), self.y, self.z, self.p),
            (self.x, self.y, self.z * np.nan, self.p),
        ]
        for args in cases:
            with self.subTest(shapes=[np.shape(a) for a in args]):
                with self.assertRaises(ValueError):
                    predict(*args)


if __name__ == '__main__':
    unittest.main()
