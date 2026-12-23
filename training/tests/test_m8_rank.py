"""Synthetic checks for group-balanced M8 pairwise predictors."""
import unittest

import numpy as np

from training.src.data.m8_rank import NAMES, predict


def packed(current, lives, runs):
    vectors = np.zeros((len(current), 3, len(current[0]) + 1))
    vectors[:, 1, :-1] = current
    vectors[:, 1, -1] = lives
    vectors[:, 0, -1] = runs
    return vectors


def reference(x, y, z, context=False):
    """Independent explicit-pair implementation of the specified objective."""
    def features(a):
        a = a[:, :, :-1]
        if not context:
            return a[:, 1]
        neighbors = a[:, [0, 2]]
        counts = np.maximum(np.any(neighbors != 0, axis=2).sum(axis=1), 1)
        return np.concatenate((a[:, 1], neighbors.sum(axis=1) / counts[:, None]), axis=1)

    train, query = features(x), features(z)
    eligible = []
    for live in set(x[:, 1, -1]):
        runs = []
        for run in set(x[x[:, 1, -1] == live, 0, -1]):
            indices = np.flatnonzero((x[:, 1, -1] == live) & (x[:, 0, -1] == run))
            pairs = [train[i] - train[j] for i in indices for j in indices
                     if y[i] == 1 and y[j] == 0]
            if pairs:
                runs.append(pairs)
        if runs:
            eligible.append(runs)
    w = np.zeros(train.shape[1])
    for _ in range(150):
        gradient = .01 * w
        for runs in eligible:
            for pairs in runs:
                for delta in pairs:
                    gradient -= delta / (1 + np.exp(delta @ w)) / (len(eligible) * len(runs) * len(pairs))
        w -= gradient
    origin = (train[y == 0].mean(0) + train[y == 1].mean(0)) / 2
    return 1 / (1 + np.exp(-((query - origin) @ w)))


class M8RankTests(unittest.TestCase):
    def setUp(self):
        self.x = packed([[1, 0], [-1, 0], [0, 1], [0, -1],
                         [1, 0], [0, 1], [-1, 0], [0, -1], [1, 0]],
                        [10, 10, 10, 10, 20, 20, 20, 20, 30],
                        [0, 0, 1, 1, 0, 0, 0, 0, 0])
        self.y = np.array([1, 0, 0, 1, 1, 1, 0, 0, 1])
        self.x[0, 0, :-1] = [0, 1]
        self.x[1, 0, :-1] = [1, 0]
        self.x[1, 2, :-1] = [0, 1]
        self.z = self.x[:4].copy()

    def test_explicit_weighted_objective_context_and_origin(self):
        result = predict(self.x, self.y, self.z)
        self.assertEqual(tuple(result), NAMES)
        for name, context in zip(NAMES, (False, True)):
            np.testing.assert_allclose(result[name], reference(self.x, self.y, self.z, context), atol=1e-12)
            self.assertIsInstance(result[name], list)
            self.assertTrue(all(type(v) is float and 0 <= v <= 1 for v in result[name]))
        self.assertFalse(np.allclose(result['M8.1'], result['M8.2']))

    def test_no_cross_run_or_cross_live_pairs(self):
        x = packed([[1, 0], [-1, 0]], [1, 2], [0, 0])
        with self.assertRaises(ValueError):
            predict(x, [1, 0], x)
        x[:, 1, -1] = 1
        x[:, 0, -1] = [0, 1]
        with self.assertRaises(ValueError):
            predict(x, [1, 0], x)

    def test_single_pair_formula_no_bias(self):
        x = packed([[1, 0], [0, 1]], [9, 9], [2, 2])
        result = predict(x, [1, 0], x)
        w = np.zeros(2)
        delta = np.array([1., -1.])
        for _ in range(150):
            w -= .01 * w - delta / (1 + np.exp(delta @ w))
        expected = 1 / (1 + np.exp(-((x[:, 1, :-1] - .5) @ w)))
        for values in result.values():
            np.testing.assert_allclose(values, expected)
            self.assertAlmostEqual(sum(values), 1)

    def test_metadata_ignored_query_independence_and_no_mutation(self):
        original = self.x.copy()
        expected = predict(self.x, self.y, self.z)
        z = self.z.copy()
        z[:, :, -1] = np.nan
        x = self.x.copy()
        x[:, 2, -1] = np.inf
        actual = predict(x, self.y, z)
        self.assertEqual(actual, expected)
        for name in NAMES:
            self.assertAlmostEqual(predict(self.x, self.y, z[:1])[name][0], expected[name][0])
        self.assertEqual(predict(self.x, self.y, z[:0]), {name: [] for name in NAMES})
        np.testing.assert_array_equal(self.x, original)

    def test_constant_embeddings_and_permutation(self):
        result = predict(self.x, self.y, self.z)
        order = np.arange(len(self.x))[::-1]
        permuted = predict(self.x[order], self.y[order], self.z)
        for name in NAMES:
            np.testing.assert_allclose(result[name], permuted[name])
        x = packed([[1, 0], [1, 0]], [0, 0], [0, 0])
        self.assertEqual(predict(x, [0, 1], x), {name: [.5, .5] for name in NAMES})

    def test_validation(self):
        cases = [
            (self.x[:, 1], self.y, self.z),
            (self.x, self.y[:-1], self.z),
            (self.x, np.zeros(len(self.x)), self.z),
            (self.x, self.y + .5, self.z),
            (self.x, self.y, self.z[:, :, :-1]),
            (self.x[:, :, -1:], self.y, self.z[:, :, -1:]),
            ('invalid', self.y, self.z),
        ]
        for coordinate, value in [((0, 0, -1), np.nan), ((0, 1, -1), np.inf),
                                  ((0, 1, 0), 2), ((0, 0, 0), np.nan)]:
            x = self.x.copy()
            x[coordinate] = value
            cases.append((x, self.y, self.z))
        z = self.z.copy()
        z[:, 1, :-1] = 0
        cases.append((self.x, self.y, z))
        for args in cases:
            with self.subTest(shapes=[np.shape(a) for a in args]):
                with self.assertRaises(ValueError):
                    predict(*args)


if __name__ == '__main__':
    unittest.main()
