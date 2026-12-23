import importlib.util
import unittest
from training.src.data.m2_diagnostic import logistic


@unittest.skipUnless(importlib.util.find_spec('numpy'), 'M2 requires numpy')
class FrozenHeadTests(unittest.TestCase):
    def test_symmetry_and_fold_class_weights(self):
        x = [[1., 0.]] * 4
        y = [0, 0, 0, 1]
        self.assertAlmostEqual(logistic(x, y, x[:1], True)[0], .5)
        # Zero features isolate the unpenalized intercept from L2 shrinkage.
        zeros = [[0., 0.]] * 4
        self.assertAlmostEqual(logistic(zeros, y, zeros[:1], False)[0], .25, places=4)
        scores = logistic([[1., 0.], [0., 1.]], [0, 1], [[0., 1.], [1., 0.]], True)
        self.assertGreater(scores[0], .8)
        self.assertAlmostEqual(sum(scores), 1.)

    def test_reject_invalid_data(self):
        for labels in ([0, 0], [1], [1, 2]):
            with self.assertRaises(ValueError):
                logistic([[0.], [1.]], labels, [[1.]], False)
        with self.assertRaises(ValueError):
            logistic([[0.], [1.]], [0, 1], [[float('inf')]], True)
