"""Synthetic checks for run-isolated frozen-embedding M4 training."""
import unittest

import torch
from torch import nn

from training.src.data.m4_training import (
    HighlightBiGRU, _batch, _evaluate, _windows, train,
)


def run(labels, offset=0):
    x = torch.arange(len(labels) * 3, dtype=torch.float32).reshape(-1, 3) / 20
    return x + offset, torch.tensor(labels, dtype=torch.long)


class M4TrainingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.old_threads = torch.get_num_threads()
        torch.set_num_threads(1)

    @classmethod
    def tearDownClass(cls):
        torch.set_num_threads(cls.old_threads)

    def test_overlap_padding_and_ignored_labels(self):
        runs = [run([0, -1, 1, -2, 0, 1]), run([1])]
        windows = _windows(runs, 4, 2, labeled_only=True)
        totals = [torch.zeros(len(y)) for _, y in runs]
        for index, start, end, weights in windows:
            totals[index][start:end] += weights
        for total, (_, labels) in zip(totals, runs):
            torch.testing.assert_close(total, (labels >= 0).float())
        _, lengths, targets, weights = _batch(runs, windows, 'cpu')
        self.assertTrue(torch.all(targets >= 0))
        for row, length in enumerate(lengths):
            self.assertTrue(torch.all(weights[row, length:] == 0))
        self.assertEqual(float(weights.sum()), 5)

    def test_run_boundaries_short_tail_and_unlabeled_windows(self):
        runs = [run([0, 1, 0, 1, 0, 1, 0], 10), run([-1, -2]), run([1], 100)]
        windows = _windows(runs, 4, 3)
        self.assertEqual([(i, s, e) for i, s, e, _ in windows],
                         [(0, 0, 4), (0, 3, 7), (1, 0, 2), (2, 0, 1)])
        tail = _windows([run([0] * 8)], 4, 3)
        self.assertEqual([(s, e) for _, s, e, _ in tail], [(0, 4), (3, 7), (6, 8)])
        selected = _windows(runs, 4, 3, labeled_only=True)
        self.assertNotIn(1, [i for i, _, _, _ in selected])
        x, lengths, _, _ = _batch(runs, windows, 'cpu')
        for row, (index, start, end, _) in enumerate(windows):
            torch.testing.assert_close(x[row, :lengths[row]], runs[index][0][start:end])

    def test_packed_padding_does_not_affect_real_logits_and_inputs_frozen(self):
        torch.manual_seed(363)
        model = HighlightBiGRU(3).eval()
        x = torch.randn(1, 2, 3, requires_grad=True)
        padded = torch.cat([x.detach(), torch.full((1, 5, 3), 100.)], dim=1)
        expected = model(x, torch.tensor([2]))
        actual = model(padded, torch.tensor([2]))[:, :2]
        torch.testing.assert_close(actual, expected)
        expected.sum().backward()
        self.assertIsNone(x.grad)
        self.assertEqual(model.gru.hidden_size, 64)
        self.assertEqual(model.gru.num_layers, 1)
        self.assertEqual(model.dropout.p, 0.2)

    def test_unique_validation_averages_probabilities_and_masks(self):
        class PositionModel(nn.Module):
            def forward(self, x, lengths):
                return torch.arange(x.shape[1]).float().expand(x.shape[0], -1)

        runs = [run([0, -1, 1, -2, 0]), run([1])]
        loss, scores = _evaluate(PositionModel(), runs, _windows(runs, 4, 2), 'cpu')
        p = torch.arange(4).float().sigmoid().double()
        expected = torch.tensor([p[0], p[1], (p[2] + p[0]) / 2,
                                 (p[3] + p[1]) / 2, p[2], p[0]], dtype=torch.float64)
        torch.testing.assert_close(torch.tensor(scores, dtype=torch.float64), expected)
        expected_loss = nn.functional.binary_cross_entropy(
            expected[[0, 2, 4, 5]], torch.tensor([0., 1., 0., 1.]).double())
        self.assertAlmostEqual(loss, expected_loss.item())

    def test_reproducibility_restoration_and_api(self):
        runs = [run([0, 1, -1, 0, 1, -2, 1]), run([1, 0])]
        first = train(runs, runs, window=4, stride=2, epochs=3, balanced=True)
        second = train(runs, runs, window=4, stride=2, epochs=3, balanced=True)
        model, scores, history = first
        self.assertEqual(scores, second[1])
        self.assertEqual(history, second[2])
        self.assertEqual(len(scores), 9)
        self.assertTrue(all(isinstance(score, float) and 0 <= score <= 1 for score in scores))
        self.assertFalse(model.training)
        for key, value in model.state_dict().items():
            torch.testing.assert_close(value, second[0].state_dict()[key], rtol=0, atol=0)
        loss, _ = _evaluate(model, runs, _windows(runs, 4, 2), 'cpu')
        self.assertAlmostEqual(loss, min(row['val_loss'] for row in history))
        self.assertEqual(set(history[0]), {'epoch', 'train_loss', 'val_loss'})

    def test_invalid_inputs(self):
        valid = [run([0, 1])]
        for kwargs in ({'stride': 17}, {'window': 0}, {'epochs': 0}):
            with self.assertRaises(ValueError):
                train(valid, valid, **kwargs)
        with self.assertRaises(ValueError):
            train([run([-1, -2])], valid)
        with self.assertRaises(ValueError):
            train(valid, [run([-1])])
        with self.assertRaises(ValueError):
            train([run([1, 1])], valid, balanced=True)
        with self.assertRaises(ValueError):
            train([run([0, 3])], valid)


if __name__ == '__main__':
    unittest.main()
