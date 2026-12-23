"""CPU-only synthetic coverage of the shared M3 loop; no downloaded artifacts."""
import copy
import math
import unittest
from unittest.mock import patch

import torch
from transformers import RobertaConfig, RobertaModel

from training.src.data import m3_training as training


def encoder():
    torch.manual_seed(19)
    return RobertaModel(RobertaConfig(
        vocab_size=32, hidden_size=12, num_hidden_layers=2,
        num_attention_heads=3, intermediate_size=16,
        max_position_embeddings=32, pad_token_id=1,
        hidden_dropout_prob=0.1, attention_probs_dropout_prob=0.1,
    ), add_pooling_layer=False)


def inputs():
    return {'input_ids': torch.tensor([[0, 4, 2, 1], [0, 5, 6, 2],
                                       [0, 7, 2, 1], [0, 8, 9, 2]]),
            'attention_mask': torch.tensor([[1, 1, 1, 0], [1, 1, 1, 1],
                                            [1, 1, 1, 0], [1, 1, 1, 1]])}


class TrainingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.threads = torch.get_num_threads()
        torch.set_num_threads(1)

    @classmethod
    def tearDownClass(cls):
        torch.set_num_threads(cls.threads)

    def fit(self, backbone=None, **kwargs):
        kwargs.setdefault('batch_size', 2)
        return training.train(backbone if backbone is not None else encoder(),
                              inputs(), [0, 0, 0, 1], inputs(), [0, 1, 0, 1],
                              **kwargs)

    def test_modes_freeze_and_update(self):
        for mode in ('head', 'last', 'full'):
            with self.subTest(mode=mode):
                backbone = encoder()
                before = copy.deepcopy(backbone.state_dict())
                model, scores, history = self.fit(backbone, mode=mode, epochs=1)
                for name, parameter in backbone.named_parameters():
                    expected = mode == 'full' or (mode == 'last' and
                                                 name.startswith('encoder.layer.1.'))
                    self.assertEqual(parameter.requires_grad, expected, name)
                    if not expected:
                        self.assertTrue(torch.equal(before[name], parameter), name)
                if mode != 'head':
                    self.assertTrue(any(not torch.equal(before[n], p)
                                        for n, p in backbone.named_parameters()))
                self.assertEqual(len(scores), 4)
                self.assertTrue(all(isinstance(s, float) and 0 <= s <= 1 for s in scores))
                self.assertEqual(set(history[0]), {'epoch', 'train_loss', 'val_loss'})
                self.assertTrue(all(math.isfinite(history[0][k])
                                    for k in ('train_loss', 'val_loss')))
                self.assertFalse(model.training)
                model.train()
                self.assertEqual(backbone.training, mode == 'full')
                self.assertEqual(backbone.embeddings.training, mode == 'full')
                self.assertEqual(backbone.encoder.layer[0].training, mode == 'full')
                self.assertEqual(backbone.encoder.layer[-1].training, mode != 'head')

    def test_deterministic_shuffle_and_dropout(self):
        first, scores, history = self.fit(epochs=3, mode='last')
        second, scores2, history2 = self.fit(epochs=3, mode='last')
        self.assertEqual(scores, scores2)
        self.assertEqual(history, history2)
        for key, value in first.state_dict().items():
            self.assertTrue(torch.equal(value, second.state_dict()[key]))

    def test_validation_never_updates_model_or_class_weights(self):
        original = training.nn.BCEWithLogitsLoss
        with patch.object(training.nn, 'BCEWithLogitsLoss', wraps=original) as loss:
            model, _, history = self.fit(epochs=1, balanced=True)
            self.assertEqual(loss.call_args.kwargs['pos_weight'].item(), 3.0)
        with patch.object(training.nn, 'BCEWithLogitsLoss', wraps=original) as loss:
            other, _, other_history = training.train(
                encoder(), inputs(), [0, 0, 0, 1], inputs(), [1, 1, 1, 1],
                epochs=1, batch_size=2, balanced=True)
            self.assertEqual(loss.call_args.kwargs['pos_weight'].item(), 3.0)
        self.assertEqual(history[0]['train_loss'], other_history[0]['train_loss'])
        for key, value in model.state_dict().items():
            self.assertTrue(torch.equal(value, other.state_dict()[key]))
        with torch.no_grad():
            logits = model(**inputs())
            expected = torch.nn.functional.binary_cross_entropy_with_logits(
                logits, torch.tensor([0., 1., 0., 1.])).item()
        self.assertAlmostEqual(history[0]['val_loss'], expected, places=6)

    def test_early_stopping_restores_detached_best_state(self):
        evaluate = training._evaluate
        snapshots, score_snapshots = [], []
        losses = [0.8, 0.4, 0.6, 0.7]

        def monitored(model, *args):
            _, scores = evaluate(model, *args)
            if len(snapshots) < len(losses):
                snapshots.append({k: v.detach().cpu().clone()
                                  for k, v in model.state_dict().items()})
                score_snapshots.append(scores)
                return losses[len(snapshots) - 1], scores
            return evaluate(model, *args)

        with patch.object(training, '_evaluate', side_effect=monitored):
            model, scores, history = self.fit(epochs=10, mode='full')
        self.assertEqual(len(history), 4)
        self.assertEqual(scores, score_snapshots[1])
        for key, value in model.state_dict().items():
            self.assertTrue(torch.equal(value, snapshots[1][key]), key)
        self.assertFalse(torch.equal(snapshots[1]['classifier.weight'],
                                     snapshots[3]['classifier.weight']))

    def test_mean_pool_ignores_masked_tokens(self):
        model = training.HighlightClassifier(encoder(), 'head').eval()
        batch = inputs()
        changed = {key: value.clone() for key, value in batch.items()}
        changed['input_ids'][batch['attention_mask'] == 0] = 15
        with torch.no_grad():
            torch.testing.assert_close(model(**batch), model(**changed))

    def test_invalid_inputs(self):
        for kwargs in ({'mode': 'bad'}, {'epochs': 0}, {'batch_size': 0}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.fit(**kwargs)
        with self.assertRaises(ValueError):
            training.train(encoder(), inputs(), [0] * 4, inputs(), [1] * 4,
                           balanced=True)
        bad = inputs()
        bad['attention_mask'][0] = 0
        with self.assertRaises(ValueError):
            training.train(encoder(), bad, [0] * 4, inputs(), [1] * 4)


if __name__ == '__main__':
    unittest.main()
