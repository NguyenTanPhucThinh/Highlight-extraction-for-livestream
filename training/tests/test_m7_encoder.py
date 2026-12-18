"""Synthetic E5 encoder tests: no datasets, network, or model weights."""
import importlib
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import Mock, patch

import numpy as np
import torch


class E5EncoderTests(unittest.TestCase):
    def setUp(self):
        # The artifact verifier has its own tests; keep this suite independent.
        with patch.dict(sys.modules, {
            'training.src.data.m7_artifacts': types.SimpleNamespace(
                verify=Mock(), verify_base=Mock()),
        }):
            self.module = importlib.import_module('training.src.data.m7_encoder')
        self.verify = Mock()
        self.addCleanup(patch.stopall)
        patch.object(self.module, 'verify', self.verify).start()
        self.verify_base = Mock()
        patch.object(self.module, 'verify_base', self.verify_base).start()
        self.folder = Path('synthetic-local-e5')
        self.hidden = torch.zeros((2, 3, 384), dtype=torch.float32)
        self.hidden[0, 0, :2] = torch.tensor([2., 0.])
        self.hidden[0, 1, :2] = torch.tensor([0., 4.])
        self.hidden[0, 2, :] = float('nan')  # Padding must not contaminate pooling.
        self.hidden[1, :, :2] = torch.tensor([3., 4.])
        self.inputs = {
            'input_ids': torch.tensor([[1, 2, 0], [1, 3, 2]]),
            'attention_mask': torch.tensor([[1, 1, 0], [1, 1, 1]]),
        }
        self.tokenizer = Mock(is_fast=True, return_value=self.inputs)
        self.model = Mock()
        self.inference_states = []

        def forward(**kwargs):
            self.inference_states.append(torch.is_inference_mode_enabled())
            self.assertFalse(torch.is_grad_enabled())
            return types.SimpleNamespace(last_hidden_state=self.hidden)

        self.model.side_effect = forward
        self.auto_tokenizer = Mock()
        self.auto_model = Mock()
        self.auto_tokenizer.from_pretrained.return_value = self.tokenizer
        self.auto_model.from_pretrained.return_value = self.model
        patch.dict(sys.modules, {'transformers': types.SimpleNamespace(
            AutoTokenizer=self.auto_tokenizer, AutoModel=self.auto_model,
        )}).start()

    def encoder(self):
        return self.module.E5Encoder(self.folder)

    def test_verify_precedes_local_safe_loading_and_fp32_eval(self):
        events = []
        self.verify.side_effect = lambda folder: events.append('verify')
        self.auto_tokenizer.from_pretrained.side_effect = lambda *a, **k: (
            events.append('tokenizer') or self.tokenizer)
        self.auto_model.from_pretrained.side_effect = lambda *a, **k: (
            events.append('model') or self.model)
        self.encoder()
        self.assertEqual(events, ['verify', 'tokenizer', 'model'])
        self.verify.assert_called_once_with(self.folder)
        self.auto_tokenizer.from_pretrained.assert_called_once_with(
            str(self.folder), local_files_only=True, use_fast=True,
            trust_remote_code=False)
        self.auto_model.from_pretrained.assert_called_once_with(
            str(self.folder), local_files_only=True, use_safetensors=True,
            trust_remote_code=False, torch_dtype=torch.float32)
        self.model.to.assert_called_once_with(device=torch.device('cpu'), dtype=torch.float32)
        self.model.eval.assert_called_once_with()

    def test_verification_failure_never_loads(self):
        self.verify.side_effect = ValueError('invalid artifacts')
        with self.assertRaisesRegex(ValueError, 'invalid artifacts'):
            self.encoder()
        self.auto_tokenizer.from_pretrained.assert_not_called()
        self.auto_model.from_pretrained.assert_not_called()

    def test_base_verification_precedes_loading_and_failure_never_loads(self):
        events = []
        self.verify_base.side_effect = lambda folder: events.append('verify_base')
        self.auto_tokenizer.from_pretrained.side_effect = lambda *a, **k: (
            events.append('tokenizer') or self.tokenizer)
        self.auto_model.from_pretrained.side_effect = lambda *a, **k: (
            events.append('model') or self.model)
        self.module.E5Encoder(self.folder, base=True)
        self.assertEqual(events, ['verify_base', 'tokenizer', 'model'])
        self.verify_base.assert_called_once_with(self.folder)
        self.verify.assert_not_called()
        self.auto_tokenizer.from_pretrained.reset_mock()
        self.auto_model.from_pretrained.reset_mock()
        self.verify_base.side_effect = ValueError('invalid base artifacts')
        with self.assertRaisesRegex(ValueError, 'invalid base artifacts'):
            self.module.E5Encoder(self.folder, base=True)
        self.auto_tokenizer.from_pretrained.assert_not_called()
        self.auto_model.from_pretrained.assert_not_called()

    def test_base_dimensions_pooling_and_empty_batch(self):
        self.hidden = torch.cat([self.hidden, torch.zeros_like(self.hidden)], dim=-1)
        encoder = self.module.E5Encoder(self.folder, base=True)
        result = encoder.encode(['a', 'b'])
        self.assertEqual(result.shape, (2, 768))
        self.assertEqual(result.dtype, np.float64)
        expected = np.zeros((2, 768))
        expected[0, :2] = [1 / np.sqrt(5), 2 / np.sqrt(5)]
        expected[1, :2] = [.6, .8]
        np.testing.assert_allclose(result, expected, atol=1e-7)
        empty = encoder.encode([])
        self.assertEqual(empty.shape, (0, 768))
        self.assertEqual(empty.dtype, np.float64)
        self.hidden = torch.ones((2, 3, 384))
        with self.assertRaisesRegex(ValueError, 'Unexpected last_hidden_state shape'):
            encoder.encode(['a', 'b'])

    def test_small_rejects_base_dimension(self):
        self.hidden = torch.ones((2, 3, 768))
        with self.assertRaisesRegex(ValueError, 'Unexpected last_hidden_state shape'):
            self.encoder().encode(['a', 'b'])
        self.verify_base.assert_not_called()

    def test_slow_tokenizer_rejected(self):
        self.tokenizer.is_fast = False
        with self.assertRaisesRegex(ValueError, 'fast tokenizer'):
            self.encoder()
        self.auto_model.from_pretrained.assert_not_called()

    def test_prefix_truncation_mask_pooling_normalization_and_inference(self):
        result = self.encoder().encode(['Xin CHÀO', 'passage: synthetic'])
        self.tokenizer.assert_called_once_with(
            ['query: Xin CHÀO', 'query: passage: synthetic'], padding=True,
            truncation=True, max_length=128, return_tensors='pt')
        self.assertEqual(result.shape, (2, 384))
        self.assertEqual(result.dtype, np.float64)
        expected = np.zeros((2, 384))
        expected[0, :2] = [1 / np.sqrt(5), 2 / np.sqrt(5)]
        expected[1, :2] = [.6, .8]
        np.testing.assert_allclose(result, expected, atol=1e-7)
        np.testing.assert_allclose(np.linalg.norm(result, axis=1), 1, atol=1e-7)
        self.assertEqual(self.inference_states, [True])

    def test_empty_batch_and_invalid_inputs(self):
        encoder = self.encoder()
        result = encoder.encode([])
        self.assertEqual(result.shape, (0, 384))
        self.assertEqual(result.dtype, np.float64)
        for value in ['text', b'text', [None], [1]]:
            with self.subTest(value=value), self.assertRaises(TypeError):
                encoder.encode(value)
        self.tokenizer.assert_not_called()
        self.model.assert_not_called()

    def test_empty_text_still_gets_query_prefix(self):
        self.encoder().encode(['', 'x' * 1000])
        self.assertEqual(self.tokenizer.call_args.args[0], ['query: ', 'query: ' + 'x' * 1000])
        self.assertEqual(self.tokenizer.call_args.kwargs['max_length'], 128)

    def test_invalid_outputs_and_empty_masks_fail_closed(self):
        encoder = self.encoder()
        for hidden in [torch.zeros((2, 3, 384)),
                       torch.full((2, 3, 384), float('nan')),
                       torch.full((2, 3, 384), float('inf')),
                       torch.ones((2, 3, 383))]:
            self.hidden = hidden
            with self.subTest(shape=hidden.shape), self.assertRaises(ValueError):
                encoder.encode(['a', 'b'])
        self.hidden = torch.ones((2, 3, 384))
        self.inputs['attention_mask'][0] = 0
        with self.assertRaisesRegex(ValueError, 'empty attention mask'):
            encoder.encode(['a', 'b'])


if __name__ == '__main__':
    unittest.main()
