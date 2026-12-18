"""Synthetic-only tests for the frozen encoder; no dataset or model required."""
import hashlib
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

import numpy as np

from training.src.data.m2_encoder import ARTIFACT_SHA256, FrozenEncoder


class FrozenEncoderTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.hashes = {}
        for name in ARTIFACT_SHA256:
            content = name.encode('ascii')
            (self.folder / name).write_bytes(content)
            self.hashes[name] = hashlib.sha256(content).hexdigest()
        self.calls = []
        self.tokenized = []
        self.options = []
        self.sessions = []
        self.pieces = [5, 0, 9]
        owner = self

        class Tokenizer:
            def __init__(self, **kwargs):
                owner.tokenizer_kwargs = kwargs

            def encode(self, text, out_type):
                owner.tokenized.append((text, out_type))
                return owner.pieces

        class Options:
            def __init__(self):
                owner.options.append(self)

        class Session:
            def __init__(self, *args, **kwargs):
                owner.sessions.append((args, kwargs))

            def run(self, outputs, inputs):
                owner.calls.append((outputs, inputs))
                ids = inputs['input_ids']
                hidden = np.zeros((1, ids.shape[1], 384), dtype=np.float32)
                hidden[0, :, 0] = ids[0]
                hidden[0, :, 1] = 1
                return [hidden]

        self.modules = {
            'sentencepiece': types.SimpleNamespace(SentencePieceProcessor=Tokenizer),
            'onnxruntime': types.SimpleNamespace(SessionOptions=Options,
                                                InferenceSession=Session),
        }

    def encoder(self):
        with patch('training.src.data.m2_encoder.ARTIFACT_SHA256', self.hashes), \
                patch.dict(sys.modules, self.modules):
            return FrozenEncoder(self.folder)

    def test_pinned_artifact_hashes(self):
        self.assertEqual(ARTIFACT_SHA256, {
            'model_quint8_avx2.onnx':
                '98a01d88b7de996cdea58c32ca71208c09968d143798814b2ea09d3439dc334f',
            'sentencepiece.bpe.model':
                'cfc8146abe2a0488e9e2a0c56de7952f7c11ab059eca145a0a727afce0db2865',
        })

    def test_hashes_fail_before_runtime_or_tokenizer_load(self):
        for name in self.hashes:
            with self.subTest(name=name):
                path = self.folder / name
                original = path.read_bytes()
                path.write_bytes(b'tampered')
                with self.assertRaisesRegex(ValueError, 'SHA256 mismatch'):
                    self.encoder()
                self.assertEqual(self.sessions, [])
                self.assertFalse(hasattr(self, 'tokenizer_kwargs'))
                path.write_bytes(original)

    def test_missing_artifact_fails_closed(self):
        (self.folder / 'sentencepiece.bpe.model').unlink()
        with self.assertRaises(FileNotFoundError):
            self.encoder()
        self.assertEqual(self.sessions, [])

    def test_cpu_threads_mapping_case_specials_pool_and_dtype(self):
        encoder = self.encoder()
        result = encoder.encode(['Xin CHÀO Việt Nam'])
        self.assertEqual(self.tokenized, [('Xin CHÀO Việt Nam', int)])
        self.assertEqual(result.shape, (1, 384))
        self.assertEqual(result.dtype, np.float64)
        outputs, inputs = self.calls[0]
        self.assertEqual(outputs, ['last_hidden_state'])
        np.testing.assert_array_equal(inputs['input_ids'], [[0, 6, 3, 10, 2]])
        np.testing.assert_array_equal(inputs['attention_mask'], [[1] * 5])
        np.testing.assert_array_equal(inputs['token_type_ids'], [[0] * 5])
        self.assertTrue(all(value.dtype == np.int64 for value in inputs.values()))
        expected = np.zeros(384)
        expected[:2] = [21 / 5, 1]
        expected /= np.linalg.norm(expected)
        np.testing.assert_allclose(result[0], expected, rtol=0, atol=1e-15)
        self.assertEqual(self.sessions[0][1]['providers'], ['CPUExecutionProvider'])
        self.assertEqual(self.options[0].intra_op_num_threads, 2)
        self.assertEqual(self.options[0].inter_op_num_threads, 2)

    def test_truncate_body_and_infer_one_text_at_a_time(self):
        encoder = self.encoder()
        self.pieces = list(range(200))
        result = encoder.encode(['first', 'second'])
        self.assertEqual(len(self.calls), 2)
        for _, inputs in self.calls:
            ids = inputs['input_ids']
            self.assertEqual(ids.shape, (1, 128))
            self.assertEqual(ids[0, 0], 0)
            self.assertEqual(ids[0, -2], 126)
            self.assertEqual(ids[0, -1], 2)
        np.testing.assert_allclose(np.linalg.norm(result, axis=1), 1)
        np.testing.assert_array_equal(result[0], encoder.encode(['first'])[0])

    def test_empty_collection_and_empty_text(self):
        encoder = self.encoder()
        empty = encoder.encode([])
        self.assertEqual(empty.shape, (0, 384))
        self.assertEqual(empty.dtype, np.float64)
        self.assertEqual(self.calls, [])
        self.pieces = []
        result = encoder.encode([''])
        np.testing.assert_array_equal(self.calls[0][1]['input_ids'], [[0, 2]])
        self.assertAlmostEqual(np.linalg.norm(result[0]), 1)

    def test_invalid_text_arguments(self):
        encoder = self.encoder()
        for value in ['not a batch', b'bytes', [None], [1]]:
            with self.subTest(value=value), self.assertRaises(TypeError):
                encoder.encode(value)
        self.assertEqual(self.calls, [])

    def test_invalid_outputs_fail_instead_of_returning_bad_vectors(self):
        encoder = self.encoder()
        for hidden in [np.zeros((1, 5, 384)),
                       np.full((1, 5, 384), np.nan),
                       np.zeros((1, 5, 383))]:
            with patch.object(encoder._session, 'run', return_value=[hidden]):
                with self.assertRaises(ValueError):
                    encoder.encode(['synthetic'])

    def test_import_does_not_import_optional_dependencies(self):
        module_path = importlib.util.find_spec('training.src.data.m2_encoder').origin
        script = (
            "import runpy, sys\n"
            "sys.modules.update({name: None for name in "
            "['numpy', 'onnxruntime', 'sentencepiece']})\n"
            f"runpy.run_path({module_path!r})\n"
        )
        subprocess.run([sys.executable, '-c', script], check=True)


if __name__ == '__main__':
    unittest.main()
