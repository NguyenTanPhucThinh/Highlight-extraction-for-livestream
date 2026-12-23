"""Frozen, local-only M2 sentence encoder; no training or dataset access.

Artifacts: sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2,
revision e8f8c211226b894fcb81acc59f3b34ba3efd5f42 (official ONNX export).
Optional numerical/runtime dependencies are imported only on construction.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import TYPE_CHECKING, Sequence

if TYPE_CHECKING:
    import numpy as np


ARTIFACT_SHA256 = {
    'model_quint8_avx2.onnx':
        '98a01d88b7de996cdea58c32ca71208c09968d143798814b2ea09d3439dc334f',
    'sentencepiece.bpe.model':
        'cfc8146abe2a0488e9e2a0c56de7952f7c11ab059eca145a0a727afce0db2865',
}


class FrozenEncoder:
    """Encode case-preserved text as normalized 384-dimensional float64 rows."""

    def __init__(self, folder: Path):
        folder = Path(folder)
        # Verify both artifacts before importing runtimes or loading either file.
        for name, expected in ARTIFACT_SHA256.items():
            path = folder / name
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(block)
            if digest.hexdigest() != expected:
                raise ValueError(f'SHA256 mismatch: {path}')

        import numpy as np
        import onnxruntime as ort
        import sentencepiece as spm

        self._np = np
        self._tokenizer = spm.SentencePieceProcessor(
            model_file=str(folder / 'sentencepiece.bpe.model'))
        options = ort.SessionOptions()
        options.intra_op_num_threads = 2
        options.inter_op_num_threads = 2
        self._session = ort.InferenceSession(
            str(folder / 'model_quint8_avx2.onnx'),
            sess_options=options, providers=['CPUExecutionProvider'])

    def encode(self, texts: Sequence[str]) -> np.ndarray:
        """Mean-pool all tokens, including BOS/EOS, then L2-normalize.

        Each text is inferred separately so dynamic quantization cannot couple
        its embedding to other texts in the caller's batch.
        """
        if isinstance(texts, (str, bytes)):
            raise TypeError('texts must be a sequence of strings, not a string')
        texts = list(texts)
        if any(not isinstance(text, str) for text in texts):
            raise TypeError('each text must be a string')
        np = self._np
        result = np.empty((len(texts), 384), dtype=np.float64)
        for index, text in enumerate(texts):
            pieces = self._tokenizer.encode(text, out_type=int)[:126]
            # XLM-R reserves id 3 for UNK; other SentencePiece ids shift by one.
            ids = [0] + [3 if piece == 0 else piece + 1 for piece in pieces] + [2]
            input_ids = np.asarray([ids], dtype=np.int64)
            hidden = self._session.run(['last_hidden_state'], {
                'input_ids': input_ids,
                'attention_mask': np.ones_like(input_ids),
                'token_type_ids': np.zeros_like(input_ids),
            })[0]
            hidden = np.asarray(hidden, dtype=np.float64)
            if hidden.shape != (1, len(ids), 384):
                raise ValueError(f'Unexpected last_hidden_state shape: {hidden.shape}')
            pooled = hidden[0].mean(axis=0)
            norm = np.linalg.norm(pooled)
            if not np.isfinite(pooled).all() or not np.isfinite(norm) or norm <= 0:
                raise ValueError('Encoder produced a non-finite or zero embedding')
            result[index] = pooled / norm
        return result
