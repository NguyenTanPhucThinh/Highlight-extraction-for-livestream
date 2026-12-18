"""Local-only frozen multilingual E5 small/base sentence encoder."""
from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Sequence

from training.src.data.m7_artifacts import verify, verify_base

if TYPE_CHECKING:
    import numpy as np


class E5Encoder:
    """Encode symmetric inputs as normalized 384-D (small) or 768-D (base) rows."""

    def __init__(self, folder: Path, device: str = 'cpu', *, base: bool = False):
        folder = Path(folder)
        (verify_base if base else verify)(folder)
        self._dimension = 768 if base else 384

        import numpy as np
        import torch
        from transformers import AutoModel, AutoTokenizer

        self._np = np
        self._torch = torch
        self._device = torch.device(device)
        self._tokenizer = AutoTokenizer.from_pretrained(
            str(folder), local_files_only=True, use_fast=True,
            trust_remote_code=False)
        if not self._tokenizer.is_fast:
            raise ValueError('E5 requires a fast tokenizer')
        self._model = AutoModel.from_pretrained(
            str(folder), local_files_only=True, use_safetensors=True,
            trust_remote_code=False, torch_dtype=torch.float32)
        self._model.to(device=self._device, dtype=torch.float32)
        self._model.eval()

    def encode(self, texts: Sequence[str]) -> np.ndarray:
        """Prefix every input with query, masked-mean pool, and L2-normalize."""
        if isinstance(texts, (str, bytes)):
            raise TypeError('texts must be a sequence of strings, not a string')
        texts = list(texts)
        if any(not isinstance(text, str) for text in texts):
            raise TypeError('each text must be a string')
        np, torch = self._np, self._torch
        if not texts:
            return np.empty((0, self._dimension), dtype=np.float64)
        inputs = self._tokenizer(
            ['query: ' + text for text in texts], padding=True,
            truncation=True, max_length=128, return_tensors='pt')
        inputs = {name: value.to(self._device) for name, value in inputs.items()}
        with torch.inference_mode():
            hidden = self._model(**inputs).last_hidden_state.float()
            mask = inputs['attention_mask'].bool()
            if hidden.shape != (*mask.shape, self._dimension):
                raise ValueError(f'Unexpected last_hidden_state shape: {hidden.shape}')
            counts = mask.sum(dim=1, keepdim=True)
            if (counts == 0).any():
                raise ValueError('Encoder received an empty attention mask')
            pooled = hidden.masked_fill(~mask.unsqueeze(-1), 0).sum(dim=1) / counts
            norms = torch.linalg.vector_norm(pooled, dim=1, keepdim=True)
            if not torch.isfinite(pooled).all() or not torch.isfinite(norms).all() or (norms <= 0).any():
                raise ValueError('Encoder produced a non-finite or zero embedding')
            return (pooled / norms).cpu().numpy().astype(np.float64)
