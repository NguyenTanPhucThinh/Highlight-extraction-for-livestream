#!/usr/bin/env python3
"""Export a trained 5-branch causal CTX=12 Model2 PyTorch checkpoint to ONNX."""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np

BRANCHES: tuple[str, ...] = ("vision", "speech", "audio", "comment", "events")
BRANCH_DIMS: tuple[int, ...] = (768, 768, 8, 768, 8)
CTX_FRAMES = 12
HIDDEN_DIM = 256


def _build_net(torch: Any) -> Any:
    nn = torch.nn

    def lin(in_dim: int) -> Any:
        return nn.Sequential(nn.Linear(in_dim, HIDDEN_DIM), nn.LayerNorm(HIDDEN_DIM))

    def mlp(in_dim: int) -> Any:
        return nn.Sequential(
            nn.Linear(in_dim, 64),
            nn.ReLU(),
            nn.Linear(64, HIDDEN_DIM),
            nn.LayerNorm(HIDDEN_DIM),
        )

    class Net(nn.Module):
        def __init__(self) -> None:
            super().__init__()
            self.enc = nn.ModuleList([lin(768), lin(768), mlp(8), lin(768), mlp(8)])
            self.fuse = nn.Linear(5 * HIDDEN_DIM + 5, HIDDEN_DIM)
            self.pos = nn.Parameter(torch.zeros(CTX_FRAMES, HIDDEN_DIM))
            encoder_layer = nn.TransformerEncoderLayer(
                HIDDEN_DIM, 4, 512, 0.1, batch_first=True, norm_first=True,
            )
            encoder_kwargs: dict[str, Any] = {}
            if "enable_nested_tensor" in inspect.signature(nn.TransformerEncoder).parameters:
                encoder_kwargs["enable_nested_tensor"] = False
            self.tr = nn.TransformerEncoder(encoder_layer, 2, **encoder_kwargs)
            self.head = nn.Linear(HIDDEN_DIM, 1)
            causal_mask = torch.triu(torch.ones(CTX_FRAMES, CTX_FRAMES, dtype=torch.bool), 1)
            if hasattr(self, "register_buffer"):
                self.register_buffer("_causal_mask", causal_mask, persistent=False)
            else:
                self._causal_mask = causal_mask

        def forward(self, xs: list[Any], flags: Any) -> Any:
            encoded = [encoder(tensor) for encoder, tensor in zip(self.enc, xs, strict=True)]
            flags_f = flags.float()
            fused = self.fuse(torch.cat(encoded + [flags_f], -1)) + self.pos[: flags_f.shape[1]]
            seq_len = fused.shape[1]
            mask = self._causal_mask[:seq_len, :seq_len]
            return self.head(self.tr(fused, mask=mask)).squeeze(-1)

    class ExportNet(nn.Module):
        def __init__(self, core: Net) -> None:
            super().__init__()
            self.core = core

        def forward(
            self,
            vision: Any,
            speech: Any,
            audio: Any,
            comment: Any,
            events: Any,
            missing_flags: Any,
        ) -> Any:
            xs = [vision, speech, audio, comment, events]
            if not hasattr(self.core.tr, "layers"):
                return torch.sigmoid(self.core(xs, missing_flags))

            import torch.nn.functional as f_nn
            encoded = [encoder(tensor) for encoder, tensor in zip(self.core.enc, xs, strict=True)]
            flags_f = missing_flags.float()
            h = self.core.fuse(torch.cat(encoded + [flags_f], -1)) + self.core.pos[: flags_f.shape[1]]
            batch_size, seq_len = h.shape[0], h.shape[1]
            n_heads = 4
            head_dim = HIDDEN_DIM // n_heads
            scale = 1.0 / math.sqrt(head_dim)
            mask = self.core._causal_mask[:seq_len, :seq_len].unsqueeze(0).unsqueeze(0)

            for layer in self.core.tr.layers:
                x_norm = layer.norm1(h)
                mha = layer.self_attn
                qkv = f_nn.linear(x_norm, mha.in_proj_weight, mha.in_proj_bias)
                q, k, v = qkv.chunk(3, dim=-1)
                q = q.reshape(batch_size, seq_len, n_heads, head_dim).transpose(1, 2)
                k = k.reshape(batch_size, seq_len, n_heads, head_dim).transpose(1, 2)
                v = v.reshape(batch_size, seq_len, n_heads, head_dim).transpose(1, 2)
                attn_scores = torch.matmul(q, k.transpose(-2, -1)) * scale
                attn_scores = attn_scores.masked_fill(mask, float("-inf"))
                attn_probs = f_nn.softmax(attn_scores, dim=-1)
                attn_out = torch.matmul(attn_probs, v).transpose(1, 2).reshape(batch_size, seq_len, HIDDEN_DIM)
                h = h + mha.out_proj(attn_out)
                h = h + layer.linear2(f_nn.relu(layer.linear1(layer.norm2(h))))

            if getattr(self.core.tr, "norm", None) is not None:
                h = self.core.tr.norm(h)
            return torch.sigmoid(self.core.head(h).squeeze(-1))

    return Net, ExportNet


def _sample_inputs(batch: int, seq_len: int, seed: int) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(seed)
    arrays: dict[str, np.ndarray] = {}
    for name, dim in zip(BRANCHES, BRANCH_DIMS, strict=True):
        arr = rng.standard_normal((batch, seq_len, dim)).astype(np.float32)
        if arr.size > 1:
            arr = arr - float(arr.mean())
        arrays[name] = arr
    flags = (np.arange(batch * seq_len * len(BRANCHES)).reshape(batch, seq_len, len(BRANCHES)) % 2).astype(
        np.float32
    )
    arrays["missing_flags"] = flags
    return arrays


def _verify_parity(
    torch: Any,
    net: Any,
    onnx_path: Path,
    *,
    atol: float = 1e-4,
) -> float:
    import onnxruntime

    session = onnxruntime.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    max_diff = 0.0
    for idx, seq_len in enumerate((CTX_FRAMES, 4)):
        feed = _sample_inputs(batch=2, seq_len=seq_len, seed=100 + idx)
        xs = [torch.from_numpy(feed[name]) for name in BRANCHES]
        flags = torch.from_numpy(feed["missing_flags"])
        with torch.no_grad():
            pt_out = torch.sigmoid(net(xs, flags)).detach().cpu().numpy()
        ort_out = np.asarray(session.run(None, feed)[0], dtype=np.float32)
        if pt_out.shape != ort_out.shape:
            raise RuntimeError(f"ONNX output shape {ort_out.shape} != PyTorch shape {pt_out.shape} for T={seq_len}")
        diff = float(np.max(np.abs(pt_out - ort_out)))
        max_diff = max(max_diff, diff)
        if diff >= atol:
            raise RuntimeError(f"ONNX parity check failed for T={seq_len}: max_abs_diff={diff:.6g} >= {atol}")
    return max_diff


def export_checkpoint(
    checkpoint: Path,
    out_dir: Path,
    *,
    model_version: str = "model2-v1-proto",
    threshold: float = 0.5,
    opset: int = 17,
    skip_verify: bool = False,
) -> tuple[Path, Path]:
    """Load a CPU PyTorch 5-branch checkpoint, export dynamic ONNX, verify parity, and write config.json."""
    if not checkpoint.is_file():
        raise FileNotFoundError(f"Checkpoint not found: {checkpoint}")
    if not 0.0 <= threshold <= 1.0:
        raise ValueError("threshold must be between 0.0 and 1.0")

    import torch

    net_cls, export_cls = _build_net(torch)
    net = net_cls().to("cpu").eval()
    state_dict = torch.load(str(checkpoint), map_location="cpu", weights_only=True)
    if isinstance(state_dict, dict) and isinstance(state_dict.get("state_dict"), dict):
        state_dict = state_dict["state_dict"]
    net.load_state_dict(state_dict, strict=True)
    export_net = export_cls(net).eval()

    out_dir.mkdir(parents=True, exist_ok=True)
    onnx_path = out_dir / "model2.onnx"
    dummy_np = _sample_inputs(batch=2, seq_len=CTX_FRAMES, seed=0)
    dummy_args = tuple(torch.from_numpy(dummy_np[name]) for name in (*BRANCHES, "missing_flags"))
    input_names = [*BRANCHES, "missing_flags"]
    output_names = ["scores"]
    dynamic_axes = {name: {0: "batch", 1: "seq_len"} for name in [*input_names, *output_names]}

    export_kwargs: dict[str, Any] = {
        "input_names": input_names,
        "output_names": output_names,
        "dynamic_axes": dynamic_axes,
        "opset_version": opset,
        "do_constant_folding": True,
    }
    if "dynamo" in inspect.signature(torch.onnx.export).parameters:
        export_kwargs["dynamo"] = False

    with torch.no_grad():
        torch.onnx.export(export_net, dummy_args, str(onnx_path), **export_kwargs)

    if not skip_verify:
        _verify_parity(torch, net, onnx_path)

    artifact_sha256 = hashlib.sha256(onnx_path.read_bytes()).hexdigest()
    config = {
        "model_version": model_version,
        "model_format": "onnx",
        "artifact_filename": "model2.onnx",
        "window_segments": CTX_FRAMES,
        "window_stride": 1,
        "tokenizer_or_encoder": "external_feature_store",
        "requires_word_segmentation": True,
        "ctx_frames": CTX_FRAMES,
        "branches": list(BRANCHES),
        "threshold": float(threshold),
        "artifact_sha256": artifact_sha256,
    }
    config_path = out_dir / "config.json"
    config_path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    return onnx_path, config_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export 5-branch causal CTX=12 Model2 PyTorch checkpoint to ONNX.")
    parser.add_argument("--checkpoint", type=Path, required=True, help="Path to PyTorch state_dict .pt checkpoint")
    parser.add_argument("--out-dir", type=Path, required=True, help="Directory to write model2.onnx and config.json")
    parser.add_argument("--model-version", default="model2-v1-proto", help="Model version recorded in config.json")
    parser.add_argument("--threshold", type=float, default=0.5, help="Default positive seed threshold in [0.0, 1.0]")
    parser.add_argument("--opset", type=int, default=17, help="ONNX opset version (default: 17)")
    parser.add_argument("--skip-verify", action="store_true", help="Skip ONNX Runtime parity verification")
    args = parser.parse_args(argv)

    export_checkpoint(
        args.checkpoint,
        args.out_dir,
        model_version=args.model_version,
        threshold=args.threshold,
        opset=args.opset,
        skip_verify=args.skip_verify,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
