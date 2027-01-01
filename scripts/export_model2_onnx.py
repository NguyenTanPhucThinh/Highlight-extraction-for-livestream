#!/usr/bin/env python3
"""Export a trained 5-branch causal CTX=12 Model2 PyTorch checkpoint to ONNX."""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import math
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

BRANCHES: tuple[str, ...] = ("vision", "speech", "audio", "comment", "events")
BRANCH_DIMS: tuple[int, ...] = (768, 768, 8, 768, 8)
CTX_FRAMES = 12
HIDDEN_DIM = 256


def _parse_drop_branches(raw: str | Sequence[str]) -> tuple[str, ...]:
    """Parse and validate branch names to zero out and flag missing at inference time."""
    if isinstance(raw, str):
        items = [part.strip() for part in raw.split(",") if part.strip()]
    else:
        items = [str(part).strip() for part in raw if str(part).strip()]
    unknown = [name for name in items if name not in BRANCHES]
    if unknown:
        raise ValueError(f"Unknown branch name(s) in drop_branches: {unknown}; allowed={BRANCHES}")
    return tuple(name for name in BRANCHES if name in items)


def _infer_arch_from_state_dict(state_dict: Any) -> tuple[int, int, int]:
    """Infer (hidden_dim, ffn_dim, ctx_frames) from checkpoint tensor shapes with canonical fallback."""
    ctx_frames = CTX_FRAMES
    hidden_dim = HIDDEN_DIM
    ffn_dim: int | None = None
    if isinstance(state_dict, dict):
        pos = state_dict.get("pos")
        if hasattr(pos, "shape") and len(pos.shape) == 2:
            ctx_frames = int(pos.shape[0])
            hidden_dim = int(pos.shape[1])
        lin1 = state_dict.get("tr.layers.0.linear1.weight")
        if hasattr(lin1, "shape") and len(lin1.shape) == 2:
            ffn_dim = int(lin1.shape[0])
    if ffn_dim is None:
        ffn_dim = 2 * hidden_dim
    return hidden_dim, ffn_dim, ctx_frames


def _apply_drop_branches(
    xs: list[Any],
    flags_f: Any,
    dropped_indices: tuple[int, ...],
    keep_mask: Any,
    drop_mask: Any,
) -> tuple[list[Any], Any]:
    """Zero out dropped branches and force their missing_flags entries to 1.0."""
    if not dropped_indices:
        return xs, flags_f
    dropped_set = set(dropped_indices)
    masked_xs = [tensor * 0.0 if idx in dropped_set else tensor for idx, tensor in enumerate(xs)]
    masked_flags = flags_f * keep_mask + drop_mask
    return masked_xs, masked_flags


def _build_net(
    torch: Any,
    *,
    hidden_dim: int = HIDDEN_DIM,
    ffn_dim: int | None = None,
    ctx_frames: int = CTX_FRAMES,
    drop_branches: tuple[str, ...] = (),
) -> Any:
    if hidden_dim <= 0 or hidden_dim % 4 != 0:
        raise ValueError(f"hidden_dim must be a positive multiple of 4, got {hidden_dim}")
    effective_ffn = ffn_dim if ffn_dim is not None else 2 * hidden_dim
    validated_drops = _parse_drop_branches(drop_branches)
    dropped_indices = tuple(BRANCHES.index(name) for name in validated_drops)
    keep_arr = np.array([[[0.0 if i in dropped_indices else 1.0 for i in range(len(BRANCHES))]]], dtype=np.float32)
    drop_arr = 1.0 - keep_arr

    nn = torch.nn

    def lin(in_dim: int) -> Any:
        return nn.Sequential(nn.Linear(in_dim, hidden_dim), nn.LayerNorm(hidden_dim))

    def mlp(in_dim: int) -> Any:
        return nn.Sequential(
            nn.Linear(in_dim, 64),
            nn.ReLU(),
            nn.Linear(64, hidden_dim),
            nn.LayerNorm(hidden_dim),
        )

    class Net(nn.Module):
        def __init__(self) -> None:
            super().__init__()
            self.enc = nn.ModuleList([lin(768), lin(768), mlp(8), lin(768), mlp(8)])
            self.fuse = nn.Linear(5 * hidden_dim + 5, hidden_dim)
            self.pos = nn.Parameter(torch.zeros(ctx_frames, hidden_dim))
            encoder_layer = nn.TransformerEncoderLayer(
                hidden_dim, 4, effective_ffn, 0.1, batch_first=True, norm_first=True,
            )
            encoder_kwargs: dict[str, Any] = {}
            if "enable_nested_tensor" in inspect.signature(nn.TransformerEncoder).parameters:
                encoder_kwargs["enable_nested_tensor"] = False
            self.tr = nn.TransformerEncoder(encoder_layer, 2, **encoder_kwargs)
            self.head = nn.Linear(hidden_dim, 1)
            causal_mask = torch.triu(torch.ones(ctx_frames, ctx_frames, dtype=torch.bool), 1)
            keep_mask = torch.from_numpy(keep_arr)
            drop_mask = torch.from_numpy(drop_arr)
            if hasattr(self, "register_buffer"):
                self.register_buffer("_causal_mask", causal_mask, persistent=False)
                self.register_buffer("_keep_mask", keep_mask, persistent=False)
                self.register_buffer("_drop_mask", drop_mask, persistent=False)
            else:
                self._causal_mask = causal_mask
                self._keep_mask = keep_mask
                self._drop_mask = drop_mask

        def forward(self, xs: list[Any], flags: Any) -> Any:
            flags_f = flags.float()
            xs, flags_f = _apply_drop_branches(xs, flags_f, dropped_indices, self._keep_mask, self._drop_mask)
            encoded = [encoder(tensor) for encoder, tensor in zip(self.enc, xs, strict=True)]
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

            flags_f = missing_flags.float()
            xs, flags_f = _apply_drop_branches(
                xs, flags_f, dropped_indices, self.core._keep_mask, self.core._drop_mask,
            )
            encoded = [encoder(tensor) for encoder, tensor in zip(self.core.enc, xs, strict=True)]
            h = self.core.fuse(torch.cat(encoded + [flags_f], -1)) + self.core.pos[: flags_f.shape[1]]
            batch_size, seq_len = h.shape[0], h.shape[1]
            n_heads = 4
            head_dim = hidden_dim // n_heads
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
                attn_out = torch.matmul(attn_probs, v).transpose(1, 2).reshape(batch_size, seq_len, hidden_dim)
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
    ctx_frames: int = CTX_FRAMES,
    atol: float = 1e-4,
) -> float:
    import onnxruntime

    session = onnxruntime.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    max_diff = 0.0
    for idx, seq_len in enumerate((ctx_frames, min(4, ctx_frames))):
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
    drop_branches: Sequence[str] = (),
) -> tuple[Path, Path]:
    """Load a CPU PyTorch 5-branch checkpoint, export dynamic ONNX, verify parity, and write config.json."""
    if not checkpoint.is_file():
        raise FileNotFoundError(f"Checkpoint not found: {checkpoint}")
    if not 0.0 <= threshold <= 1.0:
        raise ValueError("threshold must be between 0.0 and 1.0")
    validated_drops = _parse_drop_branches(drop_branches)

    import torch

    state_dict = torch.load(str(checkpoint), map_location="cpu", weights_only=True)
    if isinstance(state_dict, dict) and isinstance(state_dict.get("state_dict"), dict):
        state_dict = state_dict["state_dict"]
    hidden_dim, ffn_dim, ctx_frames = _infer_arch_from_state_dict(state_dict)
    net_cls, export_cls = _build_net(
        torch,
        hidden_dim=hidden_dim,
        ffn_dim=ffn_dim,
        ctx_frames=ctx_frames,
        drop_branches=validated_drops,
    )
    net = net_cls().to("cpu").eval()
    net.load_state_dict(state_dict, strict=True)
    export_net = export_cls(net).eval()

    out_dir.mkdir(parents=True, exist_ok=True)
    onnx_path = out_dir / "model2.onnx"
    dummy_np = _sample_inputs(batch=2, seq_len=ctx_frames, seed=0)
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
        max_diff = _verify_parity(torch, net, onnx_path, ctx_frames=ctx_frames)
        print(
            f"Exported {model_version} (dim={hidden_dim}, ffn={ffn_dim}, ctx={ctx_frames}, "
            f"drop_branches={list(validated_drops)}): max_abs_diff={max_diff:.6g}"
        )

    artifact_sha256 = hashlib.sha256(onnx_path.read_bytes()).hexdigest()
    config = {
        "model_version": model_version,
        "model_format": "onnx",
        "artifact_filename": "model2.onnx",
        "window_segments": ctx_frames,
        "window_stride": 1,
        "tokenizer_or_encoder": "external_feature_store",
        "requires_word_segmentation": True,
        "ctx_frames": ctx_frames,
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
    parser.add_argument(
        "--drop-branches",
        default="",
        help="Comma-separated branch names to zero out and flag missing in the exported ONNX graph",
    )
    args = parser.parse_args(argv)

    export_checkpoint(
        args.checkpoint,
        args.out_dir,
        model_version=args.model_version,
        threshold=args.threshold,
        opset=args.opset,
        skip_verify=args.skip_verify,
        drop_branches=_parse_drop_branches(args.drop_branches),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
