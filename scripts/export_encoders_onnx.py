#!/usr/bin/env python3
"""Export SigLIP vision, PhoBERT text encoders to ONNX and write expansion_head.json.

Strictly standalone under scripts/ (never imported by serving/ and never touches training/).
"""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

DEFAULT_SIGLIP_MODEL = "google/siglip-base-patch16-224"
DEFAULT_PHOBERT_MODEL = "vinai/phobert-base"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _export_kwargs(opset: int) -> dict[str, Any]:
    import torch

    kwargs: dict[str, Any] = {"opset_version": opset, "do_constant_folding": True}
    if "dynamo" in inspect.signature(torch.onnx.export).parameters:
        kwargs["dynamo"] = False
    return kwargs


def _write_manifest(
    out_dir: Path,
    *,
    model_version: str,
    artifact_filename: str,
    requires_word_segmentation: bool,
) -> Path:
    artifact_path = out_dir / artifact_filename
    manifest = {
        "model_version": model_version,
        "model_format": "onnx",
        "artifact_filename": artifact_filename,
        "window_segments": 1,
        "window_stride": 1,
        "tokenizer_or_encoder": "embedded",
        "requires_word_segmentation": requires_word_segmentation,
        "artifact_sha256": _sha256(artifact_path),
    }
    config_path = out_dir / "config.json"
    config_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return config_path


def export_siglip(
    out_dir: Path,
    *,
    model_name: str = DEFAULT_SIGLIP_MODEL,
    opset: int = 17,
    skip_verify: bool = False,
) -> tuple[Path, Path]:
    """Export SiglipVisionModel pooler_output [B, 768] to encoder/siglip.onnx."""
    import torch
    from transformers import SiglipVisionModel

    encoder_dir = out_dir / "encoder"
    encoder_dir.mkdir(parents=True, exist_ok=True)
    onnx_path = encoder_dir / "siglip.onnx"

    class SiglipPoolerWrapper(torch.nn.Module):
        def __init__(self, backbone: torch.nn.Module) -> None:
            super().__init__()
            self.backbone = backbone

        def forward(self, pixel_values: torch.Tensor) -> torch.Tensor:
            return self.backbone(pixel_values=pixel_values).pooler_output

    print(f"Loading SigLIP model: {model_name}", flush=True)
    backbone = SiglipVisionModel.from_pretrained(model_name).eval().cpu()
    wrapper = SiglipPoolerWrapper(backbone).eval().cpu()
    dummy = torch.zeros(1, 3, 224, 224, dtype=torch.float32)

    print(f"Exporting SigLIP ONNX (opset {opset}) -> {onnx_path}", flush=True)
    torch.onnx.export(
        wrapper,
        (dummy,),
        str(onnx_path),
        input_names=["pixel_values"],
        output_names=["pooler_output"],
        dynamic_axes={"pixel_values": {0: "batch"}, "pooler_output": {0: "batch"}},
        **_export_kwargs(opset),
    )

    if not skip_verify:
        import onnxruntime

        session = onnxruntime.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
        rng = np.random.default_rng(42)
        for batch_size in (1, 2):
            sample = rng.uniform(-1.0, 1.0, size=(batch_size, 3, 224, 224)).astype(np.float32)
            with torch.inference_mode():
                ref = wrapper(torch.from_numpy(sample)).numpy()
            got = np.asarray(session.run(None, {"pixel_values": sample})[0], dtype=np.float32)
            max_diff = float(np.max(np.abs(ref - got)))
            print(f"SigLIP parity B={batch_size}: shape={got.shape}, max_abs_diff={max_diff:.3e}", flush=True)
            if max_diff >= 1e-4:
                raise RuntimeError(f"SigLIP ONNX parity failed for B={batch_size}: max_abs_diff={max_diff}")

    config_path = _write_manifest(
        encoder_dir,
        model_version="siglip-base-patch16-224",
        artifact_filename="siglip.onnx",
        requires_word_segmentation=False,
    )
    return onnx_path, config_path


def export_phobert(
    out_dir: Path,
    *,
    model_name: str = DEFAULT_PHOBERT_MODEL,
    opset: int = 17,
    skip_verify: bool = False,
) -> tuple[Path, Path, Path]:
    """Export PhoBERT [CLS] embedding [B, 768] and offline tokenizer directory."""
    import torch
    from transformers import AutoModel, AutoTokenizer

    text_dir = out_dir / "text_encoder"
    tokenizer_dir = text_dir / "tokenizer"
    text_dir.mkdir(parents=True, exist_ok=True)
    tokenizer_dir.mkdir(parents=True, exist_ok=True)
    onnx_path = text_dir / "phobert.onnx"

    class PhobertClsWrapper(torch.nn.Module):
        def __init__(self, backbone: torch.nn.Module) -> None:
            super().__init__()
            self.backbone = backbone

        def forward(self, input_ids: torch.Tensor, attention_mask: torch.Tensor) -> torch.Tensor:
            return self.backbone(input_ids=input_ids, attention_mask=attention_mask).last_hidden_state[:, 0]

    print(f"Loading PhoBERT model & tokenizer: {model_name}", flush=True)
    tokenizer = AutoTokenizer.from_pretrained(model_name)
    tokenizer.save_pretrained(str(tokenizer_dir))
    backbone = AutoModel.from_pretrained(model_name).eval().cpu()
    wrapper = PhobertClsWrapper(backbone).eval().cpu()

    dummy_ids = torch.ones((1, 12), dtype=torch.int64)
    dummy_mask = torch.ones((1, 12), dtype=torch.int64)

    print(f"Exporting PhoBERT ONNX (opset {opset}) -> {onnx_path}", flush=True)
    torch.onnx.export(
        wrapper,
        (dummy_ids, dummy_mask),
        str(onnx_path),
        input_names=["input_ids", "attention_mask"],
        output_names=["cls_embedding"],
        dynamic_axes={
            "input_ids": {0: "batch", 1: "seq_len"},
            "attention_mask": {0: "batch", 1: "seq_len"},
            "cls_embedding": {0: "batch"},
        },
        **_export_kwargs(opset),
    )

    if not skip_verify:
        import onnxruntime

        session = onnxruntime.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
        for batch_size, seq_len in ((1, 12), (2, 24)):
            ids = np.full((batch_size, seq_len), 5, dtype=np.int64)
            ids[:, 0] = 0
            ids[:, -1] = 2
            mask = np.ones((batch_size, seq_len), dtype=np.int64)
            with torch.inference_mode():
                ref = wrapper(torch.from_numpy(ids), torch.from_numpy(mask)).numpy()
            got = np.asarray(
                session.run(None, {"input_ids": ids, "attention_mask": mask})[0],
                dtype=np.float32,
            )
            max_diff = float(np.max(np.abs(ref - got)))
            print(
                f"PhoBERT parity B={batch_size} T={seq_len}: shape={got.shape}, max_abs_diff={max_diff:.3e}",
                flush=True,
            )
            if max_diff >= 1e-4:
                raise RuntimeError(
                    f"PhoBERT ONNX parity failed for B={batch_size}, T={seq_len}: max_abs_diff={max_diff}"
                )

    config_path = _write_manifest(
        text_dir,
        model_version="phobert-base-v1",
        artifact_filename="phobert.onnx",
        requires_word_segmentation=True,
    )
    return onnx_path, config_path, tokenizer_dir


def write_expansion_head(out_dir: Path) -> Path:
    """Write the canonical sample expansion_head.json artifact for Pipeline 2."""
    from serving.model_service.expansion import default_sample_expansion_head

    exp_dir = out_dir / "expansion"
    exp_dir.mkdir(parents=True, exist_ok=True)
    head_path = exp_dir / "expansion_head.json"
    head_path.write_text(default_sample_expansion_head().model_dump_json(indent=2) + "\n", encoding="utf-8")
    print(f"Wrote expansion head -> {head_path}", flush=True)
    return head_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, default=Path("outputs/demo_models"))
    parser.add_argument("--siglip-model", default=DEFAULT_SIGLIP_MODEL)
    parser.add_argument("--phobert-model", default=DEFAULT_PHOBERT_MODEL)
    parser.add_argument("--opset", type=int, default=17)
    parser.add_argument("--skip-siglip", action="store_true")
    parser.add_argument("--skip-phobert", action="store_true")
    parser.add_argument("--skip-expansion", action="store_true")
    parser.add_argument("--skip-verify", action="store_true")
    args = parser.parse_args(argv)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    if not args.skip_siglip:
        export_siglip(args.out_dir, model_name=args.siglip_model, opset=args.opset, skip_verify=args.skip_verify)
    if not args.skip_phobert:
        export_phobert(args.out_dir, model_name=args.phobert_model, opset=args.opset, skip_verify=args.skip_verify)
    if not args.skip_expansion:
        write_expansion_head(args.out_dir)
    print("ENCODER_EXPORT_DONE", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
