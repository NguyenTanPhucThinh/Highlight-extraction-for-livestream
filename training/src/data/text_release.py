"""Immutable P0.1-P0.3 original-source Text-only release for review, not training.

Run ``python -m training.src.data.text_release --data-dir data`` for the original
seven-live corpus. No review-preview or alignment-candidate files are inputs.
The strict preparation pipeline is not modified or relaxed by this command.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile

from training.src.data import prepare as validation

ORIGINAL_TOTALS = dict(lives=7, segments=1454, products=14, highlights=86,
                       positive=169, unlabeled=1285, negative=0, uncertain=0)
FLAGS = dict(review_only=True, training_eligible=False, dataset_eligible=False,
             event_scoring_eligible=False)


def _sources(root: Path) -> dict[str, bytes]:
    paths = sorted(list((root / "Data_processed/transcripts").glob("*.jsonl"))
                   + list((root / "Data_processed/labels").glob("*.json")))
    if any(p.resolve() != p for p in paths):
        raise ValueError("Redirected original source is not allowed")
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in paths}


def _rows(path: Path) -> list[dict]:
    return [validation.strict_json(line) for line in path.read_text(encoding="utf-8-sig").splitlines()]


def build_release(data_dir: Path, *, expected_totals: dict | None = None) -> dict:
    """Validate copies of originals, enforce parity, then publish without overwrite.

    Identical reruns are byte-for-byte no-ops. Any differing release content,
    source error except the narrowly permitted duration quarantine, or failed
    parity check raises ValueError before any persistent output is written.
    """
    root = data_dir.resolve()
    destination = root / "Data_text_release" / "v1"
    if destination.resolve() != destination:
        raise ValueError("Redirected release destination")
    originals = _sources(root)
    raw_ids = sorted(p.name for p in (root / "Data_raw").iterdir() if p.is_dir()) if (root / "Data_raw").is_dir() else []
    temp_parent = Path(os.environ.get("LOCALAPPDATA", "")) / "Temp/opencode"
    with tempfile.TemporaryDirectory(prefix="text-release-", dir=temp_parent if temp_parent.is_dir() else None) as temp:
        workspace = Path(temp)
        for relative, content in originals.items():
            target = workspace / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
        # Empty raw directories preserve source-live inventory without consuming media.
        for live in raw_ids:
            (workspace / "Data_raw" / live).mkdir(parents=True)
        checked = validation.prepare(workspace, review_only=True)
        if not checked["review_preview_ready"]:
            raise ValueError("Original-source validation failed: " + json.dumps(checked["errors"], sort_keys=True))
        if expected_totals is not None and checked["totals"] != expected_totals:
            raise ValueError("Original corpus totals differ from required source parity")
        outputs: dict[str, bytes] = {}
        quarantine_rows = []
        inventory = []
        usable_total = 0
        preview = workspace / "Data_review_preview"
        for live_info in checked["lives"]:
            live = live_info["live_id"]
            original_rows = _rows(workspace / "Data_processed/transcripts" / f"{live}.jsonl")
            hybrid = validation.strict_json((preview / "annotations/v1" / f"{live}.json").read_text(encoding="utf-8"))
            reviews = _rows(preview / "reviews" / f"{live}.jsonl")
            bad = set(checked["quarantined_segment_indices"][live])
            provenance = {key: hybrid[key] for key in ("live_id", "schema_version", "transcript_version", "annotation_version", "source_hashes")}
            usable = []
            run_id = -1
            previous_idx = None
            previous_end = None
            for idx, row in enumerate(original_rows):
                common = {**provenance, **FLAGS, "segment_idx": idx, "text": row["text"]}
                if idx in bad:
                    quarantine_rows.append({**common, "source_row": row,
                                            "source_start": row["start"], "source_end": row["end"],
                                            "start": None, "end": None, "context_run_id": None,
                                            "quarantine_reason": "invalid_segment_duration"})
                    reviews[idx].update(FLAGS, context_run_id=None)
                    continue
                if previous_idx is None or idx != previous_idx + 1 or row["start"] > previous_end:
                    run_id += 1
                run = f"{live}:{run_id}"
                usable.append({**row, **common, "context_run_id": run})
                reviews[idx].update(FLAGS, context_run_id=run)
                previous_idx, previous_end = idx, row["end"]
            # Explicit hard gates independent of artifact existence or preview readiness.
            all_indices = [r["segment_idx"] for r in usable] + sorted(bad)
            if sorted(all_indices) != list(range(len(original_rows))) or len(reviews) != len(original_rows):
                raise ValueError("Source segment parity failed")
            if any(r["label"] not in (-1, 1) for r in reviews):
                raise ValueError("Review seeds must contain only Positive and Unlabeled")
            if sum(r["label"] == 1 for r in reviews) != live_info["positive"]:
                raise ValueError("Positive source parity failed")
            for segment in hybrid["segments"]:
                start, end = segment["start_idx"], segment["end_idx"]
                if start in bad or end in bad or (segment["type"] == "highlight" and bad.intersection(range(start, end + 1))):
                    raise ValueError("Unsafe interval quarantine")
                if segment["start_sec"] != original_rows[start]["start"] or segment["end_sec"] != original_rows[end]["end"]:
                    raise ValueError("Hybrid endpoint source parity failed")
            hybrid.update(FLAGS, usable_segment_count=len(usable), quarantined_segment_indices=sorted(bad))
            outputs[f"annotations/{live}.json"] = validation.json_bytes(hybrid)
            outputs[f"transcripts/{live}.jsonl"] = validation.jsonl_bytes(usable)
            outputs[f"reviews/{live}.jsonl"] = validation.jsonl_bytes(reviews)
            inventory.append({**live_info, **FLAGS, "usable_segment_count": len(usable),
                              "quarantined_segment_count": len(bad),
                              "media_policy": "not inspected for this Text-only release"})
            usable_total += len(usable)
        if usable_total + len(quarantine_rows) != checked["totals"]["segments"]:
            raise ValueError("Global source parity failed")
        outputs["quarantine.jsonl"] = validation.jsonl_bytes(quarantine_rows)
        outputs["data_inventory.csv"] = validation.csv_bytes(inventory, list(inventory[0]))
        report = {**FLAGS, "stage": "P0.1-P0.3", "text_only_review_ready": True,
                  "strict_pipeline_ready": not checked["errors"],
                  "source_errors": checked["errors"], "fatal_errors": [],
                  "warnings": checked["warnings"], "source_totals": checked["totals"],
                  "usable_segments": usable_total, "quarantined_segments": len(quarantine_rows),
                  "source_parity_verified": True}
        outputs["validation_report.json"] = validation.json_bytes(report)
        outputs["validation_errors.csv"] = validation.csv_bytes(checked["errors"], validation.ISSUE_FIELDS)
        outputs["validation_warnings.csv"] = validation.csv_bytes(checked["warnings"], validation.ISSUE_FIELDS)
        manifest = {**report, "release_version": "v1", "schema_version": validation.SCHEMA_VERSION,
                    "transcript_version": validation.TRANSCRIPT_VERSION,
                    "annotation_version": validation.ANNOTATION_VERSION,
                    "purpose": "Text-only source release for annotation review; not supervised training",
                    "context_policy": "Never cross live, excluded index, or positive time gap; group by context_run_id",
                    "event_scoring_policy": "Disabled: no fully reviewed live is certified",
                    "validator_sha256": validation.sha256(Path(validation.__file__)),
                    "builder_sha256": validation.sha256(Path(__file__)),
                    "sources": checked["sources"], "lives": inventory,
                    "artifacts": [{"path": name, "sha256": hashlib.sha256(content).hexdigest()}
                                  for name, content in sorted(outputs.items())]}
        outputs["dataset_manifest.json"] = validation.json_bytes(manifest)
        if _sources(root) != originals:
            raise ValueError("Original sources changed during release build")
        if destination.exists():
            existing = {p.relative_to(destination).as_posix(): p.read_bytes()
                        for p in destination.rglob("*") if p.is_file()}
            if any(p.resolve() != p for p in destination.rglob("*")) or existing != outputs:
                raise ValueError("Existing release differs; refusing overwrite")
            return manifest
        # Stage on the same filesystem, then rename the complete directory atomically.
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".text-release-", dir=destination.parent) as staging:
            staged = Path(staging) / "v1"
            staged.mkdir()
            for name, content in sorted(outputs.items()):
                target = staged / name
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open("xb") as stream:
                    stream.write(content)
            if destination.exists():
                raise ValueError("Release appeared during build; refusing overwrite")
            staged.rename(destination)
        return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args(argv)
    try:
        result = build_release(args.data_dir, expected_totals=ORIGINAL_TOTALS)
    except (OSError, ValueError) as exc:
        print(f"Text release failed safely: {exc}")
        return 1
    print(json.dumps({key: result[key] for key in ("source_totals", "usable_segments", "quarantined_segments", "training_eligible")}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
