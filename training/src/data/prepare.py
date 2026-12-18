"""Stage 1 inventory, validation and lossless legacy-index annotation conversion.

Run ``python -m training.src.data.prepare --data-dir data``. No training,
normalization of text, inferred negatives, or automatic media alignment occurs.
Normalized artifacts are immutable seeds: differing existing files (including
human-edited review work) block publication rather than being overwritten.

``--review-only`` writes a separate Data_review_preview tree for annotation
review, never dataset/training use. Only invalid finite nonnegative durations
outside annotation endpoints and positives can be quarantined. Their canonical
start/end are null; source_start/source_end retain evidence without repair.
Data_reports and strict release artifacts are untouched in this mode.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import subprocess
import sys
from typing import Any

SCHEMA_VERSION = "2.0"
TRANSCRIPT_VERSION = "v1"
ANNOTATION_VERSION = "1.0"
STATUS_LABELS = {"positive": 1, "negative": 0, "unlabeled": -1, "uncertain": -2}
ISSUE_FIELDS = ["live_id", "code", "location", "message"]


def json_bytes(value: Any) -> bytes:
    """Serialize reproducibly, rejecting non-finite numbers."""
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2,
                       allow_nan=False) + "\n").encode("utf-8")


def jsonl_bytes(rows: list[dict]) -> bytes:
    return b"".join((json.dumps(row, ensure_ascii=False, sort_keys=True,
                               allow_nan=False) + "\n").encode("utf-8") for row in rows)


def csv_bytes(rows: list[dict], fields: list[str]) -> bytes:
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def finite_number(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def strict_json(text: str) -> Any:
    def reject_constant(value: str) -> None:
        raise ValueError(f"Non-finite JSON number: {value}")

    def unique_pairs(pairs: list[tuple]) -> dict:
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate JSON key: {key}")
            result[key] = value
        return result

    return json.loads(text, parse_constant=reject_constant, object_pairs_hook=unique_pairs)


def probe_media(path: Path, executable: str = "ffprobe") -> dict:
    """Inspect streams without decoding, modifying or extracting any media."""
    result = subprocess.run(
        [executable, "-v", "error", "-show_format", "-show_streams", "-of", "json", str(path)],
        capture_output=True, text=True, encoding="utf-8", timeout=60, check=False,
    )
    if result.returncode:
        raise ValueError("ffprobe could not read media")
    payload = strict_json(result.stdout)
    duration = float(payload.get("format", {}).get("duration", "nan"))
    if not math.isfinite(duration) or duration <= 0:
        raise ValueError("ffprobe did not return a positive finite duration")
    streams = payload.get("streams", [])
    return {
        "duration_sec": duration,
        "video_stream_count": sum(s.get("codec_type") == "video" for s in streams),
        "audio_stream_count": sum(s.get("codec_type") == "audio" for s in streams),
    }


def prepare(data_dir: Path, ffprobe: str = "ffprobe", *, review_only: bool = False) -> dict:
    """Generate reports and publish immutable seeds only after global validation.

    Reports may be refreshed. A failed run leaves all normalized artifacts alone;
    validation_report.json is the authoritative readiness gate, not their existence.
    """
    root = data_dir.resolve()
    errors: list[dict] = []
    warnings: list[dict] = []
    inventory: list[dict] = []
    sources: list[dict] = []
    outputs: dict[Path, bytes] = {}
    destination = root / ("Data_review_preview" if review_only else "Data_normalized")
    quarantine: dict[str, list[int]] = {}
    totals = {"lives": 0, "segments": 0, "products": 0, "highlights": 0,
              **{status: 0 for status in STATUS_LABELS}}

    def issue(live: str, code: str, location: str, message: str, *, warning: bool = False) -> None:
        (warnings if warning else errors).append(
            dict(live_id=live, code=code, location=location, message=message))

    processed = root / "Data_processed"
    transcript_dir = processed / "transcripts"
    label_dir = processed / "labels"
    raw = root / "Data_raw"
    live_ids = sorted({p.stem for p in transcript_dir.glob("*.jsonl")}
                      | {p.stem for p in label_dir.glob("*.json")}
                      | ({p.name for p in raw.iterdir() if p.is_dir()} if raw.is_dir() else set()))
    # Reject redirected output directories before any report or artifact write.
    # Otherwise a symlink/junction could redirect generated data into originals.
    for directory in (root / "Data_reports", destination):
        if directory.resolve() != directory:
            raise ValueError("Refusing redirected output directory")
    if not live_ids:
        issue("", "EMPTY_DATASET", "Data_processed", "No live sources found")

    for live in live_ids:
        totals["lives"] += 1
        initial_errors = len(errors)
        transcript_path = transcript_dir / f"{live}.jsonl"
        annotation_path = label_dir / f"{live}.json"
        source_paths = sorted({p for p in (raw / live).rglob("*") if p.is_file()}
                              | {p for p in (transcript_path, annotation_path) if p.is_file()})
        hashes = {}
        for path in source_paths:
            relative = path.relative_to(root).as_posix()
            hashes[relative] = sha256(path)
            sources.append({"path": relative, "size_bytes": path.stat().st_size,
                            "sha256": hashes[relative]})
        transcript: list[dict] = []
        if not transcript_path.is_file():
            issue(live, "MISSING_TRANSCRIPT", "transcript", "Transcript source is missing")
        else:
            try:
                for idx, line in enumerate(transcript_path.read_text(encoding="utf-8-sig").splitlines()):
                    row = strict_json(line)
                    if not isinstance(row, dict):
                        raise ValueError(f"Line {idx + 1} is not an object")
                    transcript.append(row)
            except (ValueError, UnicodeError) as exc:
                issue(live, "INVALID_TRANSCRIPT_JSONL", "transcript", str(exc))
        if not transcript:
            issue(live, "EMPTY_TRANSCRIPT", "transcript", "At least one segment is required")
        bad_durations: set[int] = set()
        previous = None
        previous_text = None
        for idx, row in enumerate(transcript):
            start, end, text = row.get("start"), row.get("end"), row.get("text")
            location = f"transcript/{idx}"
            if not (finite_number(start) and finite_number(end) and 0 <= start < end):
                issue(live, "INVALID_TIMESTAMP", location, "Require finite 0 <= start < end")
                if finite_number(start) and finite_number(end) and start >= 0 and end >= 0 and start >= end:
                    bad_durations.add(idx)
                if not isinstance(text, str):
                    issue(live, "INVALID_TEXT", location, "text must be a string")
                continue
            if not isinstance(text, str):
                issue(live, "INVALID_TEXT", location, "text must be a string")
            elif not text.strip():
                issue(live, "EMPTY_TEXT", location, "Empty transcript text", warning=True)
            elif text.strip() == previous_text:
                issue(live, "REPEATED_TEXT", location, "Adjacent identical text", warning=True)
            if isinstance(text, str):
                previous_text = text.strip()
            if end - start > 60 or end - start < 0.1:
                issue(live, "UNUSUAL_DURATION", location, "Segment outside [0.1, 60] seconds", warning=True)
            if previous:
                if start < previous[0] or end < previous[1]:
                    issue(live, "TIMESTAMP_ORDER", location, "Transcript time order regresses")
                if start < previous[1]:
                    issue(live, "TRANSCRIPT_OVERLAP", location, "Segment overlaps previous segment", warning=True)
            previous = (start, end)

        annotation = {}
        if not annotation_path.is_file():
            issue(live, "MISSING_ANNOTATION", "annotation", "Annotation source is missing")
        else:
            try:
                annotation = strict_json(annotation_path.read_text(encoding="utf-8-sig"))
                if not isinstance(annotation, dict):
                    raise ValueError("Annotation must be an object")
            except (ValueError, UnicodeError) as exc:
                issue(live, "INVALID_ANNOTATION_JSON", "annotation", str(exc))
                annotation = {}
        if annotation.get("video_id", live) != live or annotation.get("live_id", live) != live:
            issue(live, "LIVE_ID_MISMATCH", "annotation", "Source identity differs from filename")
        for key, expected in (("transcript_version", TRANSCRIPT_VERSION),
                              ("annotation_version", ANNOTATION_VERSION)):
            if key in annotation and annotation[key] != expected:
                issue(live, "SOURCE_VERSION_MISMATCH", "annotation", f"Unsupported {key}; explicit remapping is required")
        products, segments = annotation.get("products"), annotation.get("segments")
        if not isinstance(products, list) or not isinstance(segments, list):
            issue(live, "INVALID_ANNOTATION_SCHEMA", "annotation", "products and segments must be lists")
            products, segments = [], []
        product_ids = set()
        for idx, product in enumerate(products):
            if not isinstance(product, dict) or not isinstance(product.get("product_id"), str) or not product.get("product_id"):
                issue(live, "INVALID_PRODUCT", f"products/{idx}", "Require nonempty product_id")
            elif product["product_id"] in product_ids:
                issue(live, "DUPLICATE_PRODUCT", f"products/{idx}", "Duplicate product_id")
            else:
                product_ids.add(product["product_id"])
        normalized = []
        for idx, segment in enumerate(segments):
            location = f"annotation/{idx}"
            if not isinstance(segment, dict) or segment.get("type") not in ("product", "highlight"):
                issue(live, "INVALID_SEGMENT_TYPE", location, "Expected product or highlight object")
                continue
            start, end = segment.get("start"), segment.get("end")
            if not (type(start) is int and type(end) is int and 0 <= start <= end < len(transcript)):
                issue(live, "INVALID_INDEX", location, "Legacy start/end must be inclusive transcript indices")
                continue
            if segment["type"] == "product" and segment.get("product_id") not in product_ids:
                issue(live, "UNKNOWN_PRODUCT", location, "Referenced product does not exist")
            converted = {k: v for k, v in segment.items() if k not in ("start", "end")}
            converted.update(start_idx=start, end_idx=end,
                             start_sec=transcript[start].get("start"), end_sec=transcript[end].get("end"))
            for key in ("start_idx", "end_idx", "start_sec", "end_sec"):
                if key in segment and segment[key] != converted[key]:
                    issue(live, "HYBRID_MISMATCH", location, f"Existing {key} disagrees with source mapping")
            normalized.append(converted)
        for kind in ("product", "highlight"):
            intervals = sorted((s for s in normalized if s["type"] == kind), key=lambda s: (s["start_idx"], s["end_idx"]))
            for left, right in zip(intervals, intervals[1:]):
                if left["end_idx"] >= right["start_idx"]:
                    issue(live, "ANNOTATION_OVERLAP", kind, "Duplicate or overlapping inclusive intervals")
        product_intervals = [s for s in normalized if s["type"] == "product"]
        highlights = [s for s in normalized if s["type"] == "highlight"]
        positives = set()
        for segment in highlights:
            parents = [p for p in product_intervals if p["start_idx"] <= segment["start_idx"]
                       and segment["end_idx"] <= p["end_idx"]]
            if len(parents) != 1:
                issue(live, "HIGHLIGHT_PARENT", "highlight", "Highlight must belong to exactly one product interval")
            elif "product_id" in segment and segment["product_id"] != parents[0].get("product_id"):
                issue(live, "HIGHLIGHT_PRODUCT_CONFLICT", "highlight", "Explicit product differs from parent")
            if segment.get("review_status", "positive") != "positive" or segment.get("label", 1) != 1:
                issue(live, "REVIEW_CONFLICT", "highlight", "Legacy highlight cannot simultaneously be non-positive")
            segment.update(review_status="positive", annotation_source="human")
            positives.update(range(segment["start_idx"], segment["end_idx"] + 1))

        duration = max((r["end"] for r in transcript if finite_number(r.get("end"))), default=0)
        media = {"video_status": "missing", "audio_status": "missing", "duration_sec": None,
                 "video_available": False, "audio_available": False,
                 "alignment_status": "unverified", "audio_experiment_eligible": False}
        videos = sorted(p for p in source_paths if p.suffix.lower() in (".mp4", ".mkv", ".mov", ".webm"))
        if len(videos) > 1:
            media.update(video_status="ambiguous", audio_status="unchecked")
            issue(live, "AMBIGUOUS_MEDIA", "media", "Multiple videos; no source selected", warning=True)
        elif videos:
            try:
                probed = probe_media(videos[0], ffprobe)
                media.update(probed)
                media.update(video_status="verified" if probed["video_stream_count"] else "no_video_stream",
                             audio_status="verified" if probed["audio_stream_count"] else "no_audio_stream",
                             video_available=bool(probed["video_stream_count"]),
                             audio_available=bool(probed["audio_stream_count"]))
                if duration > probed["duration_sec"] + 0.25:
                    media["alignment_status"] = "out_of_bounds"
                    issue(live, "MEDIA_BOUNDS", "media", "Transcript/annotation timeline exceeds media duration", warning=True)
                elif abs(duration - probed["duration_sec"]) > 2:
                    issue(live, "MEDIA_DURATION_MISMATCH", "media", "Transcript and media endpoints differ by more than 2 seconds", warning=True)
                issue(live, "ALIGNMENT_UNVERIFIED", "media", "ffprobe cannot confirm content synchronization; audio experiments require review", warning=True)
            except (OSError, ValueError, TypeError, AttributeError, subprocess.TimeoutExpired) as exc:
                media.update(video_status="unchecked", audio_status="unchecked")
                issue(live, "MEDIA_PROBE_FAILED", "media", type(exc).__name__ + ": media could not be verified", warning=True)
        else:
            issue(live, "MISSING_MEDIA", "media", "No video; Text-only conversion remains eligible", warning=True)

        counts = {status: 0 for status in STATUS_LABELS}
        counts.update(positive=len(positives), unlabeled=len(transcript) - len(positives))
        totals["segments"] += len(transcript)
        totals["products"] += len(products)
        totals["highlights"] += len(highlights)
        for status, count in counts.items():
            totals[status] += count
        live_errors = errors[initial_errors:]
        endpoints = {s[key] for s in normalized for key in ("start_idx", "end_idx")}
        preview_safe = (
            all(e["code"] == "INVALID_TIMESTAMP" and
                int(e["location"].split("/")[-1]) in bad_durations for e in live_errors)
            and not bad_durations.intersection(endpoints | positives)
        )
        if review_only and bad_durations.intersection(endpoints | positives):
            issue(live, "UNSAFE_REVIEW_QUARANTINE", "annotation",
                  "Invalid duration affects an annotation endpoint or positive segment")
            preview_safe = False
        valid = len(errors) == initial_errors
        if review_only:
            quarantine[live] = sorted(bad_durations)
        inventory.append({"live_id": live,
                          "transcript_status": ("missing" if not transcript_path.is_file() else "validated" if valid else "invalid"),
                          "annotation_status": ("missing" if not annotation_path.is_file() else "validated" if valid else "invalid"),
                          "transcript_duration_sec": duration, "segment_count": len(transcript),
                          "product_count": len(products), "highlight_count": len(highlights), **counts,
                          "transcript_version": TRANSCRIPT_VERSION, "annotation_version": ANNOTATION_VERSION,
                          "schema_version": SCHEMA_VERSION, **media,
                          "source_hashes": json.dumps(hashes, sort_keys=True)})
        if valid or (review_only and preview_safe):
            provenance = dict(live_id=live, schema_version=SCHEMA_VERSION,
                              transcript_version=TRANSCRIPT_VERSION, annotation_version=ANNOTATION_VERSION,
                              source_hashes=hashes)
            hybrid = {**annotation, **provenance, "index_base": 0, "index_end_inclusive": True,
                      "timestamp_unit": "second", "annotation_status": "partially_reviewed",
                      "source_index_semantics": "legacy_zero_based_inclusive",
                      "segment_count": len(transcript), "duration_sec": duration,
                      "segments": normalized}
            preview_flags = {"review_only": True, "dataset_eligible": False, "training_eligible": False}
            if review_only:
                hybrid.update(preview_flags, quarantined_segment_indices=sorted(bad_durations))
            outputs[destination / "annotations" / "v1" / f"{live}.json"] = json_bytes(hybrid)
            exported_transcript = transcript
            if review_only:
                exported_transcript = []
                for idx, row in enumerate(transcript):
                    exported = {**row, **preview_flags, "segment_idx": idx,
                                "timestamp_quarantined": idx in bad_durations}
                    if idx in bad_durations:
                        exported.update(source_start=row["start"], source_end=row["end"],
                                        start=None, end=None,
                                        quarantine_reason="invalid_segment_duration")
                    exported_transcript.append(exported)
            outputs[destination / "transcripts" / "v1" / f"{live}.jsonl"] = jsonl_bytes(exported_transcript)
            reviews = [{**provenance, "segment_idx": idx,
                        "review_status": "positive" if idx in positives else "unlabeled",
                        "label": 1 if idx in positives else -1,
                        "annotation_source": "human" if idx in positives else "not_reviewed"}
                       for idx in range(len(transcript))]
            if review_only:
                for row in reviews:
                    row.update(preview_flags, timestamp_quarantined=row["segment_idx"] in bad_durations)
            outputs[destination / "reviews" / f"{live}.jsonl"] = jsonl_bytes(reviews)

    if review_only:
        allowed_errors = all(e["code"] == "INVALID_TIMESTAMP" and
                             int(e["location"].split("/")[-1]) in quarantine.get(e["live_id"], [])
                             for e in errors)
        preview_ready = allowed_errors and len(outputs) == 3 * len(live_ids) and bool(live_ids)
        preview_manifest = {
            "schema_version": SCHEMA_VERSION, "review_only": True,
            "ready": False, "text_only_ready": False,
            "dataset_eligible": False, "training_eligible": False,
            "purpose": "Annotation review only; not a validated dataset release",
            "transcript_version": TRANSCRIPT_VERSION, "annotation_version": ANNOTATION_VERSION,
            "quarantined_segment_indices": quarantine,
            "sources": sorted(sources, key=lambda row: row["path"]),
            "totals": totals, "lives": inventory, "errors": errors, "warnings": warnings,
            "artifacts": [{"path": path.relative_to(destination).as_posix(),
                           "sha256": hashlib.sha256(content).hexdigest()}
                          for path, content in sorted(outputs.items())],
        }
        outputs[destination / "review_only_manifest.json"] = json_bytes(preview_manifest)
        for path, content in sorted(outputs.items()):
            if path.resolve() != path or not path.resolve().is_relative_to(destination):
                issue(path.stem, "UNSAFE_OUTPUT_PATH", path.name, "Redirected preview output")
                preview_ready = False
            if path.exists() and (not path.is_file() or path.read_bytes() != content):
                issue(path.stem, "OUTPUT_CONFLICT", path.relative_to(root).as_posix(),
                      "Existing preview work differs; refusing overwrite")
                preview_ready = False
        if preview_ready:
            for path, content in sorted(outputs.items()):
                if not path.exists():
                    path.parent.mkdir(parents=True, exist_ok=True)
                    with path.open("xb") as target:
                        target.write(content)
        return {**preview_manifest, "review_preview_ready": preview_ready,
                "errors": errors, "warnings": warnings}


    # Preflight ALL destinations before writing any normalized file. Never erase
    # or silently regenerate a human-edited review table or a previous release.
    for path, content in sorted(outputs.items()):
        if path.exists() and (not path.is_file() or path.read_bytes() != content):
            issue(path.stem, "OUTPUT_CONFLICT", path.relative_to(root).as_posix(),
                  "Existing artifact differs; preserve it and explicitly choose a new release before rerunning")
        if path.resolve() != path or not path.resolve().is_relative_to(root / "Data_normalized"):
            issue(path.stem, "UNSAFE_OUTPUT_PATH", path.name, "Output resolves through redirected path")
    ready = not errors
    report = {"schema_version": SCHEMA_VERSION, "stage": "P0.1-P0.3", "ready": ready,
              "text_only_ready": ready, "audio_experiments_ready": False,
              "errors": errors, "warnings": warnings, "totals": totals,
              "review_policy": "Immutable initial seeds; unlabeled is never negative",
              "media_policy": "Stream presence is verified by ffprobe; content synchronization remains unverified",
              "thresholds": {"short_segment_sec": 0.1, "long_segment_sec": 60,
                             "media_bounds_tolerance_sec": 0.25, "duration_warning_sec": 2}}
    manifest = {"schema_version": SCHEMA_VERSION, "transcript_version": TRANSCRIPT_VERSION,
                "annotation_version": ANNOTATION_VERSION, "ready": ready,
                "sources": sorted(sources, key=lambda row: row["path"]), "totals": totals,
                "lives": inventory, "artifacts": [
                    {"path": path.relative_to(root).as_posix(), "sha256": hashlib.sha256(content).hexdigest()}
                    for path, content in sorted(outputs.items())] if ready else []}
    reports = root / "Data_reports"
    reports.mkdir(parents=True, exist_ok=True)
    report_outputs = {
        "validation_report.json": json_bytes(report), "dataset_manifest.json": json_bytes(manifest),
        "data_inventory.csv": csv_bytes(inventory, list(inventory[0]) if inventory else ["live_id"]),
        "validation_errors.csv": csv_bytes(errors, ISSUE_FIELDS),
        "validation_warnings.csv": csv_bytes(warnings, ISSUE_FIELDS),
    }
    for name, content in report_outputs.items():
        path = reports / name
        if path.is_symlink():
            raise ValueError("Refusing to overwrite symlink report destination")
        path.write_bytes(content)
    if ready:
        for path, content in sorted(outputs.items()):
            if not path.exists():
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("xb") as target:
                    target.write(content)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--ffprobe", default="ffprobe", help="ffprobe executable path")
    parser.add_argument("--review-only", action="store_true",
                        help="Publish quarantined annotation-review preview, never a training dataset")
    args = parser.parse_args(argv)
    try:
        report = prepare(args.data_dir, args.ffprobe, review_only=args.review_only)
    except (OSError, ValueError) as exc:
        print(f"Preparation failed safely: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"ready": report["ready"],
                      "review_preview_ready": report.get("review_preview_ready", False), "totals": report["totals"],
                      "errors": len(report["errors"]), "warnings": len(report["warnings"])}, sort_keys=True))
    return 0 if report.get("review_preview_ready", report["ready"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
