"""Acceptance checker for the P0.1-P0.3 data-preparation release.

Run after ``python -m training.src.data.prepare --data-dir data``. The checker
is intentionally read-only: it compares generated outputs with the legacy
processed labels/transcripts and verifies reproducibility and source preservation.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
from typing import Any

EXPECTED_LIVES = tuple(f"live_{number:03d}" for number in range(1, 8))
EXPECTED_TOTALS = {
    "segments": 1454,
    "highlights": 86,
    "positive": 169,
    "unlabeled": 1285,
    "negative": 0,
}
VALID_STATUS_LABELS = {
    "positive": 1,
    "negative": 0,
    "unlabeled": -1,
    "uncertain": -2,
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_json(path: Path) -> Any:
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    records = []
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            if line.strip():
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    raise AssertionError(f"{path}:{line_number}: invalid JSON: {exc}") from exc
    return records


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def locate_outputs(data_dir: Path) -> tuple[Path, Path, Path]:
    """Resolve the preparation module's documented output layout."""
    normalized = data_dir / "Data_normalized"
    reports = data_dir / "Data_reports"
    return normalized / "annotations" / "v1", normalized / "reviews", reports


def find_annotation(root: Path, live_id: str) -> Path:
    options = (root / f"{live_id}.json", root / live_id / "annotation.json")
    for path in options:
        if path.is_file():
            return path
    raise AssertionError(f"missing generated hybrid annotation for {live_id} in {root}")


def segment_statuses(review_path: Path, count: int, live_id: str) -> list[str]:
    """Get one explicit review status per transcript segment, fail closed."""
    rows = read_jsonl(review_path)
    reviews: Any = rows
    if isinstance(reviews, dict):
        statuses = [
            (reviews.get(str(index)) or {}).get("review_status")
            if isinstance(reviews.get(str(index)), dict)
            else reviews.get(str(index))
            for index in range(count)
        ]
    elif isinstance(reviews, list):
        ordered = sorted(reviews, key=lambda item: item.get("segment_idx", -1))
        require(len(ordered) == count, f"{live_id}: expected {count} review rows, got {len(ordered)}")
        require([row.get("segment_idx") for row in ordered] == list(range(count)),
                f"{live_id}: reviews do not cover every segment exactly once")
        statuses = [row.get("review_status") for row in ordered]
    else:
        raise AssertionError(f"{live_id}: missing explicit per-segment review table")
    require(len(statuses) == count, f"{live_id}: review count mismatch")
    for index, status in enumerate(statuses):
        require(status in VALID_STATUS_LABELS, f"{live_id}[{index}]: invalid status {status!r}")
    return statuses


def check_review_only(data_dir: Path) -> dict[str, int]:
    """Verify the quarantine preview's exact source parity and non-training gates."""
    processed = data_dir / "Data_processed"
    preview = data_dir / "Data_review_preview"
    manifest_path = preview / "review_only_manifest.json"
    manifest = read_json(manifest_path)
    require(manifest.get("review_only") is True, "preview manifest is not marked review_only")
    require(manifest.get("ready") is False and manifest.get("dataset_eligible") is False
            and manifest.get("training_eligible") is False,
            "preview manifest must explicitly block dataset/training eligibility")
    require(manifest.get("text_only_ready") is False, "preview must not claim text-only readiness")
    source_files = [*sorted((processed / "labels").glob("*.json")),
                    *sorted((processed / "transcripts").glob("*.jsonl"))]
    require(len(source_files) == 14, "expected seven source labels and seven transcripts")
    source_hashes = {path.relative_to(data_dir).as_posix(): sha256(path) for path in source_files}
    listed_sources = {item["path"]: item["sha256"] for item in manifest.get("sources", [])}
    require(all(listed_sources.get(path) == digest for path, digest in source_hashes.items()),
            "manifest source hashes do not match current legacy labels/transcripts")
    artifacts = {item["path"]: item["sha256"] for item in manifest.get("artifacts", [])}
    require(len(artifacts) == 21, f"manifest must list 21 review artifacts, found {len(artifacts)}")
    for relative, expected_hash in artifacts.items():
        artifact = preview / relative
        require(artifact.is_file(), f"manifest artifact missing: {relative}")
        require(sha256(artifact) == expected_hash, f"manifest artifact hash mismatch: {relative}")

    quarantine_map = manifest.get("quarantined_segment_indices")
    require(isinstance(quarantine_map, dict), "manifest quarantine map missing")
    errors_by_live: dict[str, set[int]] = {}
    for error in manifest.get("errors", []):
        if error.get("code") == "INVALID_TIMESTAMP":
            live_id = error.get("live_id")
            location = error.get("location", "")
            require(location.startswith("transcript/"), f"bad timestamp error location: {location}")
            errors_by_live.setdefault(live_id, set()).add(int(location.split("/", 1)[1]))
    require(set(quarantine_map) == set(EXPECTED_LIVES), "quarantine map must cover all seven lives")
    counts = {"segments": 0, "highlights": 0, "positive": 0, "unlabeled": 0,
              "negative": 0, "uncertain": 0, "quarantined": 0}
    listed_artifacts = set(artifacts)
    expected_artifacts: set[str] = set()

    for live_id in EXPECTED_LIVES:
        source_labels_path = processed / "labels" / f"{live_id}.json"
        source_transcript_path = processed / "transcripts" / f"{live_id}.jsonl"
        source = read_json(source_labels_path)
        source_transcript = read_jsonl(source_transcript_path)
        transcript_path = preview / "transcripts" / "v1" / f"{live_id}.jsonl"
        annotation_path = preview / "annotations" / "v1" / f"{live_id}.json"
        review_path = preview / "reviews" / f"{live_id}.jsonl"
        for path in (transcript_path, annotation_path, review_path):
            require(path.is_file(), f"{live_id}: missing preview artifact {path}")
            expected_artifacts.add(path.relative_to(preview).as_posix())
        transcript = read_jsonl(transcript_path)
        annotation = read_json(annotation_path)
        reviews = read_jsonl(review_path)
        require(len(transcript) == len(source_transcript), f"{live_id}: transcript segment count changed")
        require(len(reviews) == len(source_transcript), f"{live_id}: review coverage incomplete")
        bad_indices = errors_by_live.get(live_id, set())
        declared_quarantine = set(quarantine_map[live_id])
        require(declared_quarantine == bad_indices, f"{live_id}: quarantine differs from timestamp errors")
        require(set(annotation.get("quarantined_segment_indices", [])) == bad_indices,
                f"{live_id}: annotation quarantine differs from manifest")
        require(annotation.get("review_only") is True and annotation.get("dataset_eligible") is False,
                f"{live_id}: annotation lacks review-only/training block")
        require(annotation.get("segment_count") == len(source_transcript), f"{live_id}: segment_count mismatch")
        source_segments = source.get("segments", [])
        actual_segments = annotation.get("segments", [])
        require(len(actual_segments) == len(source_segments), f"{live_id}: annotation segment count mismatch")
        for kind in ("product", "highlight"):
            expected = [segment for segment in source_segments if segment.get("type") == kind]
            actual = [segment for segment in actual_segments if segment.get("type") == kind]
            require(len(actual) == len(expected), f"{live_id}: {kind} count differs from legacy labels")
            for old, new in zip(expected, actual):
                start, end = old["start"], old["end"]
                require(new.get("start_idx") == start and new.get("end_idx") == end,
                        f"{live_id}: {kind} legacy index range changed")
                for idx, field, sec_field in ((start, "start", "start_sec"), (end, "end", "end_sec")):
                    original_value = source_transcript[idx].get(field)
                    mapped = new.get(sec_field)
                    if idx in bad_indices or not isinstance(original_value, (int, float)) or not math.isfinite(original_value):
                        require(mapped is None, f"{live_id}: invalid source timestamp must be quarantined, not mapped")
                    else:
                        require(math.isclose(mapped, original_value, abs_tol=1e-6),
                                f"{live_id}: {kind} {sec_field} is not mapped from source index {idx}")
            counts["highlights"] += len(expected) if kind == "highlight" else 0

        expected_positive: set[int] = set()
        for segment in source_segments:
            if segment.get("type") == "highlight":
                expected_positive.update(range(segment["start"], segment["end"] + 1))
        for index, (output, original, review) in enumerate(zip(transcript, source_transcript, reviews)):
            require(output.get("segment_idx") == index and review.get("segment_idx") == index,
                    f"{live_id}[{index}]: non-contiguous segment indices")
            require(output.get("text") == original.get("text"), f"{live_id}[{index}]: transcript text changed")
            quarantined = index in bad_indices
            if quarantined:
                require(output.get("source_start") == original.get("start")
                        and output.get("source_end") == original.get("end"),
                        f"{live_id}[{index}]: quarantined source timestamp provenance changed")
                require(output.get("start") is None and output.get("end") is None,
                        f"{live_id}[{index}]: invalid timestamp must be nulled in downstream preview fields")
            else:
                require(output.get("start") == original.get("start") and output.get("end") == original.get("end"),
                        f"{live_id}[{index}]: source timestamps changed in preview")
            require(output.get("timestamp_quarantined") is quarantined,
                    f"{live_id}[{index}]: transcript quarantine marker mismatch")
            require(review.get("timestamp_quarantined") is quarantined,
                    f"{live_id}[{index}]: review quarantine marker mismatch")
            status = "positive" if index in expected_positive else "unlabeled"
            label = VALID_STATUS_LABELS[status]
            require(review.get("review_status") == status and review.get("label") == label,
                    f"{live_id}[{index}]: review label/status does not match source highlight coverage")
            require(review.get("live_id") == live_id and review.get("review_only") is True
                    and review.get("training_eligible") is False and review.get("dataset_eligible") is False,
                    f"{live_id}[{index}]: training eligibility is not blocked")
            require(review.get("source_hashes", {}).get(source_labels_path.relative_to(data_dir).as_posix())
                    == source_hashes[source_labels_path.relative_to(data_dir).as_posix()],
                    f"{live_id}[{index}]: label source hash mismatch")
            counts[status] += 1
            counts["quarantined"] += int(quarantined)
        counts["segments"] += len(source_transcript)
    require(listed_artifacts == expected_artifacts, "manifest artifact list differs from actual preview artifacts")
    for name, expected in EXPECTED_TOTALS.items():
        require(counts[name] == expected, f"{name}: expected {expected}, got {counts[name]}")
    require(counts["quarantined"] == sum(map(len, quarantine_map.values())),
            "quarantine count does not match manifest")
    return counts


def check(data_dir: Path) -> dict[str, int]:
    processed = data_dir / "Data_processed"
    label_dir, transcript_dir = processed / "labels", processed / "transcripts"
    before_hashes = {
        path.relative_to(processed).as_posix(): sha256(path)
        for directory in (label_dir, transcript_dir)
        for path in sorted(directory.glob("*")) if path.is_file()
    }
    require(len(before_hashes) == 14, "expected seven legacy labels and seven transcripts")
    annotation_root, review_root, report_dir = locate_outputs(data_dir)
    report_path = report_dir / "validation_report.json"
    if report_path.is_file():
        current_report = read_json(report_path)
        require(current_report.get("ready") is True,
                f"release rejected by validation report: {len(current_report.get('errors', []))} errors")
    counts = {"segments": 0, "highlights": 0, "positive": 0,
              "unlabeled": 0, "negative": 0, "uncertain": 0}

    for live_id in EXPECTED_LIVES:
        source_labels_path = label_dir / f"{live_id}.json"
        source_transcript_path = transcript_dir / f"{live_id}.jsonl"
        source = read_json(source_labels_path)
        transcript = read_jsonl(source_transcript_path)
        hybrid_path = find_annotation(annotation_root, live_id)
        hybrid = read_json(hybrid_path)
        require(hybrid.get("live_id") == live_id, f"{live_id}: wrong hybrid live_id")
        require(hybrid.get("index_base") == 0 and hybrid.get("index_end_inclusive") is True,
                f"{live_id}: index convention must be zero-based inclusive")
        require(hybrid.get("transcript_version"), f"{live_id}: transcript version missing")
        require(hybrid.get("annotation_version"), f"{live_id}: annotation version missing")

        source_segments = source.get("segments", [])
        hybrid_segments = hybrid.get("segments", [])
        require(len(hybrid_segments) == len(source_segments), f"{live_id}: hybrid lost or added source segments")
        by_type = {}
        for segment in hybrid_segments:
            by_type.setdefault(segment.get("type"), []).append(segment)
        for kind in ("product", "highlight"):
            expected = [segment for segment in source_segments if segment.get("type") == kind]
            actual = by_type.get(kind, [])
            require(len(actual) == len(expected), f"{live_id}: {kind} annotation count changed")
            for old, new in zip(expected, actual):
                start = old.get("start", old.get("start_idx"))
                end = old.get("end", old.get("end_idx"))
                require(new.get("start_idx") == start and new.get("end_idx") == end,
                        f"{live_id}: {kind} index range changed: {old} -> {new}")
                require(isinstance(start, int) and isinstance(end, int) and 0 <= start <= end < len(transcript),
                        f"{live_id}: invalid inclusive source range {start}:{end}")
                require(math.isclose(new.get("start_sec", float("nan")), transcript[start]["start"], abs_tol=1e-6),
                        f"{live_id}: incorrect mapped start timestamp")
                require(math.isclose(new.get("end_sec", float("nan")), transcript[end]["end"], abs_tol=1e-6),
                        f"{live_id}: incorrect mapped end timestamp")
            counts["highlights"] += len(expected) if kind == "highlight" else 0

        statuses = segment_statuses(review_root / f"{live_id}.jsonl", len(transcript), live_id)
        positives = {index for index, status in enumerate(statuses) if status == "positive"}
        expected_positive = set()
        for segment in source_segments:
            if segment.get("type") == "highlight":
                expected_positive.update(range(segment["start"], segment["end"] + 1))
        require(positives == expected_positive, f"{live_id}: positive review rows differ from legacy highlights")
        for status in statuses:
            counts[status] += 1
        counts["segments"] += len(transcript)

    for name, expected in EXPECTED_TOTALS.items():
        require(counts[name] == expected, f"{name}: expected {expected}, got {counts[name]}")

    expected_reports = ("data_inventory.csv", "dataset_manifest.json", "validation_report.json",
                        "validation_errors.csv", "validation_warnings.csv")
    for filename in expected_reports:
        require((report_dir / filename).is_file(), f"required report missing: {report_dir / filename}")
    with (report_dir / "data_inventory.csv").open(encoding="utf-8-sig", newline="") as stream:
        inventory = list(csv.DictReader(stream))
    require(len(inventory) == 7, f"inventory must have seven live rows, got {len(inventory)}")
    manifest = read_json(report_dir / "dataset_manifest.json")
    require(manifest, "dataset manifest must be a non-empty JSON object")
    report = read_json(report_dir / "validation_report.json")
    require(report, "validation report must be a non-empty JSON object")

    after_hashes = {
        path.relative_to(processed).as_posix(): sha256(path)
        for directory in (label_dir, transcript_dir)
        for path in sorted(directory.glob("*")) if path.is_file()
    }
    require(before_hashes == after_hashes, "legacy labels/transcripts changed during checking")
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--review-only", action="store_true",
                        help="check Data_review_preview parity and quarantine without requiring a release")
    args = parser.parse_args()
    try:
        counts = check_review_only(args.data_dir) if args.review_only else check(args.data_dir)
    except (AssertionError, OSError, KeyError, TypeError, ValueError) as exc:
        parser.exit(1, f"FAIL: {exc}\n")
    print("PASS: P0.1-P0.3 release acceptance checks")
    print(json.dumps(counts, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
