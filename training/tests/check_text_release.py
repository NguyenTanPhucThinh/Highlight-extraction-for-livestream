"""Independent acceptance checker for the restricted Stage 1B text-only release.

Builds expected membership from immutable Data_processed sources and validates
Data_text_release/v1 without importing the writer/preparation implementation.
Read-only; does not derive training eligibility.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
from typing import Any

LIVES = tuple(f"live_{n:03d}" for n in range(1, 8))
EXPECTED = {"total": 1454, "valid": 1370, "quarantine": 84,
            "intervals": 86, "positive": 169, "unlabeled": 1285}


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def json_read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def jsonl(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8-sig").splitlines() if line.strip()]


def require(ok: bool, message: str) -> None:
    if not ok:
        raise AssertionError(message)


def source_partition(data: Path) -> tuple[dict[str, dict[int, str]], dict[str, str]]:
    """Compute good/quarantined indices solely from originals and annotation boundaries."""
    partitions: dict[str, dict[int, str]] = {}
    hashes: dict[str, str] = {}
    for live in LIVES:
        tp = data / "Data_processed/transcripts" / f"{live}.jsonl"
        lp = data / "Data_processed/labels" / f"{live}.json"
        rows, labels = jsonl(tp), json_read(lp)
        hashes[tp.relative_to(data).as_posix()] = digest(tp)
        hashes[lp.relative_to(data).as_posix()] = digest(lp)
        boundaries: set[int] = set()
        positives: set[int] = set()
        for seg in labels.get("segments", []):
            a, b = seg.get("start", seg.get("start_idx")), seg.get("end", seg.get("end_idx"))
            require(type(a) is int and type(b) is int and 0 <= a <= b < len(rows),
                    f"{live}: invalid source annotation interval")
            boundaries.update((a, b))
            if seg.get("type") == "highlight":
                positives.update(range(a, b + 1))
        status: dict[int, str] = {}
        for i, row in enumerate(rows):
            a, b = row.get("start"), row.get("end")
            valid = (type(a) in (int, float) and type(b) in (int, float)
                     and math.isfinite(a) and math.isfinite(b) and a >= 0 and b >= 0
                     and (i in positives or i in boundaries or i not in boundaries))
            if type(a) in (int, float) and type(b) in (int, float) and math.isfinite(a) and math.isfinite(b):
                valid = valid and b > a
            else:
                valid = False
            status[i] = "valid" if valid else "quarantine"
        partitions[live] = status
    return partitions, hashes


def find_file(root: Path, live: str, suffix: str) -> Path:
    options = (root / f"{live}{suffix}", root / live / f"{suffix.lstrip('.')}")
    for path in options:
        if path.is_file():
            return path
    raise AssertionError(f"missing {live}{suffix} under {root}")


def check(data_dir: Path) -> dict[str, int]:
    data = data_dir.resolve()
    root = data / "Data_text_release/v1"
    partitions, source_hashes = source_partition(data)
    manifest_path = root / "dataset_manifest.json"
    require(manifest_path.is_file(), f"missing manifest: {manifest_path}")
    manifest = json_read(manifest_path)
    require(manifest.get("purpose") == "Text-only source release for annotation review; not supervised training",
            "manifest purpose is not the restricted text-only release")
    require(manifest.get("review_only") is True and manifest.get("text_only_review_ready") is True
            and manifest.get("training_eligible") is False and manifest.get("dataset_eligible") is False
            and manifest.get("event_scoring_eligible") is False and manifest.get("strict_pipeline_ready") is False,
            "manifest must block training/dataset/event use and permit review-only text release")
    require(manifest.get("usable_segments") == EXPECTED["valid"]
            and manifest.get("quarantined_segments") == EXPECTED["quarantine"],
            "manifest usable/quarantine totals differ from specification")
    listed = {item["path"]: item["sha256"] for item in manifest.get("sources", [])}
    require(all(listed.get(path) == value for path, value in source_hashes.items()),
            "manifest source hashes differ from originals")
    require(manifest.get("source_parity_verified") is True, "source parity not declared")
    require(manifest.get("context_policy") == "Never cross live, excluded index, or positive time gap; group by context_run_id",
            "context run policy absent or changed")
    records_by_live: dict[str, dict[str, list[dict[str, Any]]]] = {}
    counts = {"total": 0, "valid": 0, "quarantine": 0, "intervals": 0,
             "positive": 0, "unlabeled": 0}
    artifacts = manifest.get("artifacts", [])
    artifact_hashes = {item["path"]: item["sha256"] for item in artifacts}
    require(len(artifact_hashes) == len(artifacts), "duplicate artifact path in manifest")
    for rel, expected_hash in artifact_hashes.items():
        path = root / rel
        require(path.is_file() and digest(path) == expected_hash, f"missing or corrupt artifact: {rel}")
    quarantine_rows = jsonl(root / "quarantine.jsonl")
    require(len(quarantine_rows) == EXPECTED["quarantine"], "quarantine row count mismatch")
    quarantine_by_live = {live: [row for row in quarantine_rows if row.get("live_id") == live] for live in LIVES}
    positives_by_live: dict[str, set[int]] = {}
    labels_by_live: dict[str, Any] = {}
    for live in LIVES:
        labels = json_read(data / "Data_processed/labels" / f"{live}.json")
        labels_by_live[live] = labels
        positives_by_live[live] = {idx for seg in labels.get("segments", []) if seg.get("type") == "highlight"
                                   for idx in range(seg.get("start", seg.get("start_idx")),
                                                    seg.get("end", seg.get("end_idx")) + 1)}
    for live in LIVES:
        source_hashes_for_live = {f"Data_processed/labels/{live}.json": source_hashes[f"Data_processed/labels/{live}.json"],
                                  f"Data_processed/transcripts/{live}.jsonl": source_hashes[f"Data_processed/transcripts/{live}.jsonl"]}
        records_by_live[live] = {}
        records_by_live[live]["valid"] = jsonl(root / "transcripts" / f"{live}.jsonl")
        records_by_live[live]["quarantine"] = quarantine_by_live[live]
        review_rows = jsonl(root / "reviews" / f"{live}.jsonl")
        require(len(review_rows) == len(records_by_live[live]["valid"]) + len(quarantine_by_live[live]),
                f"{live}: review coverage mismatch")
        reviews = {r.get("segment_idx"): r for r in review_rows}
        original = jsonl(data / "Data_processed/transcripts" / f"{live}.jsonl")
        observed: dict[int, str] = {}
        for partition, rows in records_by_live[live].items():
            for row in rows:
                idx = row.get("segment_idx", row.get("index"))
                require(type(idx) is int and idx not in observed, f"{live}: duplicate/invalid segment index")
                observed[idx] = partition
                require(idx in partitions[live], f"{live}: unexpected source index {idx}")
                require(partitions[live][idx] == partition, f"{live}[{idx}]: wrong partition")
                src = original[idx]
                require(row.get("live_id") == live and row.get("text") == src.get("text"),
                        f"{live}[{idx}]: source identity/text changed")
                if partition == "valid":
                    require(row.get("start") == src.get("start") and row.get("end") == src.get("end"),
                            f"{live}[{idx}]: original timestamp altered")
                else:
                    require(row.get("source_start") == src.get("start") and row.get("source_end") == src.get("end")
                            and row.get("start") is None and row.get("end") is None,
                            f"{live}[{idx}]: quarantine source timestamp provenance altered")
                require(row.get("training_eligible") is False and row.get("dataset_eligible") is False
                        and row.get("review_only") is True and row.get("event_scoring_eligible") is False,
                        f"{live}[{idx}]: eligibility gate missing")
                require(row.get("source_hashes") == source_hashes_for_live,
                        f"{live}[{idx}]: row source hash mismatch")
                expected_status = "positive" if idx in positives_by_live[live] else "unlabeled"
                if partition == "valid":
                    review = reviews.get(idx)
                    require(review is not None and review.get("review_status") == expected_status,
                            f"{live}[{idx}]: review status differs from source annotation")
                    require(review.get("label") == (1 if expected_status == "positive" else -1),
                            f"{live}[{idx}]: invalid review label")
                    require(review.get("context_run_id") == row.get("context_run_id"),
                            f"{live}[{idx}]: transcript/review context run mismatch")
                else:
                    require(row.get("context_run_id") is None and row.get("quarantine_reason") == "invalid_segment_duration",
                            f"{live}[{idx}]: quarantine context/reason mismatch")
                require(expected_status != "negative", "negative label is forbidden")
                counts[expected_status] += 1
                counts[partition] += 1
                counts["total"] += 1
        require(set(observed) == set(partitions[live]), f"{live}: source indices missing or added")
        labels = labels_by_live[live]
        annotation = json_read(root / "annotations" / f"{live}.json")
        actual_intervals = annotation.get("segments", [])
        expected_intervals = labels.get("segments", [])
        require(len(actual_intervals) == len(expected_intervals), f"{live}: source interval count changed")
        for actual, expected_interval in zip(actual_intervals, expected_intervals):
            require(actual.get("type") == expected_interval.get("type")
                    and actual.get("start_idx") == expected_interval.get("start", expected_interval.get("start_idx"))
                    and actual.get("end_idx") == expected_interval.get("end", expected_interval.get("end_idx")),
                    f"{live}: source interval/index boundaries changed")
        counts["intervals"] += sum(item.get("type") == "highlight" for item in actual_intervals)
        valid_records = records_by_live[live]["valid"]
        all_records = {r["segment_idx"]: r for r in valid_records + quarantine_by_live[live]}
        ordered_indices = sorted(i for i in all_records if partitions[live][i] == 'valid')
        seen_runs = set()
        previous = None
        for idx in ordered_indices:
            row = all_records[idx]
            run = row.get('context_run_id')
            if (previous is None or idx != previous['segment_idx'] + 1
                    or row['start'] > previous['end']):
                require(run not in seen_runs, f'{live}[{idx}]: run reused across gap')
                seen_runs.add(run)
            else:
                require(run == previous['context_run_id'], f'{live}[{idx}]: unexpected run break')
            previous = row
        for idx, row in all_records.items():
            if partitions[live][idx] == "quarantine":
                require(row.get("context_run_id") is None, f"{live}[{idx}]: quarantine leaks context run")
            else:
                require(isinstance(row.get("context_run_id"), str) and row["context_run_id"].startswith(live + ":"),
                        f"{live}[{idx}]: invalid context run id")
    for field, expected in EXPECTED.items():
        require(counts[field] == expected, f"{field}: expected {expected}, got {counts[field]}")
    for live, expected in {'live_001': 65, 'live_005': 1, 'live_006': 18}.items():
        require(sum(v == 'quarantine' for v in partitions[live].values()) == expected,
                f'{live}: expected exactly {expected} quarantined rows')
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    try:
        counts = check(args.data_dir)
    except (AssertionError, OSError, KeyError, TypeError, ValueError) as exc:
        parser.exit(1, f"FAIL: {exc}\n")
    print("PASS: independent Stage 1B text-only release validation")
    print(json.dumps(counts, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
