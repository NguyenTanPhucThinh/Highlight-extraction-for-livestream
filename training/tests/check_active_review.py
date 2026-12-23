"""Read-only Stage 2C acceptance checks for active-review CLI output.

Run this checker from the repository root after the Worker CLI is built:

    python training/tests/check_active_review.py

It invokes the Worker with the current Python interpreter and standard library only.

The checker invokes the CLI in an isolated temporary copy for perturbation tests.
It never writes to the real data tree.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import shutil

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
TEST_LIVE = "live_003"
VALIDATION_LIVE = "live_004"
LIMIT = 25
CLI = [sys.executable, "-m", "training.src.data.active_review"]


def require(ok: bool, message: str) -> None:
    if not ok:
        raise AssertionError(message)


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def make_fixture_export(packet: dict, flip: bool = False) -> dict:
    """Build a valid synthetic human export for an isolated held-out packet."""
    rows = {row["segment_idx"]: row for row in packet["rows"]}
    decisions = []
    for idx in sorted(rows):
        if not any(s.get("type") == "product" for s in rows[idx].get("intervals", [])):
            continue
        positive = bool(rows[idx].get("legacy_positive"))
        if flip:
            positive = not positive
        label = "positive" if positive else "negative"
        decisions.append({"segment_idx": idx, "decision": label, "notes": "synthetic isolated acceptance fixture",
                          "evidence": "synthetic test evidence", "hard_negative": False})
    document = {key: packet[key] for key in (
        "review_version", "release_version", "live_id", "manifest_sha256", "source_hashes", "input_hashes")}
    document.update(reviewer="Acceptance Fixture", annotation_version="acceptance-v1", decisions=decisions)
    from training.src.data.review import validate_decisions
    progress = validate_decisions(packet, document)
    require(progress["reviewed"] == len(decisions), f"{packet['live_id']}: fixture decision count mismatch")
    require(progress["remaining"] == progress["total"] - len(decisions),
            f"{packet['live_id']}: fixture remaining count mismatch")
    return document


def run(data_dir: Path) -> dict:
    result = subprocess.run(CLI + ["--data-dir", str(data_dir), "--test-live", TEST_LIVE,
                                   "--validation-live", VALIDATION_LIVE, "--limit", str(LIMIT)],
                           cwd=ROOT, capture_output=True, text=True, check=False)
    require(result.returncode == 0, f"active-review CLI failed ({result.returncode}): {result.stderr}")
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise AssertionError(f"CLI stdout must be one JSON object: {result.stdout!r}") from exc


def source_expectations(data_dir: Path) -> tuple[set[str], int, int]:
    """Derive fit lives and labels only from human exports, not generated scores."""
    train_lives: set[str] = set()
    positives = negatives = 0
    review_root = data_dir / "Data_label_review"
    merged: dict[str, dict[int, dict]] = {}
    for path in sorted(review_root.rglob("*.json")):
        document = json.loads(path.read_text(encoding="utf-8"))
        live_id = document.get("live_id")
        if not isinstance(live_id, str):
            continue
        decisions = merged.setdefault(live_id, {})
        for decision in document.get("decisions", []):
            idx = decision["segment_idx"]
            require(idx not in decisions or decisions[idx] == decision,
                    f"conflicting human exports for {live_id}[{idx}]")
            decisions[idx] = decision
    expected_train_lives = {f"live_{n:03d}" for n in range(1, 8)} - {TEST_LIVE, VALIDATION_LIVE}
    for live_id, decisions in merged.items():
        if live_id not in expected_train_lives:
            continue
        transcript_path = data_dir / "Data_text_release" / "v1" / "transcripts" / f"{live_id}.jsonl"
        transcripts = {row["segment_idx"] for row in jsonl(transcript_path)}
        excluded = set()
        annotation = data_dir / "Data_text_release" / "v1" / "annotations" / f"{live_id}.json"
        if annotation.is_file():
            excluded = set(json.loads(annotation.read_text(encoding="utf-8")).get(
                "quarantined_segment_indices", []))
        usable = [d for idx, d in decisions.items()
                  if idx in transcripts and idx not in excluded
                  and d.get("decision") in {"positive", "negative"}]
        if usable:
            train_lives.add(live_id)
            positives += sum(d["decision"] == "positive" for d in usable)
            negatives += sum(d["decision"] == "negative" for d in usable)
    return train_lives, positives, negatives


def check_result(result: dict, data_dir: Path) -> None:
    required = {"test_live", "validation_live", "train_lives", "positive_count",
                "negative_count", "candidate_count", "queue", "training_eligible"}
    require(required <= set(result), f"missing CLI fields: {required - set(result)}")
    train_lives, positives, negatives = source_expectations(data_dir)
    require(result["test_live"] == TEST_LIVE, "wrong blind test live")
    require(result["validation_live"] == VALIDATION_LIVE, "wrong validation live")
    reported_lives = result["train_lives"]
    expected_train_lives = sorted({f"live_{n:03d}" for n in range(1, 8)} - {TEST_LIVE, VALIDATION_LIVE})
    require(reported_lives == expected_train_lives,
            f"expected five split-eligible lives, got {reported_lives}")
    require(set(reported_lives) == set(expected_train_lives) and len(reported_lives) == len(expected_train_lives),
            f"training lives differ from eligible human exports: expected {sorted(train_lives)}, got {reported_lives}")
    require(TEST_LIVE not in reported_lives and VALIDATION_LIVE not in reported_lives,
            "test/validation live leaked into fitting lives")
    require(result["positive_count"] == positives and result["negative_count"] == negatives,
            "fit label counts do not match non-quarantined human review rows")
    require(result["training_eligible"] is False, "review queue must not claim training eligibility")
    queue = result["queue"]
    require(isinstance(queue, list) and len(queue) <= LIMIT, "queue exceeds requested limit")
    require(isinstance(result["candidate_count"], int) and result["candidate_count"] >= len(queue),
            "candidate_count must be the full eligible pool and at least as large as the limited queue")
    keys: set[tuple[str, int]] = set()
    for item in queue:
        require(set(item) == {"live_id", "segment_idx", "score"}, f"bad queue item: {item}")
        key = (item["live_id"], item["segment_idx"])
        require(key not in keys, f"duplicate candidate: {key}")
        keys.add(key)
        require(isinstance(item["live_id"], str), f"invalid live id in queue: {key}")
        require(item["live_id"] not in {TEST_LIVE, VALIDATION_LIVE},
                f"held-out segment in queue: {key}")
        require(isinstance(item["segment_idx"], int) and item["segment_idx"] >= 0,
                f"invalid segment index: {key}")
        require(isinstance(item["score"], (int, float)) and not isinstance(item["score"], bool)
                and 0 <= item["score"] <= 1, f"invalid uncertainty score: {item}")

    # Never offer already human-reviewed or timestamp-quarantined rows.
    for live_id, idx in keys:
        transcript_indices = {row["segment_idx"] for row in jsonl(
            data_dir / "Data_text_release" / "v1" / "transcripts" / f"{live_id}.jsonl")}
        require(idx in transcript_indices, f"queue index outside transcript: {(live_id, idx)}")
        exports = [json.loads(p.read_text(encoding="utf-8")) for p in
                   (data_dir / "Data_label_review").rglob("*.json")]
        require(not any(e.get("live_id") == live_id and any(d.get("segment_idx") == idx
                    for d in e.get("decisions", [])) for e in exports),
                f"reviewed segment offered: {(live_id, idx)}")
        annotation = data_dir / "Data_text_release" / "v1" / "annotations" / f"{live_id}.json"
        if annotation.is_file():
            quarantined = set(json.loads(annotation.read_text(encoding="utf-8")).get(
                "quarantined_segment_indices", []))
            require(idx not in quarantined, f"quarantined segment offered: {(live_id, idx)}")


def copy_fixture_inputs(source: Path, destination: Path) -> None:
    """Copy only release artifacts and JSON human exports, never the full data tree."""
    destination.mkdir(parents=True)
    shutil.copytree(source / "Data_text_release" / "v1", destination / "Data_text_release" / "v1")
    review_source = source / "Data_label_review"
    review_target = destination / "Data_label_review"
    review_target.mkdir()
    for path in review_source.rglob("*.json"):
        target = review_target / path.relative_to(review_source)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)


def install_heldout_exports(data_dir: Path, packets: dict, flip: bool = False) -> None:
    root = data_dir / "Data_label_review" / "acceptance-fixtures"
    root.mkdir(parents=True, exist_ok=True)
    for live_id in (TEST_LIVE, VALIDATION_LIVE):
        packet = packets[live_id]
        document = make_fixture_export(packet, flip=flip)
        from training.src.data.review import validate_decisions
        progress = validate_decisions(packet, document)
        require(progress["reviewed"] == len(document["decisions"]), f"{live_id}: invalid fixture count")
        (root / f"{live_id}.json").write_text(
            json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def check() -> None:
    require(DATA.is_dir(), f"missing data directory: {DATA}")
    watched = [p for base in (DATA / "Data_text_release", DATA / "Data_label_review")
               for p in base.rglob("*") if p.is_file()]
    from training.src.data.review import load_release
    packets = load_release(DATA)
    require({TEST_LIVE, VALIDATION_LIVE} <= set(packets), "release lacks held-out packets")
    for live_id in (TEST_LIVE, VALIDATION_LIVE):
        fixture = make_fixture_export(packets[live_id])
        require(fixture["live_id"] == live_id and len(fixture["decisions"]) > 0,
                f"{live_id}: failed to create non-empty synthetic fixture")
        from training.src.data.review import validate_decisions
        counts = validate_decisions(packets[live_id], fixture)
        require(counts["reviewed"] == len(fixture["decisions"]),
                f"{live_id}: fixture validation count mismatch")
    before = {p.relative_to(DATA).as_posix(): digest(p) for p in watched}
    baseline = run(DATA)
    check_result(baseline, DATA)
    require(run(DATA) == baseline, "repeated run is not reproducible")

    # Synthesize valid test and validation exports from verified release packets;
    # compare output against copies with valid but changed held-out labels.
    with tempfile.TemporaryDirectory(prefix="active-review-acceptance-") as temp:
        base_copy = Path(temp) / "baseline-data"
        changed_copy = Path(temp) / "changed-data"
        copy_fixture_inputs(DATA, base_copy)
        copy_fixture_inputs(DATA, changed_copy)
        install_heldout_exports(base_copy, packets, flip=False)
        install_heldout_exports(changed_copy, packets, flip=True)
        baseline_with_fixtures = run(base_copy)
        changed = run(changed_copy)
        check_result(baseline_with_fixtures, base_copy)
        require(changed["train_lives"] == baseline_with_fixtures["train_lives"]
                and changed["positive_count"] == baseline_with_fixtures["positive_count"]
                and changed["negative_count"] == baseline_with_fixtures["negative_count"]
                and changed["candidate_count"] == baseline_with_fixtures["candidate_count"]
                and changed["queue"] == baseline_with_fixtures["queue"],
                "changed valid test/validation exports affected fitting or candidate selection")

    after = {p.relative_to(DATA).as_posix(): digest(p) for p in watched}
    require(before == after, "acceptance check changed real processed/review input files")


def main() -> int:
    try:
        check()
    except (AssertionError, OSError, KeyError, TypeError, ValueError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    print("PASS: Stage 2C active-review acceptance checks (read-only)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
