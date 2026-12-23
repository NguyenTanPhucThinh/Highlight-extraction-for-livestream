"""Read-only batch progress for human exports, never labels or certification.

Run: python -m training.src.data.review_progress --data-dir data
Every JSON file below Data_label_review is an export, including nested backups.
Snapshots are unioned only when identity/version and every overlapping decision
(including evidence and notes) agree. No filename or filesystem time wins.
An invalid export rejects the whole batch; no partial totals are published.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from training.src.data.prepare import strict_json
from training.src.data.review import digest, load_release, validate_decisions


EVALUATION_BLOCKERS = [
    "Manual adjudication and further training eligibility gates required",
    "Leakage-safe grouped train/validation/test split not established",
    "Independent held-out evaluation and evaluation protocol not verified",
    "Text review does not establish event-scoring eligibility",
]


def _summary(packet: dict, document: dict) -> dict:
    progress = validate_decisions(packet, document)
    counts = progress["counts"]
    two_class_blockers = []
    if not counts["positive"]:
        two_class_blockers.append("No human positives")
    if not counts["negative"]:
        two_class_blockers.append("No human negatives")
    review_blockers = []
    if progress["remaining"]:
        review_blockers.append("Missing human decisions")
    if counts["uncertain"]:
        review_blockers.append("Uncertain human decisions require adjudication")
    return {
        "live_id": packet["live_id"],
        "human_positive": counts["positive"],
        "human_negative": counts["negative"],
        "human_uncertain": counts["uncertain"],
        "human_missing": progress["remaining"],
        "human_hard_negative": counts["hard_negative"],
        "reviewed": progress["reviewed"],
        "total": progress["total"],
        "quarantined_excluded": progress["quarantined_excluded"],
        "review_complete": progress["review_complete"],
        "resolved_review_complete": progress["resolved_review_complete"],
        "two_class_available": not two_class_blockers,
        "review_blockers": review_blockers,
        "two_class_blockers": two_class_blockers,
        "evaluation_blockers": list(EVALUATION_BLOCKERS),
        "training_eligible": False,
        "event_scoring_eligible": False,
    }


def collect_progress(data_dir: Path) -> dict:
    """Verify release and all exports, then report deduplicated human evidence.

    Invalid JSON, stale provenance, differing identities/versions within a live,
    and any differing overlapping decision reject the entire batch. Compatible
    partial snapshots may contribute disjoint decisions; none is preferred.
    """
    data_dir = Path(data_dir).resolve()
    packets = load_release(data_dir)
    root = data_dir / "Data_label_review"
    if root.resolve() != root:
        raise ValueError("Redirected review directory")
    if root.exists() and not root.is_dir():
        raise ValueError("Review directory is not a directory")
    merged = {}
    files = []
    # Inspect directories too: do not silently skip a symlinked backup tree.
    for path in sorted(root.rglob("*")):
        if path.resolve() != path:
            raise ValueError(f"Redirected review path: {path.relative_to(root)}")
        if path.suffix.lower() != ".json" or not path.is_file():
            continue
        relative = path.relative_to(root).as_posix()
        try:
            raw = path.read_bytes()
            document = strict_json(raw.decode("utf-8-sig"))
            if not isinstance(document, dict):
                raise ValueError("Export must be a JSON object")
            live_id = document.get("live_id")
            if not isinstance(live_id, str) or live_id not in packets:
                raise ValueError("Unknown live")
            validate_decisions(packets[live_id], document)
            # Multi-reviewer holdout has its own adjudication ledger in final_test.
            # Never merge test decisions into the development snapshot.
            if relative.startswith('blind-test-v1/'):
                if live_id != 'live_003':
                    raise ValueError('Reserved blind test directory')
                continue
            if live_id not in merged:
                merged[live_id] = dict(document, decisions=[])
            target = merged[live_id]
            if any(target[key] != document[key] for key in ("reviewer", "annotation_version")):
                raise ValueError("Identity/version mixing within a live")
            decisions = {d["segment_idx"]: d for d in target["decisions"]}
            for decision in document["decisions"]:
                idx = decision["segment_idx"]
                if idx in decisions and decisions[idx] != decision:
                    raise ValueError(f"Conflicting decision at original index {idx}; manual adjudication required")
                decisions[idx] = decision
            target["decisions"] = [decisions[idx] for idx in sorted(decisions)]
            files.append({"path": relative, "sha256": digest(raw), "live_id": live_id})
        except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
            raise ValueError(f"Rejected export {relative}: {exc}") from exc

    lives = []
    for live_id, packet in sorted(packets.items()):
        if live_id in merged:
            document = merged[live_id]
        else:
            # Empty internal summary only; no synthetic decisions or export written.
            document = {key: packet[key] for key in (
                "review_version", "release_version", "live_id", "manifest_sha256", "source_hashes", "input_hashes")}
            document.update(reviewer="No export", annotation_version="No export", decisions=[])
        summary = _summary(packet, document)
        summary["export_count"] = sum(item["live_id"] == live_id for item in files)
        summary["reviewer"] = merged[live_id]["reviewer"] if live_id in merged else None
        summary["annotation_version"] = merged[live_id]["annotation_version"] if live_id in merged else None
        lives.append(summary)

    totals = {key: sum(live[key] for live in lives) for key in (
        "human_positive", "human_negative", "human_uncertain", "human_missing",
        "human_hard_negative", "reviewed", "total", "quarantined_excluded")}
    totals["review_complete"] = bool(lives) and all(live["review_complete"] for live in lives)
    totals["resolved_review_complete"] = bool(lives) and all(live["resolved_review_complete"] for live in lives)
    totals["two_class_blockers"] = [message for key, message in (
        ("human_positive", "No human positives"), ("human_negative", "No human negatives")) if not totals[key]]
    totals["two_class_available"] = not totals["two_class_blockers"]
    totals["review_blockers"] = sorted({message for live in lives for message in live["review_blockers"]})
    if not lives:
        totals["review_blockers"].append("No release lives")
    totals.update(evaluation_blockers=list(EVALUATION_BLOCKERS), training_eligible=False,
                  event_scoring_eligible=False)
    return {"lives": lives, "totals": totals, "exports": files, "export_count": len(files),
            "training_eligible": False, "event_scoring_eligible": False,
            "evaluation_blockers": list(EVALUATION_BLOCKERS)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args(argv)
    try:
        result = collect_progress(args.data_dir)
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
        print(json.dumps({"error": f"Review progress failed safely: {exc}", "training_eligible": False}))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
