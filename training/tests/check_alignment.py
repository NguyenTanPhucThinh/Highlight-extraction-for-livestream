"""Independent, read-only acceptance audit for live001-audio-v3 artifacts.

Run: ``python -m training.tests.check_alignment --data-dir data --ffprobe <path>``.
No source, preview, media, or candidate artifact is modified.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
import subprocess
from typing import Any

LIVE_ID = "live_001"
EXPECTED_BAD = {19, 22, 23, 25, 27, *range(30, 37), *range(38, 80), 97,
                *range(166, 172), *range(174, 177), 201}
WINDOWS = {0: (190.0, 235.0), 1: (340.0, 405.0),
           2: (1095.0, 1145.0), 3: (1370.0, 1445.0)}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def json_read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def jsonl_read(path: Path) -> list[dict[str, Any]]:
    rows = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        if line.strip():
            value = json.loads(line)
            if not isinstance(value, dict):
                raise AssertionError(f"{path}:{line_number}: expected object")
            rows.append(value)
    return rows


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def interval(row: dict[str, Any]) -> tuple[float, float] | None:
    start, end = row.get("start"), row.get("end")
    if (type(start) not in (int, float) or type(end) not in (int, float)
            or not math.isfinite(start) or not math.isfinite(end) or start < 0 or start >= end):
        return None
    return float(start), float(end)


def probe_media(video: Path, ffprobe: str) -> dict[str, float]:
    result = subprocess.run([ffprobe, "-v", "error", "-show_format", "-show_streams",
                             "-of", "json", str(video)], capture_output=True, text=True,
                            encoding="utf-8", check=True, timeout=120)
    data = json.loads(result.stdout)
    audio = [s for s in data["streams"] if s.get("codec_type") == "audio"]
    video_stream = [s for s in data["streams"] if s.get("codec_type") == "video"]
    require(bool(audio) and bool(video_stream), "source MP4 must contain audio and video")
    return {"format_duration": float(data["format"]["duration"]),
            "audio_duration": float(audio[0]["duration"]),
            "video_duration": float(video_stream[0]["duration"])}


def check(data_dir: Path, ffprobe: str, audit_path: Path | None = None,
          version: str = "v3") -> dict[str, Any]:
    root = data_dir.resolve()
    require(version in {"v3", "v4"}, f"unsupported alignment version: {version}")
    base = root / "Data_alignment" / f"live001-audio-{version}"
    source_transcript_path = root / "Data_processed/transcripts/live_001.jsonl"
    labels_path = root / "Data_processed/labels/live_001.json"
    video_path = root / "Data_raw/live_001/video.mp4"
    preview_annotation_path = root / "Data_review_preview/annotations/v1/live_001.json"
    candidate_path = base / "live_001.transcript_candidate.jsonl"
    manifest_path = base / "alignment_manifest.json"
    asr_path = base / "asr_evidence.json"
    source_hashes = {"Data_processed/transcripts/live_001.jsonl": sha256(source_transcript_path),
                     "Data_processed/labels/live_001.json": sha256(labels_path),
                     "Data_raw/live_001/video.mp4": sha256(video_path)}
    source = jsonl_read(source_transcript_path)
    candidate = jsonl_read(candidate_path)
    labels = json_read(labels_path)
    preview = json_read(preview_annotation_path)
    manifest = json_read(manifest_path)
    asr = json_read(asr_path)
    require(len(source) == len(candidate) == 330, "source and candidate must each contain 330 rows")
    bad = {i for i, row in enumerate(source) if interval(row) is None}
    require(bad == EXPECTED_BAD, f"source invalid-index set changed: {sorted(bad ^ EXPECTED_BAD)}")

    require(manifest.get("live_id") == LIVE_ID, "manifest live_id mismatch")
    require(manifest.get("source_hashes") == source_hashes,
            "manifest must match current transcript, labels, and raw media hashes")
    require(manifest.get("candidate_sha256") == sha256(candidate_path), "candidate hash mismatch")
    require(manifest.get("evidence_sha256") == sha256(asr_path), "ASR evidence hash mismatch")
    require(manifest.get("transcript_candidate_version") == f"live001-audio-{version}", "wrong candidate version")
    if version == "v4":
        v3_base = root / "Data_alignment" / "live001-audio-v3"
        v3_manifest = json_read(v3_base / "alignment_manifest.json")
        require(manifest.get("v3_manifest_sha256") == sha256(v3_base / "alignment_manifest.json"),
                "v4 manifest does not bind to the immutable v3 manifest hash")
        require(manifest.get("reused_v3_assets") == {
            **{f"audio/window_{n}.wav": sha256(v3_base / f"audio/window_{n}.wav") for n in WINDOWS},
            **{f"v3_window_{n}_evidence.json": sha256(v3_base / f"window_{n}_evidence.json") for n in WINDOWS},
        }, "v4 reused-v3 asset hashes mismatch")
        require(v3_manifest.get("candidate_sha256") == sha256(v3_base / "live_001.transcript_candidate.jsonl"),
                "underlying v3 candidate hash mismatch")
    require(manifest.get("training_eligible") is False and manifest.get("dataset_eligible") is False,
            "alignment candidate must remain ineligible for training and dataset publication")
    require(manifest.get("canonical_clock_verified") is not True
            and manifest.get("clock_comparison", {}).get("canonical_clock_verified") is False,
            "candidate must not claim an unverified canonical clock")
    require(manifest.get("unresolved_count") == len(bad), "unresolved count should cover all source-invalid rows")

    decisions = {item.get("segment_idx"): item for item in manifest.get("decisions", [])}
    require(set(decisions) == bad, "manifest decisions must account for every and only invalid source index")
    unchanged = restored = quarantined = 0
    for index, (old, new) in enumerate(zip(source, candidate)):
        require(new.get("segment_idx") == index, f"candidate segment index/order changed at {index}")
        require(new.get("text") == old.get("text"), f"candidate text changed at index {index}")
        if index not in bad:
            require(new.get("start") == old.get("start") and new.get("end") == old.get("end"),
                    f"valid source timestamps changed at index {index}")
            require(new.get("timestamp_quarantined") is not True,
                    f"valid source row unexpectedly quarantined at {index}")
            unchanged += 1
        else:
            decision = decisions[index]
            require(decision.get("status") == "unresolved", f"invalid index {index} lacks conservative unresolved decision")
            require(new.get("timestamp_quarantined") is True,
                    f"invalid source index {index} missing explicit quarantine marker")
            require(new.get("start") is None and new.get("end") is None,
                    f"invalid source index {index} must have explicit null candidate timestamps")
            require(new.get("source_start") == old.get("start") and new.get("source_end") == old.get("end"),
                    f"invalid index {index} source clock provenance changed")
            require(new.get("canonical_video_time_eligible") is False,
                    f"invalid index {index} must not be canonical-video eligible")
            quarantined += 1
        if interval(new) is not None:
            restored += int(index in bad)
            previous_valid = next((interval(candidate[j]) for j in range(index - 1, -1, -1)
                                   if interval(candidate[j]) is not None), None)
            if previous_valid is not None:
                require(new["start"] >= previous_valid[0] and new["end"] >= previous_valid[1],
                        f"candidate time order regresses at index {index}")

    # Source label interval ordering and boundaries must be retained verbatim in
    # the review preview; this audit does not rewrite annotations or infer endpoints.
    original_segments = labels.get("segments", [])
    hybrid_segments = preview.get("segments", [])
    require(len(original_segments) == len(hybrid_segments), "preview annotation segment count mismatch")
    for old, new in zip(original_segments, hybrid_segments):
        require(new.get("type") == old.get("type") and new.get("start_idx") == old.get("start")
                and new.get("end_idx") == old.get("end"), "source annotation boundary/order changed")
    require(preview.get("review_only") is True and preview.get("dataset_eligible") is False,
            "review preview must remain explicitly review-only and ineligible")

    # Check hashes of generated audio assets against evidence; require actual
    # extracted window interval coverage rather than trusting manifest counts.
    windows_covered = {}
    for window_id, (lo, hi) in WINDOWS.items():
        evidence_path = base / f"window_{window_id}_evidence.json"
        audio_path = base / "audio" / f"window_{window_id}.wav"
        evidence = json_read(evidence_path)
        require(evidence.get("window_id") == window_id and evidence.get("start") == lo
                and evidence.get("end") == hi, f"window {window_id}: evidence bounds mismatch")
        audio_hash = sha256(audio_path)
        require(evidence.get("audio_sha256") == audio_hash,
                f"window {window_id}: actual audio hash differs from evidence")
        if version == "v4":
            require(evidence.get("clock_comparisons") and len(evidence["clock_comparisons"]) == 2,
                    f"window {window_id}: v4 requires paired PTS and sample evidence links")
            linked = {link.get("clock") for link in evidence["clock_comparisons"]}
            require(linked == {"source_pts", "decoded_samples"},
                    f"window {window_id}: v4 clock pair missing one clock")
            for link in evidence["clock_comparisons"]:
                linked_audio = root / "Data_alignment" / "live001-audio-v4" / link["audio_path"]
                linked_evidence = root / "Data_alignment" / "live001-audio-v4" / link["evidence_path"]
                linked_comparison = root / "Data_alignment" / "live001-audio-v4" / link["comparison_path"]
                require(link.get("bounds") == [lo, hi], f"window {window_id}: linked bounds mismatch")
                require(sha256(linked_audio) == link.get("audio_sha256"),
                        f"window {window_id}: linked audio hash mismatch for {link.get('clock')}")
                require(sha256(linked_evidence) == link.get("evidence_sha256"),
                        f"window {window_id}: linked ASR evidence hash mismatch for {link.get('clock')}")
                require(sha256(linked_comparison) == link.get("comparison_sha256"),
                        f"window {window_id}: linked comparison hash mismatch for {link.get('clock')}")
                linked_asr = json_read(linked_evidence)
                require(linked_asr.get("asr_success") is True and linked_asr.get("words"),
                        f"window {window_id}: linked {link.get('clock')} ASR lacks real words")
                with __import__("wave").open(str(linked_audio), "rb") as wav:
                    require(wav.getframerate() == 16000 and wav.getnchannels() == 1
                            and abs(wav.getnframes() / 16000 - (hi - lo)) <= 0.05,
                            f"window {window_id}: linked {link.get('clock')} WAV duration/format mismatch")
            comparison_path = root / "Data_alignment/live001-audio-v4" / evidence["clock_comparisons"][0]["comparison_path"]
            paired_result = json_read(comparison_path)
            require(paired_result.get("diagnostic_only") is True
                    and paired_result.get("canonical_clock_verified") is False,
                    f"window {window_id}: paired comparison must remain diagnostic-only")
        require(evidence.get("asr_success") is True, f"window {window_id}: ASR not successful")
        # Both source-clock and decoded-sample-clock hypotheses are compared at
        # every actual window. Evidence must explicitly record both, not merely
        # report a hard-coded number of comparisons in the release manifest.
        comparison = evidence.get("clock_comparisons", evidence.get("clock_hypotheses", []))
        hypotheses = {item.get("clock") for item in comparison if isinstance(item, dict)}
        require({"source_pts", "decoded_samples"} <= hypotheses,
                f"window {window_id}: missing actual source-PTS or decoded-samples hypothesis coverage")
        spans = [(float(s["start"]), float(s["end"])) for s in evidence.get("segments", [])
                 if type(s.get("start")) in (int, float) and type(s.get("end")) in (int, float)
                 and math.isfinite(s["start"]) and math.isfinite(s["end"]) and s["start"] < s["end"]]
        windows_covered[window_id] = {"bounds": [lo, hi], "valid_asr_spans": len(spans),
                                      "clock_hypotheses": sorted(hypotheses)}
        # A diagnostic overlap is required for every damaged source region whose
        # source interval intersects this window; absence is a coverage failure.
        relevant = {i for i in bad if type(source[i].get("start")) in (int, float)
                    and type(source[i].get("end")) in (int, float)
                    and source[i]["start"] < hi and source[i]["end"] > lo}
        covered = any(max(a, lo) < min(b, hi) for a, b in spans)
        if relevant:
            require(covered, f"window {window_id}: no valid ASR evidence span covers invalid-source window region")

    anchor_hypotheses = manifest.get("diagnostic_anchor_hypotheses", [])
    if version == "v3":
        require(len(anchor_hypotheses) == 36, f"expected 36 declared clock comparisons, got {len(anchor_hypotheses)}")
        require(len(manifest.get("anchor_evidence", [])) == 4, "expected evidence entries for all four windows")
        both_fields = all(isinstance(item.get("asr_decoded_start"), (int, float))
                          and isinstance(item.get("asr_pts_start"), (int, float)) for item in anchor_hypotheses)
        require(both_fields, "36 comparisons do not each include decoded and PTS clock values")
        cmp_windows = {item.get("window_id") for item in anchor_hypotheses}
        require(cmp_windows == set(WINDOWS), "36 comparisons do not cover each of the four windows")
        require(bool(asr.get("packet_timeline", [])), "ASR evidence lacks decoded/PTS packet timeline")
        for item in anchor_hypotheses:
            window = WINDOWS[item["window_id"]]
            require(window[0] <= item["source_start"] <= window[1],
                    f"comparison index {item.get('segment_idx')} does not fall in declared window")
            require(item.get("accepted_as_anchor") is False,
                    "diagnostic ASR similarity must not silently be elevated to accepted anchor")
    else:
        comparisons = manifest.get("clock_comparisons", [])
        require(len(comparisons) == len(WINDOWS), "v4 requires one actual paired speech comparison per window")
        require({row.get("window_id") for row in comparisons} == set(WINDOWS),
                "v4 comparisons do not cover all four windows")
        for comparison in comparisons:
            window_id = comparison["window_id"]
            require(comparison.get("bounds") == list(WINDOWS[window_id]),
                    f"v4 comparison window {window_id} bounds mismatch")
            require(comparison.get("canonical_clock_verified") is False
                    and comparison.get("diagnostic_only") is True,
                    f"v4 comparison {window_id} is not diagnostic-only")
            require(comparison.get("reference_anchors"),
                    f"v4 comparison {window_id} lacks paired reference anchors")
            require(comparison.get("decoded_samples", {}).get("asr_token_count", 0) > 0
                    and comparison.get("source_pts", {}).get("asr_token_count", 0) > 0,
                    f"v4 comparison {window_id} lacks scores from both clocks")
    if audit_path:
        clock_audit = json_read(audit_path)
        require(clock_audit.get("canonical_clock_verified") is False,
                "clock audit unexpectedly claims canonical clock verification")
        require(clock_audit.get("decoded_consistent_anchor_count", 0) == 0
                and clock_audit.get("pts_consistent_anchor_count", 0) == 0,
                "clock audit anchor counts differ from unresolved manifest")

    return {"segments": len(candidate), "invalid_source_indices": len(bad),
            "explicit_null_quarantine": quarantined, "restored_invalid_indices": restored,
            "unchanged_valid_indices": unchanged, "annotations_checked": len(original_segments),
            "clock_comparisons": len(anchor_hypotheses) if version == "v3" else len(manifest.get("clock_comparisons", [])),
            "windows_checked": len(windows_covered),
            "window_coverage": windows_covered, "media_sha256": source_hashes["Data_raw/live_001/video.mp4"]}


def check_clock_comparison(data_dir: Path) -> dict[str, Any]:
    """Audit the eight independent clock-hypothesis ASR evidence records."""
    base = data_dir / "Data_alignment/clock-comparison-v1"
    report_path = base / "comparison_report.json"
    report = json_read(report_path)
    require(report.get("canonical_clock_verified") is False
            and report.get("training_eligible") is False
            and report.get("dataset_eligible") is False,
            "clock comparison must not promote a canonical clock or dataset eligibility")
    expected_pairs = {"016_082", "097_097", "166_176", "201_201"}
    pair_rows = {row.get("pair"): row for row in report.get("pairs", [])}
    require(set(pair_rows) == expected_pairs, "expected exactly four clock comparison pairs")
    asset_hashes = {}
    word_counts = {}
    for pair_name in sorted(expected_pairs):
        pair = pair_rows[pair_name]
        require(pair.get("diagnostic_preference") in {"samples", "pts", "inconclusive"},
                f"{pair_name}: invalid diagnostic preference value")
        clock_data = pair.get("clocks", {})
        require(set(clock_data) == {"pts", "samples"}, f"{pair_name}: both clock scores are required")
        for clock in ("pts", "samples"):
            evidence_hash = clock_data[clock].get("evidence_sha256")
            evidence_path = base / f"{pair_name}_{clock}_asr.json"
            require(evidence_path.is_file(), f"missing ASR evidence: {evidence_path}")
            actual_hash = sha256(evidence_path)
            require(evidence_hash == actual_hash, f"{pair_name}/{clock}: evidence hash mismatch")
            evidence = json_read(evidence_path)
            nested_words = [word for segment in evidence.get("segments", [])
                            for word in segment.get("words", [])]
            require(nested_words, f"{pair_name}/{clock}: no actual ASR words in evidence")
            require(clock_data[clock].get("asr_success") is True,
                    f"{pair_name}/{clock}: score claims ASR failure")
            require(clock_data[clock].get("asr_token_count", 0) > 0,
                    f"{pair_name}/{clock}: zero ASR token score")
            asset_path = data_dir / evidence.get("audio_path", "")
            require(asset_path.is_file(), f"{pair_name}/{clock}: referenced WAV is missing: {asset_path}")
            actual_audio_hash = sha256(asset_path)
            require(evidence.get("audio_sha256") == actual_audio_hash,
                    f"{pair_name}/{clock}: actual WAV hash mismatch")
            require(pair.get("window") and len(pair.get("reference_anchors", [])) > 0,
                    f"{pair_name}: comparison window/reference anchors missing")
            require(len(clock_data[clock].get("per_anchor", [])) == len(pair["reference_anchors"]),
                    f"{pair_name}/{clock}: per-anchor scores incomplete")
            asset_hashes[f"{pair_name}_{clock}_wav"] = actual_audio_hash
            asset_hashes[f"{pair_name}_{clock}_evidence"] = actual_hash
            word_counts[f"{pair_name}_{clock}"] = len(nested_words)
    require(len(asset_hashes) == 16, "expected eight WAV and eight ASR evidence hashes")
    require(report.get("source_media_sha256") == sha256(data_dir / "Data_raw/live_001/video.mp4"),
            "comparison report source media hash mismatch")
    require(report.get("source_transcript_sha256")
            == sha256(data_dir / "Data_processed/transcripts/live_001.jsonl"),
            "comparison report source transcript hash mismatch")
    return {"comparisons": 8, "audio_and_evidence_hashes": asset_hashes,
            "asr_word_counts": word_counts,
            "pair_preferences": {name: pair_rows[name]["diagnostic_preference"]
                                 for name in sorted(pair_rows)},
            "canonical_clock_verified": report["canonical_clock_verified"],
            "training_eligible": report["training_eligible"]}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--ffprobe", required=True, help="path to ffprobe executable")
    parser.add_argument("--clock-audit", type=Path, help="optional output from training/tests/audit_clock.py")
    parser.add_argument("--clock-comparison-only", action="store_true",
                        help="audit clock-comparison-v1 evidence independently")
    parser.add_argument("--version", choices=("v3", "v4"), default="v3",
                        help="immutable alignment release to audit (default: v3)")
    args = parser.parse_args()
    try:
        if args.clock_comparison_only:
            report = check_clock_comparison(args.data_dir)
        else:
            media = args.data_dir / "Data_raw/live_001/video.mp4"
            media_info = probe_media(media, args.ffprobe)
            report = check(args.data_dir, args.ffprobe, args.clock_audit, args.version)
            report["media_probe"] = media_info
            report["clock_comparison"] = check_clock_comparison(args.data_dir)
    except (AssertionError, OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"FAIL: {exc}\n")
    print(f"PASS: live001-audio-{args.version} independent alignment acceptance")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
