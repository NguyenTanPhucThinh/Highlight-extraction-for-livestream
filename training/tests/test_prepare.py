"""Synthetic tests only: no real media, transcripts, or identifiers in fixtures."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from training.src.data.prepare import main, prepare, probe_media


class PrepareTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.transcript = self.root / "Data_processed/transcripts/live_test.jsonl"
        self.annotation = self.root / "Data_processed/labels/live_test.json"
        self.transcript.parent.mkdir(parents=True)
        self.annotation.parent.mkdir(parents=True)
        self.rows = [dict(start=0, end=2, text="Example one"),
                     dict(start=2, end=4, text="Example two"),
                     dict(start=4, end=6, text="Example three")]
        self.labels = {"products": [{"product_id": "p1", "name": "Example"}],
                       "segments": [{"type": "product", "product_id": "p1", "start": 0, "end": 2},
                                    {"type": "highlight", "start": 1, "end": 1}]}
        self.save()

    def save(self):
        self.transcript.write_text("\n".join(json.dumps(row) for row in self.rows) + "\n", encoding="utf-8")
        self.annotation.write_text(json.dumps(self.labels), encoding="utf-8")

    def run_prepare(self):
        return prepare(self.root)

    def codes(self, report):
        return {issue["code"] for issue in report["errors"]}

    def test_inclusive_singleton_positive_unlabeled_and_reproducibility(self):
        originals = (self.transcript.read_bytes(), self.annotation.read_bytes())
        report = self.run_prepare()
        self.assertTrue(report["ready"])
        self.assertEqual(report["totals"], dict(lives=1, segments=3, products=1, highlights=1,
                                               positive=1, negative=0, unlabeled=2, uncertain=0))
        hybrid = json.loads((self.root / "Data_normalized/annotations/v1/live_test.json").read_text())
        highlight = hybrid["segments"][1]
        self.assertEqual((highlight["start_idx"], highlight["end_idx"]), (1, 1))
        self.assertEqual((highlight["start_sec"], highlight["end_sec"]), (2, 4))
        reviews = [json.loads(line) for line in (self.root / "Data_normalized/reviews/live_test.jsonl").read_text().splitlines()]
        self.assertEqual([row["label"] for row in reviews], [-1, 1, -1])
        self.assertTrue(all(row["source_hashes"] for row in reviews))
        before = {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        self.assertTrue(self.run_prepare()["ready"])
        self.assertEqual(before, {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob("*") if p.is_file()})
        self.assertEqual(originals, (self.transcript.read_bytes(), self.annotation.read_bytes()))

    def test_review_work_never_overwritten(self):
        self.run_prepare()
        path = self.root / "Data_normalized/reviews/live_test.jsonl"
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        rows[0].update(review_status="negative", label=0, annotation_source="human")
        path.write_text("\n".join(json.dumps(row) for row in rows), encoding="utf-8")
        content = path.read_bytes()
        report = self.run_prepare()
        self.assertFalse(report["ready"])
        self.assertIn("OUTPUT_CONFLICT", self.codes(report))
        self.assertEqual(path.read_bytes(), content)

    def test_source_change_cannot_silently_reuse_version(self):
        self.run_prepare()
        self.rows[0]["text"] = "Changed source"
        self.save()
        self.assertIn("OUTPUT_CONFLICT", self.codes(self.run_prepare()))

    def test_invalid_sources_publish_no_normalized_files(self):
        for invalid in (-1, 3, 0.5, True):
            with self.subTest(index=invalid):
                self.labels["segments"][1]["start"] = invalid
                self.save()
                report = self.run_prepare()
                self.assertFalse(report["ready"])
                self.assertIn("INVALID_INDEX", self.codes(report))
                self.assertFalse((self.root / "Data_normalized").exists())

    def test_conflicting_or_duplicate_intervals_and_missing_parent(self):
        self.labels["segments"].append(dict(self.labels["segments"][1]))
        self.save()
        self.assertIn("ANNOTATION_OVERLAP", self.codes(self.run_prepare()))
        self.labels["segments"] = self.labels["segments"][1:2]
        self.save()
        self.assertIn("HIGHLIGHT_PARENT", self.codes(self.run_prepare()))

    def test_unknown_product_and_conflicting_hybrid(self):
        self.labels["segments"][0]["product_id"] = "absent"
        self.labels["segments"][1]["start_sec"] = 999
        self.labels["segments"][1]["review_status"] = "negative"
        self.save()
        self.assertTrue({"UNKNOWN_PRODUCT", "HYBRID_MISMATCH", "REVIEW_CONFLICT"} <= self.codes(self.run_prepare()))

    def test_malformed_and_nonfinite_json(self):
        for content in ('{"start": NaN}', '{"start": 0, "start": 1}', "not json", "\n"):
            with self.subTest(content=content):
                self.transcript.write_text(content, encoding="utf-8")
                self.assertIn("INVALID_TRANSCRIPT_JSONL", self.codes(self.run_prepare()))

    def test_bad_timestamps_text_and_order(self):
        self.rows[0]["start"] = -1
        self.rows[1]["text"] = None
        self.rows[2].update(start=1, end=2)
        self.save()
        self.assertTrue({"INVALID_TIMESTAMP", "INVALID_TEXT", "TIMESTAMP_ORDER"} <= self.codes(self.run_prepare()))

    def test_warning_samples_are_preserved(self):
        self.rows[1].update(start=1, text="")
        self.rows[2].update(end=100)
        self.save()
        report = self.run_prepare()
        self.assertTrue(report["ready"])
        self.assertTrue({"EMPTY_TEXT", "TRANSCRIPT_OVERLAP", "UNUSUAL_DURATION"}
                        <= {issue["code"] for issue in report["warnings"]})
        self.assertEqual(report["totals"]["segments"], 3)

    def test_missing_sources_and_empty_dataset(self):
        self.annotation.unlink()
        self.assertIn("MISSING_ANNOTATION", self.codes(self.run_prepare()))
        self.transcript.unlink()
        self.assertIn("EMPTY_DATASET", self.codes(self.run_prepare()))

    def test_media_missing_or_probe_failure_does_not_block_text(self):
        video = self.root / "Data_raw/live_test/video.mp4"
        video.parent.mkdir(parents=True)
        video.write_bytes(b"synthetic")
        with patch("training.src.data.prepare.probe_media", side_effect=FileNotFoundError):
            report = self.run_prepare()
        self.assertTrue(report["ready"])
        manifest = json.loads((self.root / "Data_reports/dataset_manifest.json").read_text())
        live = manifest["lives"][0]
        self.assertEqual(live["audio_status"], "unchecked")
        self.assertFalse(live["audio_available"])
        self.assertFalse(live["audio_experiment_eligible"])

    def test_probed_audio_is_not_a_claim_of_synchronization(self):
        video = self.root / "Data_raw/live_test/video.mp4"
        video.parent.mkdir(parents=True)
        video.write_bytes(b"synthetic")
        with patch("training.src.data.prepare.probe_media", return_value={
            "duration_sec": 3, "video_stream_count": 1, "audio_stream_count": 1,
        }):
            report = self.run_prepare()
        self.assertTrue(report["ready"])
        self.assertIn("MEDIA_BOUNDS", {issue["code"] for issue in report["warnings"]})
        manifest = json.loads((self.root / "Data_reports/dataset_manifest.json").read_text())
        live = manifest["lives"][0]
        self.assertTrue(live["audio_available"])
        self.assertFalse(live["audio_experiment_eligible"])
        self.assertEqual(live["alignment_status"], "out_of_bounds")

    @patch("training.src.data.prepare.subprocess.run")
    def test_ffprobe_contract(self, run):
        run.return_value.returncode = 0
        run.return_value.stdout = json.dumps({"format": {"duration": "6"},
                                             "streams": [{"codec_type": "video"}, {"codec_type": "audio"}]})
        result = probe_media(Path("example.mp4"))
        self.assertEqual(result["audio_stream_count"], 1)
        self.assertEqual(result["duration_sec"], 6)
        self.assertEqual(run.call_args.args[0][0], "ffprobe")
        run.return_value.stdout = '{"format": {"duration": "NaN"}}'
        with self.assertRaises(ValueError):
            probe_media(Path("example.mp4"))

    def test_zero_duration_blocks_conversion_without_repair(self):
        self.rows[1]["end"] = self.rows[1]["start"]
        self.save()
        original = self.transcript.read_bytes()
        report = self.run_prepare()
        self.assertIn("INVALID_TIMESTAMP", self.codes(report))
        self.assertEqual(self.transcript.read_bytes(), original)
        self.assertFalse((self.root / "Data_normalized").exists())

    def test_source_version_requires_explicit_remapping(self):
        self.labels["transcript_version"] = "v2"
        self.save()
        self.assertIn("SOURCE_VERSION_MISMATCH", self.codes(self.run_prepare()))

    def preview_fixture(self):
        self.rows.append(dict(start=6, end=8, text="Example four"))
        self.rows[1]["end"] = self.rows[1]["start"]
        self.labels["segments"][0]["end"] = 3
        self.labels["segments"][1].update(start=3, end=3)
        self.save()

    def test_review_preview_quarantines_preserves_and_is_not_release(self):
        self.preview_fixture()
        strict = self.run_prepare()
        self.assertFalse(strict["ready"])
        reports = {p: p.read_bytes() for p in (self.root / "Data_reports").glob("*")}
        originals = (self.transcript.read_bytes(), self.annotation.read_bytes())
        result = prepare(self.root, review_only=True)
        self.assertTrue(result["review_preview_ready"])
        self.assertFalse(result["ready"])
        self.assertFalse(result["dataset_eligible"])
        self.assertFalse(result["training_eligible"])
        self.assertEqual(result["quarantined_segment_indices"], {"live_test": [1]})
        preview = self.root / "Data_review_preview"
        rows = [json.loads(line) for line in (preview / "transcripts/v1/live_test.jsonl").read_text().splitlines()]
        self.assertEqual([r["text"] for r in rows], [r["text"] for r in self.rows])
        self.assertEqual([r["segment_idx"] for r in rows], list(range(4)))
        self.assertIsNone(rows[1]["start"])
        self.assertIsNone(rows[1]["end"])
        self.assertEqual(rows[1]["source_start"], 2)
        self.assertTrue(rows[1]["timestamp_quarantined"])
        self.assertEqual(originals, (self.transcript.read_bytes(), self.annotation.read_bytes()))
        self.assertTrue(all(p.read_bytes() == content for p, content in reports.items()))
        before = {p: p.read_bytes() for p in preview.rglob("*") if p.is_file()}
        self.assertTrue(prepare(self.root, review_only=True)["review_preview_ready"])
        self.assertTrue(all(p.read_bytes() == content for p, content in before.items()))
        review = preview / "reviews/live_test.jsonl"
        review.write_bytes(review.read_bytes() + b"human edit")
        edited = review.read_bytes()
        self.assertFalse(prepare(self.root, review_only=True)["review_preview_ready"])
        self.assertEqual(review.read_bytes(), edited)
        self.assertFalse((self.root / "Data_normalized").exists())

    def test_preview_refuses_bad_endpoint_or_positive_and_other_errors(self):
        for case in ("endpoint", "positive", "text", "negative_time"):
            with self.subTest(case=case):
                self.setUp()
                self.preview_fixture()
                if case == "endpoint":
                    self.labels["segments"][0]["start"] = 1
                elif case == "positive":
                    self.labels["segments"][1].update(start=0, end=3)
                elif case == "text":
                    self.rows[1]["text"] = None
                else:
                    self.rows[1]["start"] = -1
                self.save()
                result = prepare(self.root, review_only=True)
                self.assertFalse(result["review_preview_ready"])
                self.assertFalse((self.root / "Data_review_preview").exists())
                self.assertFalse((self.root / "Data_reports").exists())

    def test_cli_exit_status(self):
        self.assertEqual(main(["--data-dir", str(self.root)]), 0)
        self.labels["segments"][1]["end"] = 999
        self.save()
        self.assertEqual(main(["--data-dir", str(self.root)]), 1)


if __name__ == "__main__":
    unittest.main()
