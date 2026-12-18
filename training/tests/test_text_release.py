"""Synthetic original-source release safety tests; no real transcript fixtures."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from training.src.data import prepare
from training.src.data.text_release import build_release, main


class TextReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.transcript = self.root / "Data_processed/transcripts/live_test.jsonl"
        self.annotation = self.root / "Data_processed/labels/live_test.json"
        self.transcript.parent.mkdir(parents=True)
        self.annotation.parent.mkdir(parents=True)
        self.rows = [dict(start=i * 2, end=i * 2 + 2, text=f" Original {i} ") for i in range(5)]
        self.labels = {"products": [{"product_id": "p1"}],
                       "segments": [{"type": "product", "product_id": "p1", "start": 0, "end": 4},
                                    {"type": "highlight", "start": 1, "end": 1}]}
        self.destination = self.root / "Data_text_release/v1"
        self.save()

    def save(self):
        self.transcript.write_text("\n".join(json.dumps(r) for r in self.rows) + "\n", encoding="utf-8")
        self.annotation.write_text(json.dumps(self.labels), encoding="utf-8")

    def rows_at(self, name):
        return [json.loads(line) for line in (self.destination / name).read_text(encoding="utf-8").splitlines()]

    def test_parity_provenance_and_reproducibility(self):
        before = {p: p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        report = build_release(self.root)
        self.assertEqual(report["source_totals"]["segments"], 5)
        self.assertEqual(report["usable_segments"], 5)
        self.assertFalse(report["training_eligible"])
        self.assertFalse(report["event_scoring_eligible"])
        self.assertEqual([r["text"] for r in self.rows_at("transcripts/live_test.jsonl")], [r["text"] for r in self.rows])
        reviews = self.rows_at("reviews/live_test.jsonl")
        self.assertEqual([r["label"] for r in reviews], [-1, 1, -1, -1, -1])
        self.assertTrue(all(r["source_hashes"] and not r["training_eligible"] for r in reviews))
        hybrid = json.loads((self.destination / "annotations/live_test.json").read_text())
        self.assertEqual(hybrid["segments"][1]["start_sec"], 2)
        files = {p: p.read_bytes() for p in self.destination.rglob("*") if p.is_file()}
        self.assertEqual(build_release(self.root), report)
        self.assertEqual(files, {p: p.read_bytes() for p in self.destination.rglob("*") if p.is_file()})
        self.assertTrue(all(p.read_bytes() == content for p, content in before.items()))
        self.assertFalse((self.root / "Data_reports").exists())
        self.assertFalse((self.root / "Data_review_preview").exists())

    def test_quarantine_separate_no_fabricated_time_and_no_bridging(self):
        self.rows[2].update(end=3)
        self.save()
        result = build_release(self.root)
        self.assertEqual(result["quarantined_segments"], 1)
        usable = self.rows_at("transcripts/live_test.jsonl")
        self.assertEqual([r["segment_idx"] for r in usable], [0, 1, 3, 4])
        self.assertNotEqual(usable[1]["context_run_id"], usable[2]["context_run_id"])
        quarantine = self.rows_at("quarantine.jsonl")[0]
        self.assertEqual(quarantine["segment_idx"], 2)
        self.assertIsNone(quarantine["start"])
        self.assertIsNone(quarantine["end"])
        self.assertEqual(quarantine["source_row"], self.rows[2])
        self.assertEqual(len(self.rows_at("reviews/live_test.jsonl")), 5)
        self.assertFalse(prepare.prepare(self.root)["ready"])

    def test_positive_time_gap_starts_new_context_run(self):
        self.rows[3].update(start=7)
        self.save()
        build_release(self.root)
        rows = self.rows_at("transcripts/live_test.jsonl")
        self.assertNotEqual(rows[2]["context_run_id"], rows[3]["context_run_id"])

    def test_invalid_positive_and_endpoints_fatal(self):
        for idx in (0, 1, 4):
            with self.subTest(idx=idx):
                self.rows[idx]["end"] = self.rows[idx]["start"]
                self.save()
                with self.assertRaises(ValueError):
                    build_release(self.root)
                self.assertFalse(self.destination.exists())
                self.rows[idx]["end"] = self.rows[idx]["start"] + 2

    def test_all_other_validation_errors_fatal(self):
        for change in ({"start": -1}, {"end": float("nan")}, {"text": 123}, {"start": 0, "end": 1}):
            with self.subTest(change=change):
                original = self.rows[2].copy()
                self.rows[2].update(change)
                self.save()
                with self.assertRaises(ValueError):
                    build_release(self.root)
                self.assertFalse(self.destination.exists())
                self.rows[2] = original
        self.labels["segments"][1]["start_sec"] = 900
        self.save()
        with self.assertRaises(ValueError):
            build_release(self.root)

    def test_missing_sources_duplicate_keys_and_bad_annotations_fatal(self):
        original = self.annotation.read_bytes()
        for content in (b'{"products":[],"products":[],"segments":[]}',
                        b'{"products":[],"segments":[{"type":"highlight","start":1,"end":1}]}'):
            self.annotation.write_bytes(content)
            with self.assertRaises(ValueError):
                build_release(self.root)
        self.annotation.write_bytes(original)
        self.transcript.unlink()
        with self.assertRaises(ValueError):
            build_release(self.root)
        self.assertFalse(self.destination.exists())

    def test_preview_alignment_and_media_never_consumed(self):
        for name in ("Data_review_preview/reviews/live_test.jsonl", "Data_alignment_candidates/v1/fake.json",
                     "Data_raw/live_test/video.mp4"):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"not valid source data")
        with patch.object(prepare, "probe_media", side_effect=AssertionError("Media accessed")):
            report = build_release(self.root)
        self.assertTrue(all(s["path"].startswith("Data_processed/") for s in report["sources"]))
        self.assertEqual(report["source_totals"]["negative"], 0)

    def test_totals_gate_source_mutation_and_output_conflicts(self):
        with self.assertRaises(ValueError):
            build_release(self.root, expected_totals={"segments": 999})
        self.assertFalse(self.destination.exists())
        build_release(self.root)
        reviews = self.destination / "reviews/live_test.jsonl"
        reviews.write_bytes(b"human review work")
        with self.assertRaises(ValueError):
            build_release(self.root)
        self.assertEqual(reviews.read_bytes(), b"human review work")
        self.assertEqual(main(["--data-dir", str(self.root)]), 1)

    def test_source_changes_refuse_same_release_version(self):
        build_release(self.root)
        self.rows[0]["text"] = "changed original"
        self.save()
        with self.assertRaises(ValueError):
            build_release(self.root)

    def test_mid_build_source_changes_block_publication(self):
        actual = prepare.prepare

        def mutate(*args, **kwargs):
            result = actual(*args, **kwargs)
            self.transcript.write_bytes(b"changed during validation")
            return result

        with patch.object(prepare, "prepare", side_effect=mutate):
            with self.assertRaises(ValueError):
                build_release(self.root)
        self.assertFalse(self.destination.exists())


if __name__ == "__main__":
    unittest.main()
