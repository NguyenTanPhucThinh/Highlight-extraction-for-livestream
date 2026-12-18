"""Acceptance checks for recursive, read-only Data_label_review progress audits.

Run with: python -m unittest training.tests.check_review_progress
"""
import contextlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from training.src.data import review


class ReviewProgressChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        # Exercise the real accepted release and never modify the source fixture.
        source = Path("data/Data_text_release/v1")
        if not source.is_dir():
            self.skipTest("data/Data_text_release/v1 is unavailable")
        shutil.copytree(source, self.root / "Data_text_release/v1")
        self.packets = review.load_release(self.root)
        self.out = self.root / "Data_label_review"
        self.out.mkdir()

    def document(self, live_id=None, decisions=None):
        live_id = live_id or next(iter(self.packets))
        packet = self.packets[live_id]
        return {**{key: packet[key] for key in (
            "review_version", "release_version", "live_id", "manifest_sha256",
            "source_hashes", "input_hashes")}, "reviewer": "Checker",
            "annotation_version": "check-1", "decisions": decisions or []}

    @staticmethod
    def decision(index, label="negative"):
        return {"segment_idx": index, "decision": label, "notes": "",
                "evidence": "Synthetic explicit rationale", "hard_negative": False}

    def write(self, relative, document):
        path = self.out / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document), encoding="utf-8")
        return path

    def run_cli(self):
        from training.src.data import review_progress
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = review_progress.main(["--data-dir", str(self.root)])
        return code, output.getvalue()

    def test_real_zero_exports_reports_zero_without_training(self):
        before = [(p.relative_to(self.root), p.read_bytes()) for p in self.root.rglob("*") if p.is_file()]
        code, output = self.run_cli()
        self.assertEqual(code, 0)
        result = json.loads(output)
        self.assertFalse(result.get("training_eligible", True))
        self.assertEqual(result["totals"]["reviewed"], 0)
        self.assertEqual(result["export_count"], 0)
        self.assertEqual(before, [(p.relative_to(self.root), p.read_bytes()) for p in self.root.rglob("*") if p.is_file()])

    def test_recursive_snapshot_duplicates_are_not_double_counted(self):
        live = next(iter(self.packets))
        rows = self.packets[live]["rows"]
        self.assertTrue(rows, "fixture should have a usable segment")
        doc = self.document(live, [self.decision(rows[0]["segment_idx"])])
        self.write("snapshot-a/nested/export.json", doc)
        self.write("snapshot-b/export.json", doc)
        code, output = self.run_cli()
        self.assertEqual(code, 0)
        result = json.loads(output)
        self.assertEqual(result["totals"]["reviewed"], 1)
        self.assertEqual(result["export_count"], 2)

    def test_conflicting_and_stale_exports_are_rejected(self):
        live = next(iter(self.packets))
        idx = self.packets[live]["rows"][0]["segment_idx"]
        first = self.document(live, [self.decision(idx)])
        second = self.document(live, [self.decision(idx, "uncertain")])
        self.write("a.json", first)
        self.write("b.json", second)
        code, _ = self.run_cli()
        self.assertNotEqual(code, 0)
        shutil.rmtree(self.out)
        self.out.mkdir()
        stale = self.document(live)
        stale["manifest_sha256"] = "stale"
        self.write("stale/deep/export.json", stale)
        code, _ = self.run_cli()
        self.assertNotEqual(code, 0)

    def test_quarantined_index_rejected_and_uncertain_not_confirmed(self):
        packet = next(iter(self.packets.values()))
        if not packet["quarantined_segment_indices"]:
            self.skipTest("release has no quarantined indices")
        quarantined = packet["quarantined_segment_indices"][0]
        with self.assertRaises(ValueError):
            review.validate_decisions(packet, self.document(packet["live_id"], [self.decision(quarantined)]))
        idx = packet["rows"][0]["segment_idx"]
        progress = review.validate_decisions(packet, self.document(packet["live_id"], [self.decision(idx, "uncertain")]))
        self.assertEqual(progress["counts"]["uncertain"], 1)
        self.assertFalse(progress["resolved_review_complete"])
        self.assertFalse(progress["training_eligible"])

    def test_no_training_path_or_eligibility_from_progress(self):
        code, output = self.run_cli()
        self.assertEqual(code, 0)
        result = json.loads(output)
        self.assertFalse(result.get("training_eligible", True))
        self.assertNotIn("training_output", result)
        self.assertFalse((self.root / "training").exists())


if __name__ == "__main__":
    unittest.main()
