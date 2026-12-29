"""Unit tests for repository guardrail checks."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from scripts.check_guardrails import run_all_checks

V2_TOPICS = (
    "livestream.media.segments",
    "livestream.frames.ready",
    "livestream.highlights.seeds",
    "livestream.highlights.ready",
    "livestream.clips.cut",
    "livestream.clips.ready",
    "livestream.pipeline.dlq",
)
V2_BANNED_MEDIA_FIELDS = (
    "video_bytes",
    "audio_bytes",
    "raw_pcm",
    "base64_video",
    "base64_audio",
    "frame_bytes",
    "base64_frame",
    "image_vector_bytes",
)
VLM_VENDOR_MODULES = (
    "google.genai",
    "google.generativeai",
    "openai",
    "anthropic",
)


class GuardrailsTestCase(unittest.TestCase):
    def _make_clean_repo(self, tmp: str) -> Path:
        root = Path(tmp)
        (root / "docs" / "foundations").mkdir(parents=True)
        (root / "docs" / "README.md").write_text("# Docs\n[Arch](foundations/architecture.md)\n", encoding="utf-8")
        (root / "docs" / "foundations" / "architecture.md").write_text("# Architecture\nClean.\n", encoding="utf-8")
        (root / "AGENTS.md").write_text("# Agents\n[Map](docs/README.md)\n", encoding="utf-8")
        (root / ".env.example").write_text("STT_PROVIDER=mock\n", encoding="utf-8")
        return root

    def test_clean_repo_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            self.assertEqual(run_all_checks(root), [])

    def test_em_dash_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            (root / "docs" / "foundations" / "architecture.md").write_text("Bad \u2014 dash.\n", encoding="utf-8")
            violations = run_all_checks(root)
            self.assertTrue(any("FORBIDDEN_EM_DASH" in v for v in violations))

    def test_broken_doc_link_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            (root / "AGENTS.md").write_text("[Missing](docs/does-not-exist.md)\n", encoding="utf-8")
            violations = run_all_checks(root)
            self.assertTrue(any("BROKEN_DOC_LINK" in v for v in violations))

    def test_vision_md_em_dash_and_broken_link_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            (root / "VISION.md").write_text(
                "Bad \u2014 dash.\n[Missing](docs/does-not-exist.md)\n",
                encoding="utf-8",
            )
            violations = run_all_checks(root)
            self.assertTrue(any("VISION.md:1: FORBIDDEN_EM_DASH" in v for v in violations))
            self.assertTrue(any("VISION.md:2: BROKEN_DOC_LINK" in v for v in violations))

    def test_v2_claim_check_rejects_each_banned_media_field_for_each_topic(self) -> None:
        for topic in V2_TOPICS:
            for field in V2_BANNED_MEDIA_FIELDS:
                with self.subTest(topic=topic, field=field):
                    with tempfile.TemporaryDirectory() as tmp:
                        root = self._make_clean_repo(tmp)
                        producer = root / "serving" / "collector" / "segment_processor.py"
                        producer.parent.mkdir(parents=True)
                        producer.write_text(
                            f'TOPIC = "{topic}"\npayload = {{"{field}": b"raw"}}\n',
                            encoding="utf-8",
                        )
                        violations = run_all_checks(root)
                        self.assertTrue(
                            any(
                                "FORBIDDEN_RAW_MEDIA_IN_KAFKA" in v
                                and "serving/collector/segment_processor.py" in v
                                for v in violations
                            ),
                            violations,
                        )

    def test_v2_claim_check_allows_claim_check_topics_without_raw_media(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            producer = root / "serving" / "collector" / "segment_processor.py"
            producer.parent.mkdir(parents=True)
            topic_lines = "\n".join(f'TOPIC_{index} = "{topic}"' for index, topic in enumerate(V2_TOPICS))
            producer.write_text(
                f'{topic_lines}\npayload = {{"artifact_uri": "s3://highlight-lake/features/sample/"}}\n',
                encoding="utf-8",
            )
            violations = run_all_checks(root)
            self.assertFalse(any("FORBIDDEN_RAW_MEDIA_IN_KAFKA" in v for v in violations), violations)

    def test_vlm_sdk_imports_are_rejected_outside_provider_package(self) -> None:
        for module in VLM_VENDOR_MODULES:
            with self.subTest(module=module):
                with tempfile.TemporaryDirectory() as tmp:
                    root = self._make_clean_repo(tmp)
                    adapter = root / "serving" / "api" / "vlm_adapter.py"
                    adapter.parent.mkdir(parents=True)
                    adapter.write_text(f"import {module}\n", encoding="utf-8")
                    violations = run_all_checks(root)
                    self.assertTrue(
                        any(
                            "DIRECT_VLM_SDK_IMPORT" in v
                            and "serving/api/vlm_adapter.py" in v
                            for v in violations
                        ),
                        violations,
                    )

    def test_vlm_sdk_imports_are_allowed_inside_provider_package(self) -> None:
        for index, module in enumerate(VLM_VENDOR_MODULES):
            with self.subTest(module=module):
                with tempfile.TemporaryDirectory() as tmp:
                    root = self._make_clean_repo(tmp)
                    adapter = root / "serving" / "vlm_worker" / "providers" / f"provider_{index}.py"
                    adapter.parent.mkdir(parents=True)
                    adapter.write_text(f"import {module}\n", encoding="utf-8")
                    violations = run_all_checks(root)
                    relative_path = f"serving/vlm_worker/providers/provider_{index}.py"
                    self.assertFalse(
                        any("DIRECT_VLM_SDK_IMPORT" in v and relative_path in v for v in violations),
                        violations,
                    )

    def test_zero_edit_cutter_rejects_ffmpeg_filters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            cutter = root / "serving" / "cutter" / "cut.py"
            cutter.parent.mkdir(parents=True)
            cutter.write_text('CMD = ["ffmpeg", "-vf", "drawtext=text=hi"]\n', encoding="utf-8")
            violations = run_all_checks(root)
            self.assertTrue(any("FORBIDDEN_VIDEO_EDIT_FILTER" in v for v in violations))

    def test_cross_boundary_and_stt_sdk_imports_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            spark_job = root / "serving" / "spark" / "job.py"
            spark_job.parent.mkdir(parents=True)
            spark_job.write_text("import training.model\nimport deepgram\n", encoding="utf-8")

            provider = root / "serving" / "stt" / "providers" / "dg.py"
            provider.parent.mkdir(parents=True)
            provider.write_text("import deepgram\n", encoding="utf-8")

            violations = run_all_checks(root)
            self.assertTrue(any("FORBIDDEN_CROSS_BOUNDARY_IMPORT" in v for v in violations))
            self.assertTrue(any("DIRECT_STT_SDK_IMPORT" in v and "serving/spark/job.py" in v for v in violations))
            self.assertFalse(any("serving/stt/providers/dg.py" in v for v in violations))

    def test_hardcoded_secret_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            cfg = root / "serving" / "api" / "config.py"
            cfg.parent.mkdir(parents=True)
            cfg.write_text('API_KEY = "sk-abcdefghijklmnopqrstuvwxyz123456"\n', encoding="utf-8")
            violations = run_all_checks(root)
            self.assertTrue(any("HARDCODED_SECRET_DETECTED" in v for v in violations))

    def test_hardcoded_secret_in_tests_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = self._make_clean_repo(tmp)
            test_file = root / "tests" / "test_leak.py"
            test_file.parent.mkdir(parents=True)
            test_file.write_text('AWS_KEY = "AKIA1234567890ABCDEF"\n', encoding="utf-8")
            violations = run_all_checks(root)
            self.assertTrue(any("HARDCODED_SECRET_DETECTED" in v and "tests/test_leak.py" in v for v in violations))


if __name__ == "__main__":
    unittest.main()
