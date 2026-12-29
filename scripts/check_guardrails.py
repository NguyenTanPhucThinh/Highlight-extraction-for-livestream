#!/usr/bin/env python3
"""Automated architecture, boundary, secret, and documentation guardrails."""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

IGNORED_DIRS = {
    ".git",
    ".venv",
    "venv",
    "__pycache__",
    "node_modules",
    "dist",
    "data",
    "minio-data",
    "pg-data",
    "kafka-data",
    "spark-checkpoints",
    "labelstudio-data",
    "ls-data",
    ".pipeline",
    ".claude",
}

MANAGED_DOC_ROOTS = (
    "foundations",
    "contracts",
    "specs",
    "features",
    "ui-ux",
    "decisions",
    "runbooks",
)

SECRET_PATTERNS = (
    (re.compile(r"AKIA[0-9A-Z]{16}"), "AWS access key pattern"),
    (re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"), "Private key block"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{24,}\b"), "API secret token prefix"),
    (re.compile(r'"private_key_id"\s*:\s*"[^"]{10,}"'), "GCP service account private key ID"),
)

V2_TOPICS = (
    "livestream.media.segments",
    "livestream.frames.ready",
    "livestream.highlights.seeds",
    "livestream.highlights.ready",
    "livestream.clips.cut",
    "livestream.clips.ready",
    "livestream.pipeline.dlq",
)

BANNED_KAFKA_MEDIA_FIELDS = (
    "video_bytes",
    "audio_bytes",
    "raw_pcm",
    "base64_video",
    "base64_audio",
    "frame_bytes",
    "base64_frame",
    "image_vector_bytes",
)

BANNED_FFMPEG_FLAGS = (
    "-vf",
    "-af",
    "-filter_complex",
    "drawtext",
    "subtitles=",
    "crop=",
    "overlay=",
    "setpts=",
    "loudnorm",
    "scale=",
)

BANNED_CROSS_BOUNDARY_MODULES = ("training", "crawler", "labeling")
STT_VENDOR_MODULES = (
    "deepgram",
    "assemblyai",
    "google.cloud.speech",
    "azure.cognitiveservices.speech",
)
VLM_VENDOR_MODULES = (
    "google.genai",
    "google.generativeai",
    "openai",
    "anthropic",
)

MARKDOWN_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)#\s]+)(?:#[^)\s]+)?\)")


def _iter_files(base: Path, suffix_filter: tuple[str, ...] | None = None) -> list[Path]:
    if not base.exists():
        return []
    files: list[Path] = []
    for path in sorted(base.rglob("*")):
        if any(part in IGNORED_DIRS for part in path.relative_to(base).parts):
            continue
        if not path.is_file():
            continue
        if suffix_filter and path.suffix not in suffix_filter:
            continue
        files.append(path)
    return files


def _managed_doc_paths(root: Path) -> list[Path]:
    """Return managed Markdown files enforced for hygiene and link resolution."""
    candidates = [root / "AGENTS.md", root / "VISION.md", root / "docs" / "README.md"]
    for sub in MANAGED_DOC_ROOTS:
        candidates.extend(_iter_files(root / "docs" / sub, (".md",)))
    return candidates


def check_em_dash(root: Path) -> list[str]:
    """Ensure managed Markdown files use plain hyphens rather than em dashes."""
    violations: list[str] = []
    for path in _managed_doc_paths(root):
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if "\u2014" in line:
                violations.append(f"{rel}:{lineno}: FORBIDDEN_EM_DASH: replace em dash with '-'")
    return violations


def check_broken_doc_links(root: Path) -> list[str]:
    """Verify local relative links inside managed Markdown files resolve."""
    violations: list[str] = []
    for doc_path in _managed_doc_paths(root):
        if not doc_path.is_file():
            continue
        doc_rel = doc_path.relative_to(root).as_posix()
        content = doc_path.read_text(encoding="utf-8")
        in_code_block = False
        for lineno, line in enumerate(content.splitlines(), start=1):
            if line.strip().startswith("```"):
                in_code_block = not in_code_block
                continue
            if in_code_block:
                continue
            for match in MARKDOWN_LINK_RE.finditer(line):
                target = match.group(1)
                if target.startswith(("http://", "https://", "mailto:", "file://")):
                    continue
                resolved = (doc_path.parent / target).resolve()
                if not resolved.exists():
                    violations.append(
                        f"{doc_rel}:{lineno}: BROKEN_DOC_LINK: target '{target}' does not exist"
                    )
    return violations


def check_hardcoded_secrets(root: Path) -> list[str]:
    """Detect accidental credentials in tracked code, workflows, or config files."""
    violations: list[str] = []
    scan_dirs = [root / "serving", root / "scripts", root / "tests", root / ".github"]
    scan_files = [root / ".env.example", root / "pyproject.toml", root / "requirements-dev.txt"]
    for directory in scan_dirs:
        scan_files.extend(_iter_files(directory))

    for path in scan_files:
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        if rel == "scripts/test_check_guardrails.py":
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for pattern, label in SECRET_PATTERNS:
            if pattern.search(text):
                violations.append(f"{rel}: HARDCODED_SECRET_DETECTED: {label}")
    return violations


def check_kafka_claim_check(root: Path) -> list[str]:
    """Ensure Kafka producers and event schemas under serving/ never embed raw media."""
    violations: list[str] = []
    for path in _iter_files(root / "serving", (".py", ".ts", ".js")):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8", errors="ignore")
        lower_rel = rel.lower()
        lower_text = text.lower()
        is_kafka_file = any(
            token in lower_rel or token in lower_text
            for token in (
                "kafka",
                "confluent_kafka",
                "aiokafka",
                *V2_TOPICS,
            )
        )
        if not is_kafka_file:
            continue
        for field_name in BANNED_KAFKA_MEDIA_FIELDS:
            if re.search(rf"""["']{field_name}["']|\b{field_name}\b""", text):
                violations.append(
                    f"{rel}: FORBIDDEN_RAW_MEDIA_IN_KAFKA: '{field_name}' violates claim-check pattern"
                )
    return violations


def check_zero_edit_cutter(root: Path) -> list[str]:
    """Ensure serving/cutter/ never invokes FFmpeg video or audio editing filters."""
    violations: list[str] = []
    cutter_dir = root / "serving" / "cutter"
    for path in _iter_files(cutter_dir, (".py", ".sh")):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8", errors="ignore")
        for flag in BANNED_FFMPEG_FLAGS:
            if re.search(rf"""(?:^|[\s"']){re.escape(flag)}""", text):
                violations.append(
                    f"{rel}: FORBIDDEN_VIDEO_EDIT_FILTER: banned FFmpeg filter/flag '{flag}'"
                )
    return violations


def _imported_modules(tree: ast.AST) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.append((node.lineno, node.module))
            for alias in node.names:
                if alias.name != "*":
                    found.append((node.lineno, f"{node.module}.{alias.name}"))
    return found


def _module_matches(mod_name: str, vendor: str) -> bool:
    return mod_name == vendor or mod_name.startswith(f"{vendor}.")


def check_python_boundaries(root: Path) -> list[str]:
    """Enforce serving/ decoupling from training/crawler/labeling and vendor SDK isolation."""
    violations: list[str] = []
    serving_dir = root / "serving"
    providers_dir = serving_dir / "stt" / "providers"
    vlm_providers_dir = serving_dir / "vlm_worker" / "providers"

    for path in _iter_files(serving_dir, (".py",)):
        rel = path.relative_to(root).as_posix()
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=rel)
        except SyntaxError as exc:
            violations.append(f"{rel}:{exc.lineno}: SYNTAX_ERROR: {exc.msg}")
            continue

        in_stt_providers = providers_dir in path.parents
        in_vlm_providers = vlm_providers_dir in path.parents
        reported_cross_boundary: set[tuple[int, str]] = set()
        reported_stt_vendors: set[tuple[int, str]] = set()
        reported_vlm_vendors: set[tuple[int, str]] = set()
        for lineno, mod_name in _imported_modules(tree):
            top = mod_name.split(".")[0]
            if top in BANNED_CROSS_BOUNDARY_MODULES and (lineno, top) not in reported_cross_boundary:
                reported_cross_boundary.add((lineno, top))
                violations.append(
                    f"{rel}:{lineno}: FORBIDDEN_CROSS_BOUNDARY_IMPORT: '{mod_name}' cannot be imported inside serving/"
                )
            if not in_stt_providers:
                for vendor in STT_VENDOR_MODULES:
                    if _module_matches(mod_name, vendor) and (lineno, vendor) not in reported_stt_vendors:
                        reported_stt_vendors.add((lineno, vendor))
                        violations.append(
                            f"{rel}:{lineno}: DIRECT_STT_SDK_IMPORT: '{mod_name}' "
                            "is allowed only under serving/stt/providers/"
                        )
            if not in_vlm_providers:
                for vendor in VLM_VENDOR_MODULES:
                    if _module_matches(mod_name, vendor) and (lineno, vendor) not in reported_vlm_vendors:
                        reported_vlm_vendors.add((lineno, vendor))
                        violations.append(
                            f"{rel}:{lineno}: DIRECT_VLM_SDK_IMPORT: '{mod_name}' "
                            "is allowed only under serving/vlm_worker/providers/"
                        )
    return violations


def run_all_checks(root: Path) -> list[str]:
    """Execute all repository guardrail checks and return sorted violation strings."""
    violations: list[str] = []
    violations.extend(check_em_dash(root))
    violations.extend(check_broken_doc_links(root))
    violations.extend(check_hardcoded_secrets(root))
    violations.extend(check_kafka_claim_check(root))
    violations.extend(check_zero_edit_cutter(root))
    violations.extend(check_python_boundaries(root))
    return sorted(violations)


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    violations = run_all_checks(repo_root)
    if violations:
        print("Guardrail check FAILED:")
        for item in violations:
            print(f"  - {item}")
        return 1
    print("Guardrail check PASSED (0 violations).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
