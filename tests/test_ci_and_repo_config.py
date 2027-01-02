"""Tests for GitHub Actions CI workflow and repository configuration."""

from __future__ import annotations

import subprocess
import sys
import tomllib
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_ci_workflow() -> dict:
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    assert ci_path.is_file(), f"Missing CI workflow at {ci_path}"
    loaded = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def test_ci_workflow_triggers_and_safety() -> None:
    """Verify CI workflow triggers on PRs/main, supports manual dispatch, and locks permissions."""
    workflow = _load_ci_workflow()
    triggers = workflow.get("on") or workflow.get(True)
    assert isinstance(triggers, dict)
    assert "main" in triggers["pull_request"]["branches"]
    assert "main" in triggers["push"]["branches"]
    assert "workflow_dispatch" in triggers

    assert workflow.get("permissions") == {"contents": "read"}
    concurrency = workflow.get("concurrency")
    assert isinstance(concurrency, dict)
    assert "group" in concurrency
    assert "cancel-in-progress" in concurrency


def test_ci_workflow_contains_required_jobs_and_checks() -> None:
    """Verify CI jobs run guardrails, linting, pytest, actionlint, yamllint, and web checks."""
    workflow = _load_ci_workflow()
    jobs = workflow.get("jobs", {})
    assert {"guardrails-and-tests", "workflow-and-infra-checks", "web-checks"}.issubset(jobs.keys())

    python_runs = "\n".join(step.get("run", "") for step in jobs["guardrails-and-tests"]["steps"])
    for expected in (
        "scripts/test_check_guardrails.py",
        "scripts/check_guardrails.py",
        "ruff check",
        "pytest",
    ):
        assert expected in python_runs

    infra_runs = "\n".join(step.get("run", "") for step in jobs["workflow-and-infra-checks"]["steps"])
    for expected in ("yamllint", "actionlint", "docker compose"):
        assert expected in infra_runs

    web_runs = "\n".join(step.get("run", "") for step in jobs["web-checks"]["steps"])
    for expected in ("serving/web/package.json", "has_lockfile", "typecheck", "lint", "test"):
        assert expected in web_runs


def test_pyproject_and_yamllint_configs() -> None:
    """Verify pyproject.toml and .yamllint.yml parse cleanly with expected Python 3.11+ settings."""
    pyproject_path = REPO_ROOT / "pyproject.toml"
    pyproject = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    assert "pytest" in pyproject["tool"]
    assert "ini_options" in pyproject["tool"]["pytest"]
    assert pyproject["tool"]["ruff"]["target-version"] == "py311"

    yamllint_path = REPO_ROOT / ".yamllint.yml"
    yamllint_cfg = yaml.safe_load(yamllint_path.read_text(encoding="utf-8"))
    assert isinstance(yamllint_cfg, dict)
    assert "rules" in yamllint_cfg


def test_env_example_has_unique_keys_and_safe_defaults() -> None:
    """Verify .env.example contains unique keys, v2 mock defaults, and no Redis or secrets."""
    env_path = REPO_ROOT / ".env.example"
    env_vars: dict[str, str] = {}
    for lineno, raw_line in enumerate(env_path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        assert "=" in line, f".env.example:{lineno}: missing '=' in '{line}'"
        key, value = line.split("=", 1)
        key = key.strip()
        assert key not in env_vars, f".env.example:{lineno}: duplicate key '{key}'"
        env_vars[key] = value.strip()

    for mock_key in ("STT_PROVIDER", "ENCODER_MODE", "MODEL2_MODE", "VLM_PROVIDER", "EXPLANATION_LLM_PROVIDER"):
        assert env_vars.get(mock_key) == "mock"
    assert env_vars.get("CLIP_MAX_AV_SYNC_DRIFT_SEC") == "0.05"
    assert env_vars.get("EXPLANATION_LLM_BASE_URL") == ""
    assert env_vars.get("EXPLANATION_LLM_MODEL") == "codex"
    assert env_vars.get("EXPLANATION_LLM_TIMEOUT_SEC") == "60"
    assert env_vars.get("EXPLANATION_LLM_MAX_RETRIES") == "3"
    assert env_vars.get("EXPLANATION_LLM_RATE_LIMIT_RPM") == "30"
    for secret_key in (
        "DEEPGRAM_API_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "AZURE_SPEECH_KEY",
        "VLM_API_KEY",
        "EXPLANATION_LLM_API_KEY",
        "SIGN_API_KEY",
        "TIKTOK_SESSIONID",
    ):
        assert env_vars.get(secret_key, "") == ""
    assert not any(key.startswith("REDIS_") for key in env_vars)


def test_delivery_plan_phase1_checklist_completed() -> None:
    """Verify all five Phase 1 delivery-plan checklist items are checked off."""
    plan = (REPO_ROOT / "docs" / "specs" / "delivery-plan.md").read_text(encoding="utf-8")
    phase1 = plan.split("## Phase 1:", 1)[1].split("## Phase 2:", 1)[0]
    checklist = [line.strip() for line in phase1.splitlines() if line.strip().startswith("- [")]
    assert len(checklist) == 5, f"Expected 5 Phase 1 checklist items, found {len(checklist)}: {checklist}"
    assert all(item.startswith("- [x]") for item in checklist), f"Incomplete Phase 1 checklist: {checklist}"


def test_guardrails_cli_passes_on_repository() -> None:
    """Verify scripts/check_guardrails.py exits cleanly with zero violations."""
    result = subprocess.run(
        [sys.executable, "scripts/check_guardrails.py"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"Guardrails failed:\n{result.stdout}\n{result.stderr}"
    assert "Guardrail check PASSED" in result.stdout


def test_all_repository_python_files_compile() -> None:
    """Verify all Python modules in scripts, tests, crawler, and serving compile cleanly."""
    for directory_name in ("scripts", "tests", "crawler", "serving"):
        base = REPO_ROOT / directory_name
        if not base.exists():
            continue
        for py_file in sorted(base.rglob("*.py")):
            if "__pycache__" in py_file.parts:
                continue
            source = py_file.read_text(encoding="utf-8")
            compile(source, str(py_file), "exec")
