"""Tests for the Pension-Data research-backplane reference emitter."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from pension_data.ops.backplane_emitter import build_backplane_reference_run
from pension_data.ops.one_pdf_pilot import OnePdfPilotInput, run_one_pdf_pilot

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FIXTURE = _REPO_ROOT / "tests" / "parser" / "fixtures" / "calpers_fy2024_excerpt.pdf"
_REGISTRY = _REPO_ROOT / "config" / "backplane_participants.json"
_SCHEMA_DIR = _REPO_ROOT / "docs" / "contracts" / "schemas"
_VALIDATOR = _REPO_ROOT / "scripts" / "validate_run_contract.py"


def _subprocess_env() -> dict[str, str]:
    """Put `src` on the child's path the way `pyproject.toml` does for the parent.

    `[tool.pytest.ini_options] pythonpath = ["src", "."]` only reaches the pytest process, so a
    child interpreter imports `pension_data` only where the package happens to be installed.
    That made this test pass on CI (which runs `pip install -e .`) and fail on any checkout
    without an editable install — an environment dependency the test never declared.
    """

    env = dict(os.environ)
    existing = env.get("PYTHONPATH")
    src = str(_REPO_ROOT / "src")
    env["PYTHONPATH"] = f"{src}{os.pathsep}{existing}" if existing else src
    return env


def valid_reference_run(tmp_path: Path) -> dict[str, Path]:
    result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=_FIXTURE,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-01-01",
        ),
        output_root=tmp_path / "reference",
        run_id="pension-data-backplane-test",
    )
    return build_backplane_reference_run(
        pilot_manifest_path=Path(result["run_manifest_json"]),
        output_dir=tmp_path / "reference",
        wall_ms=123.4,
        recorded_at="2026-01-01T00:00:00+00:00",
        repo_root=_REPO_ROOT,
    )


def _load(path: Path) -> dict[str, object]:
    return json.loads(path.read_text(encoding="utf-8"))


def _validate(run_json: Path, manifest: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            str(_VALIDATOR),
            str(run_json),
            "--manifest",
            str(manifest),
            "--registry",
            str(_REGISTRY),
            "--schema-dir",
            str(_SCHEMA_DIR),
            "--repo",
            "stranske/Pension-Data",
        ],
        cwd=_REPO_ROOT,
        text=True,
        capture_output=True,
    )


def _validation_error_points_to(
    completed: subprocess.CompletedProcess[str], *path_parts: str
) -> bool:
    stderr = completed.stderr.lower()
    return all(part.lower() in stderr for part in path_parts)


def _declared_formats(node: object) -> set[str]:
    if isinstance(node, list):
        return set().union(*(_declared_formats(item) for item in node))
    if not isinstance(node, dict):
        return set()
    found = set().union(*(_declared_formats(value) for value in node.values()))
    if isinstance(node.get("format"), str):
        found.add(node["format"])
    return found


def test_contract_schema_formats_have_installed_checkers() -> None:
    """The dev install must supply every format checker the contract schemas need.

    jsonschema omits `date-time` and `uri` when their optional validators are absent, and the run
    validator then exits with a traceback instead of a report.
    """

    formats = set().union(
        *(_declared_formats(_load(path)) for path in _SCHEMA_DIR.glob("*.schema.json"))
    )
    assert {"date-time", "uri"} <= formats

    spec = importlib.util.spec_from_file_location("validate_run_contract", _VALIDATOR)
    assert spec is not None and spec.loader is not None
    validator = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = validator
    try:
        spec.loader.exec_module(validator)
        checker = validator._required_format_checker(*sorted(formats))
    finally:
        sys.modules.pop(spec.name, None)

    assert checker.conforms("2026-01-01T00:00:00+00:00", "date-time")
    assert not checker.conforms("not-a-timestamp", "date-time")
    assert not checker.conforms("not a uri", "uri")


def test_reference_run_validates_strictly(tmp_path: Path) -> None:
    paths = valid_reference_run(tmp_path)
    completed = _validate(paths["run_json"], paths["manifest"])
    assert completed.returncode == 0, completed.stderr

    run_payload = _load(paths["run_json"])
    manifest = _load(paths["manifest"])
    assert run_payload["schema_version"] == "run-contract/v1"
    assert run_payload["repo"] == "stranske/Pension-Data"
    assert run_payload["tool"] == "one-pdf-pilot"
    assert run_payload["cost"] == {"input_tokens": 0, "output_tokens": 0, "usd": 0}
    assert run_payload["latency"]["wall_ms"] == 123.4
    assert run_payload["evidence_refs"]
    assert run_payload["identity_refs"]
    assert run_payload["data_quality"]["overall_status"] == "ok"
    assert "rows" not in run_payload
    assert "rows" not in run_payload["data_quality"]

    manifest_ids = {artifact["artifact_id"] for artifact in manifest["artifacts"]}
    assert set(run_payload["outputs"]["artifact_ids"]) == manifest_ids
    for artifact in manifest["artifacts"]:
        assert len(artifact["sha256"]) == 64

    identity_artifacts = [
        artifact
        for artifact in manifest["artifacts"]
        if artifact["artifact_id"].startswith("identity-map:")
    ]
    assert identity_artifacts
    published_refs: set[str] = set()
    artifact_root = paths["manifest"].parent
    for artifact in identity_artifacts:
        assert artifact["kind"] == "data"
        assert artifact["media_type"] == "application/json"
        identity_path = artifact_root / artifact["path"]
        raw_payload = identity_path.read_bytes()
        identity_map = json.loads(raw_payload)
        assert identity_map["schema_version"] == "identity-map/v1"
        assert identity_map["publisher"] == "stranske/Pension-Data"
        assert identity_map["published_at"] == "2026-01-01T00:00:00+00:00"
        assert identity_map["entity_type"] == artifact["artifact_id"].removeprefix("identity-map:")
        assert identity_map["entries"]
        for identity in identity_map["entries"]:
            canonical_id = identity["canonical_id"]
            assert re.fullmatch(r"[a-z0-9_]+:[a-z0-9][a-z0-9_.:-]*", canonical_id)
            published_refs.add(canonical_id)
        assert artifact["sha256"] == hashlib.sha256(raw_payload).hexdigest()
        assert artifact["bytes"] == len(raw_payload)

    assert run_payload["identity_refs"] == sorted(published_refs)
    artifacts_by_id = {artifact["artifact_id"]: artifact for artifact in manifest["artifacts"]}
    workspace_artifact = artifacts_by_id["one-pdf-pilot:workspace_bundle_json"]
    workspace_path = artifact_root / workspace_artifact["path"]
    workspace_bytes = workspace_path.read_bytes()
    assert json.loads(workspace_bytes)["data_origin"] == "generated"
    assert workspace_artifact["sha256"] == hashlib.sha256(workspace_bytes).hexdigest()
    assert workspace_artifact["bytes"] == len(workspace_bytes)
    for evidence_id in run_payload["evidence_refs"]:
        evidence_path = artifact_root / artifacts_by_id[evidence_id]["path"]
        evidence_payload = json.loads(evidence_path.read_text(encoding="utf-8"))
        assert evidence_payload["entity_ref"] in published_refs


def test_documented_one_pdf_pilot_command_emits_backplane_artifacts(tmp_path: Path) -> None:
    output_root = tmp_path / "documented-command"
    completed = subprocess.run(
        [
            sys.executable,
            "scripts/run_one_pdf_pilot.py",
            "--pdf-path",
            str(_FIXTURE),
            "--plan-id",
            "CA-PERS",
            "--plan-period",
            "FY2024",
            "--effective-date",
            "2024-06-30",
            "--ingestion-date",
            "2026-01-01",
            "--output-root",
            str(output_root),
            "--run-id",
            "pension-data-backplane-cli-test",
        ],
        cwd=_REPO_ROOT,
        env=_subprocess_env(),
        text=True,
        capture_output=True,
    )
    assert completed.returncode == 0, completed.stderr
    result = json.loads(completed.stdout)
    run_json = Path(result["backplane_run_json"])
    manifest = Path(result["backplane_manifest_json"])
    assert run_json == output_root / "run.json"
    assert manifest == output_root / "manifest.json"
    assert run_json.exists()
    assert manifest.exists()
    validation = _validate(run_json, manifest)
    assert validation.returncode == 0, validation.stderr


def test_run_id_is_deterministic_for_same_pilot_input(tmp_path: Path) -> None:
    first = valid_reference_run(tmp_path / "first")
    second = valid_reference_run(tmp_path / "second")
    assert _load(first["run_json"])["run_id"] == _load(second["run_json"])["run_id"]


def test_negative_cost_is_rejected(tmp_path: Path) -> None:
    paths = valid_reference_run(tmp_path)
    run_payload = _load(paths["run_json"])
    run_payload["cost"]["usd"] = -0.01
    paths["run_json"].write_text(json.dumps(run_payload, indent=2), encoding="utf-8")

    completed = _validate(paths["run_json"], paths["manifest"])
    assert completed.returncode != 0
    assert _validation_error_points_to(completed, "cost", "usd"), completed.stderr


def test_negative_latency_is_rejected(tmp_path: Path) -> None:
    paths = valid_reference_run(tmp_path)
    run_payload = _load(paths["run_json"])
    run_payload["latency"]["wall_ms"] = -1
    paths["run_json"].write_text(json.dumps(run_payload, indent=2), encoding="utf-8")

    completed = _validate(paths["run_json"], paths["manifest"])
    assert completed.returncode != 0
    assert _validation_error_points_to(completed, "latency", "wall_ms"), completed.stderr


def test_raw_payload_fields_are_rejected(tmp_path: Path) -> None:
    paths = valid_reference_run(tmp_path)
    run_payload = _load(paths["run_json"])
    run_payload["outputs"]["summary"]["rows"] = [{"funded_ratio": 0.784}]
    paths["run_json"].write_text(json.dumps(run_payload, indent=2), encoding="utf-8")

    completed = _validate(paths["run_json"], paths["manifest"])
    assert completed.returncode != 0
    assert "unsafe raw payload field 'rows'" in completed.stderr


def test_required_sections_are_enforced(tmp_path: Path) -> None:
    paths = valid_reference_run(tmp_path)
    run_payload = _load(paths["run_json"])
    del run_payload["data_quality"]
    paths["run_json"].write_text(json.dumps(run_payload, indent=2), encoding="utf-8")

    completed = _validate(paths["run_json"], paths["manifest"])
    assert completed.returncode != 0
    assert "registry requires section 'data_quality'" in completed.stderr


def test_manifest_must_cover_all_artifacts(tmp_path: Path) -> None:
    paths = valid_reference_run(tmp_path)
    run_payload = _load(paths["run_json"])
    manifest = _load(paths["manifest"])
    broken = copy.deepcopy(manifest)
    missing_id = run_payload["outputs"]["artifact_ids"][0]
    broken["artifacts"] = [
        artifact for artifact in broken["artifacts"] if artifact["artifact_id"] != missing_id
    ]
    paths["manifest"].write_text(json.dumps(broken, indent=2), encoding="utf-8")

    manifest_ids = {artifact["artifact_id"] for artifact in broken["artifacts"]}
    assert missing_id in set(run_payload["outputs"]["artifact_ids"])
    assert missing_id not in manifest_ids, "artifact missing from manifest"

    completed = _validate(paths["run_json"], paths["manifest"])
    assert completed.returncode != 0
    assert f"artifact_id '{missing_id}' not in manifest" in completed.stderr
