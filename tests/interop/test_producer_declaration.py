"""Interop producer declaration and reference-run contract tests."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

from pension_data.api.artifact_data import _load_run_rows
from pension_data.ops.backplane_emitter import build_backplane_reference_run
from pension_data.ops.one_pdf_pilot import _resolve_source_locators_for_run
from pension_data.quant.workspace_producer import build_quant_workspace

ROOT = Path(__file__).resolve().parents[2]
EMIT_SCRIPT = ROOT / "scripts" / "emit_reference_run.sh"
PRODUCER_PATH = ROOT / "interop" / "producer.json"
EVIDENCE_NAME = re.compile(r"^evidence-.+\.json$")
IGNORED_REFERENCE_FILES = frozenset({"run.json", "manifest.json"})


def _sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    existing = env.get("PYTHONPATH")
    src = str(ROOT / "src")
    env["PYTHONPATH"] = f"{src}{os.pathsep}{existing}" if existing else src
    return env


def _emit_reference_run(output: Path) -> None:
    subprocess.run(
        ["bash", str(EMIT_SCRIPT), str(output)],
        cwd=ROOT,
        check=True,
        timeout=120,
        env=_subprocess_env(),
    )


def _reference_file_map(root: Path) -> dict[str, str]:
    file_map: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        if rel in IGNORED_REFERENCE_FILES:
            continue
        file_map[rel] = _sha256_bytes(path.read_bytes())
    return file_map


def _pilot_run_dir(reference_root: Path) -> Path:
    pilot_root = reference_root / "one_pdf_pilot"
    runs = sorted(path for path in pilot_root.iterdir() if path.is_dir())
    assert runs, "reference run must emit one_pdf_pilot output"
    return runs[0]


def test_producer_declaration_points_at_reference_run_script() -> None:
    payload = json.loads(PRODUCER_PATH.read_text(encoding="utf-8"))
    assert payload["schema_version"] == "interop-producer/v1"
    assert payload["repo"] == "stranske/Pension-Data"
    command = payload["reference_run"]["command"]
    assert command == ["bash", "scripts/emit_reference_run.sh", "{output}"]
    assert payload["reference_run"]["timeout_seconds"] == 120


def test_reference_run_is_byte_identical_across_folders(tmp_path: Path) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"
    _emit_reference_run(first)
    _emit_reference_run(second)

    first_files = _reference_file_map(first)
    second_files = _reference_file_map(second)
    assert first_files.keys() == second_files.keys()
    mismatches = [rel for rel, digest in first_files.items() if second_files[rel] != digest]
    assert not mismatches, f"byte mismatches: {mismatches}"


def test_evidence_artifacts_close_over_evidence_refs(tmp_path: Path) -> None:
    reference_root = tmp_path / "reference"
    _emit_reference_run(reference_root)

    run_payload = json.loads((reference_root / "run.json").read_text(encoding="utf-8"))
    manifest_payload = json.loads((reference_root / "manifest.json").read_text(encoding="utf-8"))
    evidence_refs = run_payload["evidence_refs"]
    assert isinstance(evidence_refs, list) and evidence_refs

    evidence_artifacts = [
        artifact for artifact in manifest_payload["artifacts"] if artifact.get("kind") == "evidence"
    ]
    assert evidence_artifacts
    for artifact in evidence_artifacts:
        name = artifact["name"]
        assert isinstance(name, str)
        assert name == f"evidence-{artifact['artifact_id'].removeprefix('evidence:')}.json"
        assert EVIDENCE_NAME.match(name), f"unexpected evidence artifact name: {name!r}"

    artifact_ids = {artifact["artifact_id"] for artifact in evidence_artifacts}
    assert artifact_ids == set(evidence_refs)


def test_relative_and_absolute_manifest_paths_both_resolve(tmp_path: Path) -> None:
    reference_root = tmp_path / "reference"
    _emit_reference_run(reference_root)
    pilot_run = _pilot_run_dir(reference_root)
    manifest_path = pilot_run / "run_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    artifact_files = manifest["artifact_files"]
    assert isinstance(artifact_files, dict)

    build_backplane_reference_run(
        pilot_manifest_path=manifest_path,
        output_dir=reference_root,
        wall_ms=1.0,
        recorded_at="2026-01-01T00:00:00+00:00",
        repo_root=ROOT,
    )
    build_quant_workspace(pilot_run)
    _load_run_rows(reference_root, pilot_run)

    absolute_manifest_path = tmp_path / "run_manifest.absolute.json"
    absolute_files = {
        key: (
            str((pilot_run / str(value)).resolve())
            if not Path(str(value)).is_absolute()
            else str(value)
        )
        for key, value in artifact_files.items()
    }
    absolute_manifest = dict(manifest)
    absolute_manifest["artifact_files"] = absolute_files
    absolute_manifest_path.write_text(
        json.dumps(absolute_manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    build_backplane_reference_run(
        pilot_manifest_path=absolute_manifest_path,
        output_dir=reference_root,
        wall_ms=1.0,
        recorded_at="2026-01-01T00:00:00+00:00",
        repo_root=ROOT,
    )

    current_document_id = manifest["input"]["source_document_id"]
    prior_document_id = "prior:pilot-document"
    rerun_source_locator = "sources/rerun-locator.pdf"
    prior_relative_pdf = artifact_files["source_pdf"]

    prior_manifest_path = pilot_run / "prior_run_manifest.relative.json"
    prior_manifest = {
        "input": {"source_document_id": prior_document_id},
        "artifact_files": {"source_pdf": prior_relative_pdf},
    }
    prior_manifest_path.write_text(json.dumps(prior_manifest), encoding="utf-8")
    relative_locators = _resolve_source_locators_for_run(
        manifest_path=prior_manifest_path,
        source_document_id=current_document_id,
        source_locator=rerun_source_locator,
        skipped_outcomes=True,
    )
    assert relative_locators[prior_document_id] == prior_relative_pdf
    assert relative_locators[current_document_id] == rerun_source_locator

    prior_manifest_abs = pilot_run / "prior_run_manifest.absolute.json"
    prior_manifest_abs.write_text(
        json.dumps(
            {
                "input": {"source_document_id": prior_document_id},
                "artifact_files": {"source_pdf": absolute_files["source_pdf"]},
            }
        ),
        encoding="utf-8",
    )
    absolute_locators = _resolve_source_locators_for_run(
        manifest_path=prior_manifest_abs,
        source_document_id=current_document_id,
        source_locator=rerun_source_locator,
        skipped_outcomes=True,
    )
    assert absolute_locators[prior_document_id] == prior_relative_pdf
    assert absolute_locators[current_document_id] == rerun_source_locator

    relative_rows, relative_flows = _load_run_rows(reference_root, pilot_run)

    original_manifest_path = pilot_run / "run_manifest.json"
    original_manifest = original_manifest_path.read_text(encoding="utf-8")
    try:
        original_manifest_path.write_text(
            json.dumps(absolute_manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        build_quant_workspace(pilot_run)
        absolute_rows, absolute_flows = _load_run_rows(reference_root, pilot_run)
    finally:
        original_manifest_path.write_text(original_manifest, encoding="utf-8")

    assert len(relative_rows) == len(absolute_rows)
    assert len(relative_flows) == len(absolute_flows)
