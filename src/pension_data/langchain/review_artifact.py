"""Contract helpers for the first static UI/LangChain review artifact."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import warnings
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from pension_data.coverage.readiness import (
    infer_latest_run_ledger_path_for_readiness_csv,
    load_readiness_run_binding,
    readiness_run_binding_path_for_csv,
)
from pension_data.sources.schema import is_official_source_authority_tier

REVIEWABLE_FINDINGS_SCHEMA_VERSION = 1
REVIEWABLE_FINDINGS_ARTIFACT_TYPE = "pension_data.reviewable_findings"
REVIEWABLE_FINDINGS_ARTIFACT_PATH = (
    "docs/data/reviewable-findings/extraction-quality-dashboard.json"
)
REVIEWABLE_FINDINGS_SCHEMA_PATH = "docs/data/reviewable-findings/findings.schema.json"
REVIEWABLE_FINDINGS_FIRST_SLICE_ID = "extraction_quality_dashboard"

ReviewFindingSeverity = Literal["info", "warning", "blocker"]

REQUIRED_ARTIFACT_FIELDS: tuple[str, ...] = (
    "artifact_type",
    "schema_version",
    "artifact_id",
    "generated_at",
    "source_artifact_ids",
    "slice",
    "findings",
    "langchain_actions",
)
REQUIRED_SLICE_FIELDS: tuple[str, ...] = (
    "slice_id",
    "title",
    "metric_family",
    "description",
)
REQUIRED_FINDING_FIELDS: tuple[str, ...] = (
    "finding_id",
    "entity",
    "period",
    "metric_family",
    "metric",
    "value",
    "confidence",
    "provenance_refs",
    "citations",
)
MINIMAL_FINDING_FIELDS: tuple[str, ...] = (
    "finding_id",
    "entity",
    "period",
    "metric_family",
    "confidence",
    "provenance_refs",
    "citations",
)
ALLOWED_SEVERITIES: frozenset[str] = frozenset({"info", "warning", "blocker"})
ALLOWED_LANGCHAIN_ACTIONS: frozenset[str] = frozenset({"explain", "compare"})


class ReviewableFindingsArtifactError(ValueError):
    """Raised when a reviewable findings artifact violates the contract."""


def reviewable_findings_schema() -> dict[str, object]:
    """Return the machine-readable contract for static UI and LangChain consumers."""
    minimal_schema = minimal_findings_json_schema()
    return {
        "artifact_type": REVIEWABLE_FINDINGS_ARTIFACT_TYPE,
        "schema_version": REVIEWABLE_FINDINGS_SCHEMA_VERSION,
        "artifact_path": REVIEWABLE_FINDINGS_ARTIFACT_PATH,
        "required_artifact_fields": list(REQUIRED_ARTIFACT_FIELDS),
        "slice": {
            "required_fields": list(REQUIRED_SLICE_FIELDS),
            "first_slice": REVIEWABLE_FINDINGS_FIRST_SLICE_ID,
        },
        "findings": {
            "required_fields": list(REQUIRED_FINDING_FIELDS),
            "allowed_severity": sorted(ALLOWED_SEVERITIES),
            "required_filter_fields": ["entity", "period", "metric_family", "confidence"],
        },
        "langchain_actions": {
            "allowed_actions": sorted(ALLOWED_LANGCHAIN_ACTIONS),
            "required_request_fields": ["action", "question", "finding_ids"],
            "required_output_fields": [
                "request_id",
                "generated_at",
                "summary",
                "citations",
                "artifact_path",
            ],
        },
        "minimal_findings_json_schema": minimal_schema,
    }


def minimal_findings_json_schema() -> dict[str, object]:
    """Return the minimal finding fields consumed by static UI and LangChain explainers."""
    return {
        "required_fields": list(MINIMAL_FINDING_FIELDS),
        "required_filter_fields": ["entity", "period", "metric_family", "confidence"],
        "required_provenance_fields": ["provenance_refs", "citations"],
    }


def _require_mapping(value: object, *, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ReviewableFindingsArtifactError(f"{path} must be an object")
    return value


def _require_string(value: object, *, path: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ReviewableFindingsArtifactError(f"{path} must be a non-empty string")
    return value


def _require_string_sequence(value: object, *, path: str) -> tuple[str, ...]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        raise ReviewableFindingsArtifactError(f"{path} must be a list of strings")
    normalized: list[str] = []
    for index, item in enumerate(value):
        normalized.append(_require_string(item, path=f"{path}[{index}]"))
    if not normalized:
        raise ReviewableFindingsArtifactError(f"{path} must not be empty")
    return tuple(normalized)


def _validate_required_fields(
    payload: Mapping[str, Any], *, required_fields: Sequence[str], path: str
) -> None:
    missing = [field for field in required_fields if field not in payload]
    if missing:
        joined = ", ".join(missing)
        raise ReviewableFindingsArtifactError(f"{path} missing required fields: {joined}")


def validate_reviewable_findings_artifact(artifact: Mapping[str, Any]) -> None:
    """Validate a reviewable findings artifact before publishing it to the static path."""
    _validate_required_fields(
        artifact,
        required_fields=REQUIRED_ARTIFACT_FIELDS,
        path="artifact",
    )
    if artifact["artifact_type"] != REVIEWABLE_FINDINGS_ARTIFACT_TYPE:
        raise ReviewableFindingsArtifactError(
            f"artifact_type must be {REVIEWABLE_FINDINGS_ARTIFACT_TYPE}"
        )
    if artifact["schema_version"] != REVIEWABLE_FINDINGS_SCHEMA_VERSION:
        raise ReviewableFindingsArtifactError(
            f"schema_version must be {REVIEWABLE_FINDINGS_SCHEMA_VERSION}"
        )
    _require_string(artifact["artifact_id"], path="artifact.artifact_id")
    _require_string(artifact["generated_at"], path="artifact.generated_at")
    _require_string_sequence(
        artifact["source_artifact_ids"],
        path="artifact.source_artifact_ids",
    )

    slice_payload = _require_mapping(artifact["slice"], path="artifact.slice")
    _validate_required_fields(
        slice_payload,
        required_fields=REQUIRED_SLICE_FIELDS,
        path="artifact.slice",
    )
    for field in REQUIRED_SLICE_FIELDS:
        _require_string(slice_payload[field], path=f"artifact.slice.{field}")
    if slice_payload["slice_id"] != REVIEWABLE_FINDINGS_FIRST_SLICE_ID:
        raise ReviewableFindingsArtifactError(
            "artifact.slice.slice_id must be " f"{REVIEWABLE_FINDINGS_FIRST_SLICE_ID}"
        )

    findings = artifact["findings"]
    if not isinstance(findings, Sequence) or isinstance(findings, (str, bytes, bytearray)):
        raise ReviewableFindingsArtifactError("artifact.findings must be a list")
    if not findings:
        raise ReviewableFindingsArtifactError("artifact.findings must not be empty")
    finding_ids: set[str] = set()
    for index, item in enumerate(findings):
        finding = _require_mapping(item, path=f"artifact.findings[{index}]")
        _validate_required_fields(
            finding,
            required_fields=REQUIRED_FINDING_FIELDS,
            path=f"artifact.findings[{index}]",
        )
        for field in (
            "finding_id",
            "entity",
            "period",
            "metric_family",
            "metric",
        ):
            _require_string(finding[field], path=f"artifact.findings[{index}].{field}")
        if finding["finding_id"] in finding_ids:
            raise ReviewableFindingsArtifactError(
                f"artifact.findings[{index}].finding_id duplicates an earlier finding: "
                f"{finding['finding_id']}"
            )
        finding_ids.add(finding["finding_id"])
        confidence = finding["confidence"]
        if (
            isinstance(confidence, bool)
            or not isinstance(confidence, int | float)
            or not 0 <= confidence <= 1
        ):
            raise ReviewableFindingsArtifactError(
                f"artifact.findings[{index}].confidence must be between 0 and 1"
            )
        severity = finding.get("severity", "info")
        if severity not in ALLOWED_SEVERITIES:
            raise ReviewableFindingsArtifactError(
                f"artifact.findings[{index}].severity must be one of "
                f"{sorted(ALLOWED_SEVERITIES)}"
            )
        _require_string_sequence(
            finding["provenance_refs"],
            path=f"artifact.findings[{index}].provenance_refs",
        )
        _require_string_sequence(
            finding["citations"],
            path=f"artifact.findings[{index}].citations",
        )

    actions = artifact["langchain_actions"]
    if not isinstance(actions, Sequence) or isinstance(actions, (str, bytes, bytearray)):
        raise ReviewableFindingsArtifactError("artifact.langchain_actions must be a list")
    available_actions = set()
    for index, item in enumerate(actions):
        action = _require_mapping(item, path=f"artifact.langchain_actions[{index}]")
        name = _require_string(
            action.get("action"),
            path=f"artifact.langchain_actions[{index}].action",
        )
        if name not in ALLOWED_LANGCHAIN_ACTIONS:
            raise ReviewableFindingsArtifactError(
                f"artifact.langchain_actions[{index}].action must be one of "
                f"{sorted(ALLOWED_LANGCHAIN_ACTIONS)}"
            )
        _require_string(
            action.get("question"),
            path=f"artifact.langchain_actions[{index}].question",
        )
        action_finding_ids = _require_string_sequence(
            action.get("finding_ids"),
            path=f"artifact.langchain_actions[{index}].finding_ids",
        )
        unknown_finding_ids = sorted(set(action_finding_ids) - finding_ids)
        if unknown_finding_ids:
            raise ReviewableFindingsArtifactError(
                f"artifact.langchain_actions[{index}].finding_ids reference "
                f"unknown findings: {', '.join(unknown_finding_ids)}"
            )
        if name == "compare" and len(set(action_finding_ids)) < 2:
            raise ReviewableFindingsArtifactError(
                f"artifact.langchain_actions[{index}].finding_ids must include "
                "at least two distinct findings for compare"
            )
        available_actions.add(name)
    required_actions = {"explain"}
    if len(findings) >= 2:
        required_actions.add("compare")
    if available_actions != required_actions:
        joined = " and ".join(sorted(required_actions))
        raise ReviewableFindingsArtifactError(f"artifact.langchain_actions must include {joined}")


MAX_REAL_DATA_FINDINGS = 25
REQUIRED_READINESS_COLUMNS: frozenset[str] = frozenset(
    {"plan_id", "plan_period", "is_extraction_ready"}
)


def _normalize_generated_at(generated_at: str | None) -> str:
    if generated_at:
        return generated_at
    now = datetime.now(UTC)
    return now.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _normalize_artifact_date(artifact_date: str | None) -> str:
    if artifact_date:
        return artifact_date
    return datetime.now(UTC).date().isoformat()


def _read_persistence_contract(path: Path) -> Mapping[str, Any]:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise ReviewableFindingsArtifactError(f"source artifact not found: {path}") from exc
    except OSError as exc:
        raise ReviewableFindingsArtifactError(f"source artifact unreadable: {path}: {exc}") from exc
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ReviewableFindingsArtifactError(
            f"source artifact failed to parse as JSON: {path}: {exc.msg}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise ReviewableFindingsArtifactError(
            f"persistence contract at {path} must be a JSON object"
        )
    return payload


def _require_string_column_sequence(
    value: object, *, path: str, required_columns: frozenset[str]
) -> frozenset[str]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        raise ReviewableFindingsArtifactError(f"{path} must be a list of column names")
    columns = {item.strip() for item in value if isinstance(item, str) and item.strip()}
    missing = sorted(required_columns - columns)
    if missing:
        raise ReviewableFindingsArtifactError(
            f"{path} missing required columns: {', '.join(missing)}"
        )
    return frozenset(columns)


def _readiness_contract_columns(
    contract: Mapping[str, Any], *, contract_path: Path
) -> frozenset[str]:
    for key in ("source_authority_readiness", "readiness", "staging_core_metrics"):
        if key in contract:
            return _require_string_column_sequence(
                contract[key],
                path=f"{contract_path}.{key}",
                required_columns=frozenset({"plan_id", "plan_period"}),
            )
    raise ReviewableFindingsArtifactError(
        f"persistence contract at {contract_path} must define source_authority_readiness, "
        "readiness, or staging_core_metrics columns"
    )


def _load_foundation_latest_run_ledger(path: Path) -> Mapping[str, Any]:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise ReviewableFindingsArtifactError(f"foundation run ledger not found: {path}") from exc
    except OSError as exc:
        raise ReviewableFindingsArtifactError(
            f"foundation run ledger unreadable: {path}: {exc}"
        ) from exc
    except UnicodeError as exc:
        raise ReviewableFindingsArtifactError(
            f"foundation run ledger is not valid UTF-8: {path}: {exc}"
        ) from exc
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ReviewableFindingsArtifactError(
            f"foundation run ledger failed to parse as JSON: {path}: {exc.msg}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise ReviewableFindingsArtifactError(
            f"foundation run ledger at {path} must be a JSON object"
        )
    return payload


def _read_readiness_bytes(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except FileNotFoundError as exc:
        raise ReviewableFindingsArtifactError(f"source artifact not found: {path}") from exc
    except OSError as exc:
        raise ReviewableFindingsArtifactError(f"source artifact unreadable: {path}: {exc}") from exc


def _assert_foundation_readiness_matches_latest_run(
    readiness_csv_path: Path,
    *,
    latest_run_ledger_path: Path | None = None,
) -> bytes | None:
    """Refuse stale foundation readiness when the latest run ledger is failed or mismatched."""
    ledger_path = latest_run_ledger_path
    if ledger_path is None:
        ledger_path = infer_latest_run_ledger_path_for_readiness_csv(readiness_csv_path)
    if ledger_path is None:
        return None

    ledger = _load_foundation_latest_run_ledger(ledger_path)
    run_id = ledger.get("run_id")
    status = ledger.get("status")
    execution_id = ledger.get("execution_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ReviewableFindingsArtifactError(
            f"foundation run ledger at {ledger_path} is missing run_id"
        )
    if status != "success":
        raise ReviewableFindingsArtifactError(
            "foundation latest run "
            f"{run_id} has status {status!r}; refusing readiness from {readiness_csv_path}"
        )
    if not isinstance(execution_id, str) or not execution_id.strip():
        raise ReviewableFindingsArtifactError(
            f"foundation run ledger at {ledger_path} is missing execution_id"
        )

    binding_path = readiness_run_binding_path_for_csv(readiness_csv_path)
    if not binding_path.is_file():
        resolved_csv = readiness_csv_path.resolve()
        resolved_binding_path = readiness_run_binding_path_for_csv(resolved_csv)
        resolved_ledger_path = infer_latest_run_ledger_path_for_readiness_csv(resolved_csv)
        if (
            resolved_binding_path != binding_path
            and resolved_ledger_path is not None
            and resolved_ledger_path.resolve() == ledger_path.resolve()
            and resolved_binding_path.is_file()
        ):
            binding_path = resolved_binding_path
    if not binding_path.is_file():
        raise ReviewableFindingsArtifactError(
            f"readiness CSV at {readiness_csv_path} has no run binding at {binding_path}"
        )
    try:
        binding = load_readiness_run_binding(binding_path)
    except ValueError as exc:
        raise ReviewableFindingsArtifactError(str(exc)) from exc

    bound_csv = Path(binding["readiness_rows_csv"]).resolve()
    if bound_csv != readiness_csv_path.resolve():
        raise ReviewableFindingsArtifactError(
            "readiness run binding "
            f"{binding_path} targets {bound_csv}, not {readiness_csv_path.resolve()}"
        )
    bound_ledger = Path(binding["latest_run_ledger_json"]).resolve()
    if bound_ledger != ledger_path.resolve():
        raise ReviewableFindingsArtifactError(
            "readiness run binding "
            f"{binding_path} references ledger {bound_ledger}, expected {ledger_path.resolve()}"
        )
    if binding["run_id"] != run_id:
        raise ReviewableFindingsArtifactError(
            f"readiness run binding run_id {binding['run_id']!r} does not match "
            f"foundation latest run {run_id!r}"
        )
    if binding["execution_id"] != execution_id:
        raise ReviewableFindingsArtifactError(
            f"readiness run binding execution_id {binding['execution_id']!r} does not match "
            f"foundation latest run execution_id {execution_id!r}"
        )
    readiness_bytes = _read_readiness_bytes(readiness_csv_path)
    actual_sha256 = hashlib.sha256(readiness_bytes).hexdigest()
    expected_sha256 = binding["readiness_rows_csv_sha256"]
    if actual_sha256 != expected_sha256:
        raise ReviewableFindingsArtifactError(
            f"readiness run binding {binding_path} digest mismatch for {readiness_csv_path}: "
            f"expected {expected_sha256}, got {actual_sha256}"
        )
    return readiness_bytes


def _read_readiness_rows(path: Path, *, raw_bytes: bytes | None = None) -> list[dict[str, str]]:
    content_bytes = _read_readiness_bytes(path) if raw_bytes is None else raw_bytes
    try:
        text = content_bytes.decode("utf-8")
    except UnicodeError as exc:
        raise ReviewableFindingsArtifactError(
            f"source artifact is not valid UTF-8: {path}: {exc}"
        ) from exc
    try:
        reader = csv.DictReader(io.StringIO(text, newline=""))
        if reader.fieldnames is None:
            raise ReviewableFindingsArtifactError(f"readiness CSV at {path} has no header row")
        missing = sorted(REQUIRED_READINESS_COLUMNS - set(reader.fieldnames))
        if missing:
            raise ReviewableFindingsArtifactError(
                f"readiness CSV at {path} missing required columns: {', '.join(missing)}"
            )
        rows = [dict(row) for row in reader]
    except csv.Error as exc:
        raise ReviewableFindingsArtifactError(
            f"source artifact failed to parse as CSV: {path}: {exc}"
        ) from exc
    if not rows:
        raise ReviewableFindingsArtifactError(
            f"readiness CSV at {path} has no rows; cannot derive findings"
        )
    return rows


def _readiness_row_key(row: Mapping[str, str]) -> tuple[str, str] | None:
    plan_id = (row.get("plan_id") or "").strip()
    plan_period = (row.get("plan_period") or "").strip()
    if not plan_id or not plan_period:
        return None
    return plan_id, plan_period


def _readiness_row_is_ready(row: Mapping[str, str]) -> bool:
    return (row.get("is_extraction_ready") or "").strip().lower() in {"true", "1", "yes"}


def _readiness_row_is_official_ready(row: Mapping[str, str]) -> bool:
    if not _readiness_row_is_ready(row):
        return False
    tier = (row.get("source_authority_tier") or "").strip().lower()
    resolution = (row.get("official_resolution_state") or "").strip().lower()
    if resolution in {"available_non_official_only", "not_found", "unresolved"}:
        return False
    return tier not in {
        "high-confidence-third-party",
        "tier_2",
        "tier_3",
        "third_party",
        "non_official",
    }


_READINESS_BLOCKED_STATES = frozenset({"blocked_source", "blocked_quality"})
_READINESS_BLOCKER_MISMATCH_REASONS = frozenset({"wrong_plan", "stale_period", "non_official_only"})
_READINESS_BLOCKED_OFFICIAL_RESOLUTION = frozenset(
    {"not_found", "available_non_official_only", "unresolved"}
)


def _readiness_row_derived_blocker(row: Mapping[str, str]) -> str:
    """Return operator-facing blocker text aligned with coverage.readiness derivation."""
    mismatch = (row.get("mismatch_reason") or "").strip().lower()
    if mismatch in _READINESS_BLOCKER_MISMATCH_REASONS:
        return mismatch
    resolution = (row.get("official_resolution_state") or "").strip().lower()
    if resolution == "available_non_official_only":
        return "non_official_only"
    if resolution == "not_found":
        return "official_source_unresolved"
    blocker = (row.get("extraction_blocker_reason") or "").strip()
    if blocker:
        return blocker
    if mismatch == "non_official_only":
        return "non_official_only"
    if resolution in _READINESS_BLOCKED_OFFICIAL_RESOLUTION:
        return (
            "non_official_only"
            if resolution == "available_non_official_only"
            else ("official_source_unresolved")
        )
    tier = (row.get("source_authority_tier") or "").strip()
    if tier and not is_official_source_authority_tier(tier):
        return "authority_resolution_mismatch"
    return ""


def _readiness_row_ready_flag_contradicts_context(row: Mapping[str, str]) -> bool:
    """True when is_extraction_ready=true disagrees with authority, blocker, or state columns."""
    if not _readiness_row_is_ready(row) or not _readiness_has_source_context(row):
        return False
    readiness_state = (row.get("readiness_state") or "").strip().lower()
    if readiness_state in _READINESS_BLOCKED_STATES:
        return True
    mismatch = (row.get("mismatch_reason") or "").strip().lower()
    if mismatch in _READINESS_BLOCKER_MISMATCH_REASONS:
        return True
    resolution = (row.get("official_resolution_state") or "").strip().lower()
    if resolution in _READINESS_BLOCKED_OFFICIAL_RESOLUTION:
        return True
    if (row.get("extraction_blocker_reason") or "").strip():
        return True
    tier = (row.get("source_authority_tier") or "").strip()
    return bool(tier and not is_official_source_authority_tier(tier))


def _readiness_row_counts_for_all_ready(
    row: Mapping[str, str],
    *,
    plan_id: str,
    plan_period: str,
) -> bool:
    if not _readiness_row_is_ready(row):
        return False
    if _readiness_row_ready_flag_contradicts_context(row):
        blocker = _readiness_row_derived_blocker(row) or "readiness_context_mismatch"
        warnings.warn(
            f"readiness CSV row for {plan_id} {plan_period} sets is_extraction_ready=true "
            f"but source context indicates blocked ({blocker}); treating row as not ready",
            RuntimeWarning,
            stacklevel=4,
        )
        return False
    return True


def _readiness_row_counts_for_official_ready(
    row: Mapping[str, str],
    *,
    plan_id: str,
    plan_period: str,
) -> bool:
    if not _readiness_row_is_official_ready(row):
        return False
    if _readiness_row_ready_flag_contradicts_context(row):
        blocker = _readiness_row_derived_blocker(row) or "readiness_context_mismatch"
        warnings.warn(
            f"readiness CSV row for {plan_id} {plan_period} sets is_extraction_ready=true "
            f"but source context indicates blocked ({blocker}); row cannot vote official ready",
            RuntimeWarning,
            stacklevel=4,
        )
        return False
    return True


def _readiness_has_source_context(row: Mapping[str, str]) -> bool:
    return any(
        (row.get(column) or "").strip()
        for column in (
            "source_authority_tier",
            "readiness_state",
            "extraction_blocker_reason",
            "mismatch_reason",
            "official_resolution_state",
        )
    )


def _readiness_source_context_ref(
    row: Mapping[str, str], *, readiness_path: Path, plan_id: str, plan_period: str
) -> str:
    tier = (row.get("source_authority_tier") or "").strip() or "unknown"
    state = (row.get("readiness_state") or "").strip() or (
        "ready" if _readiness_row_is_ready(row) else "not_ready"
    )
    blocker = (
        (row.get("extraction_blocker_reason") or "").strip()
        or (row.get("mismatch_reason") or "").strip()
        or "none"
    )
    return (
        f"{readiness_path.as_posix()}#{plan_id}:{plan_period}"
        f":source_authority_tier={tier}:readiness_state={state}"
        f":extraction_blocker_reason={blocker}"
    )


def _finding_from_readiness_rows(
    rows: Sequence[Mapping[str, str]],
    *,
    plan_id: str,
    plan_period: str,
    contract_path: Path,
    readiness_path: Path,
) -> dict[str, Any]:
    """Aggregate source rows for one plan-period into a single deterministic finding."""
    all_ready = all(
        _readiness_row_counts_for_all_ready(row, plan_id=plan_id, plan_period=plan_period)
        for row in rows
    )
    has_official_ready = any(
        _readiness_row_counts_for_official_ready(row, plan_id=plan_id, plan_period=plan_period)
        for row in rows
    )
    is_ready = all_ready or has_official_ready

    provenance_refs = [f"{readiness_path.as_posix()}#{plan_id}:{plan_period}"]
    if len(rows) > 1 or any(_readiness_has_source_context(row) for row in rows):
        provenance_refs.extend(
            sorted(
                {
                    _readiness_source_context_ref(
                        row,
                        readiness_path=readiness_path,
                        plan_id=plan_id,
                        plan_period=plan_period,
                    )
                    for row in rows
                }
            )
        )
    citations = [
        contract_path.as_posix(),
        readiness_path.as_posix(),
    ]
    extra_citations = sorted(
        {
            (row.get(col) or "").strip()
            for row in rows
            for col in ("source_url", "annual_report_source_url")
            if (row.get(col) or "").strip()
            and (row.get(col) or "").strip() not in {"not_found", *citations}
        }
    )
    citations.extend(extra_citations)

    return {
        "finding_id": f"finding:{plan_id}:{plan_period}:extraction-readiness",
        "entity": plan_id,
        "period": plan_period,
        "metric_family": "extraction_quality",
        "metric": "extraction_readiness",
        "value": 1.0 if is_ready else 0.0,
        "confidence": 1.0,
        "severity": "info" if is_ready else "warning",
        "provenance_refs": provenance_refs,
        "citations": citations,
    }


def _finding_from_readiness_row(
    row: Mapping[str, str], *, contract_path: Path, readiness_path: Path
) -> dict[str, Any] | None:
    key = _readiness_row_key(row)
    if key is None:
        return None
    plan_id, plan_period = key
    return _finding_from_readiness_rows(
        (row,),
        plan_id=plan_id,
        plan_period=plan_period,
        contract_path=contract_path,
        readiness_path=readiness_path,
    )


def _build_from_sources(
    *,
    persistence_contract_path: Path,
    readiness_csv_path: Path,
    generated_at: str,
    artifact_date: str,
    foundation_latest_run_ledger_path: Path | None = None,
) -> dict[str, Any]:
    verified_readiness_bytes = _assert_foundation_readiness_matches_latest_run(
        readiness_csv_path,
        latest_run_ledger_path=foundation_latest_run_ledger_path,
    )
    persistence_contract = _read_persistence_contract(persistence_contract_path)
    contract_columns = _readiness_contract_columns(
        persistence_contract,
        contract_path=persistence_contract_path,
    )
    missing_contract_columns = sorted(
        REQUIRED_READINESS_COLUMNS - contract_columns - frozenset({"is_extraction_ready"})
    )
    if missing_contract_columns:
        raise ReviewableFindingsArtifactError(
            f"persistence contract at {persistence_contract_path} does not describe "
            f"required readiness columns: {', '.join(missing_contract_columns)}"
        )
    rows = _read_readiness_rows(readiness_csv_path, raw_bytes=verified_readiness_bytes)

    rows_by_plan_period: dict[tuple[str, str], list[dict[str, str]]] = {}
    for row in rows:
        key = _readiness_row_key(row)
        if key is not None:
            rows_by_plan_period.setdefault(key, []).append(row)

    findings: list[dict[str, Any]] = []
    candidate_count = len(rows_by_plan_period)
    for plan_id, plan_period in sorted(rows_by_plan_period)[:MAX_REAL_DATA_FINDINGS]:
        findings.append(
            _finding_from_readiness_rows(
                rows_by_plan_period[(plan_id, plan_period)],
                plan_id=plan_id,
                plan_period=plan_period,
                contract_path=persistence_contract_path,
                readiness_path=readiness_csv_path,
            )
        )
    if not findings:
        raise ReviewableFindingsArtifactError(
            f"readiness CSV at {readiness_csv_path} contains no rows with plan_id and plan_period"
        )

    truncated = candidate_count > len(findings)
    if truncated:
        warnings.warn(
            "reviewable findings artifact truncated real-data findings at "
            f"{MAX_REAL_DATA_FINDINGS} rows",
            RuntimeWarning,
            stacklevel=2,
        )

    action_finding_ids = [finding["finding_id"] for finding in findings]
    langchain_actions: list[dict[str, Any]] = [
        {
            "action": "explain",
            "question": "Explain the readiness drivers for this finding",
            "finding_ids": [action_finding_ids[0]],
        },
    ]
    if len(action_finding_ids) >= 2:
        langchain_actions.append(
            {
                "action": "compare",
                "question": "Compare readiness against another plan period",
                "finding_ids": action_finding_ids[:2],
            }
        )

    return {
        "artifact_type": REVIEWABLE_FINDINGS_ARTIFACT_TYPE,
        "schema_version": REVIEWABLE_FINDINGS_SCHEMA_VERSION,
        "artifact_id": f"extraction-quality-dashboard:{artifact_date}",
        "generated_at": generated_at,
        "total_candidate_findings": candidate_count,
        "truncated": truncated,
        "source_artifact_ids": [
            persistence_contract_path.as_posix(),
            readiness_csv_path.as_posix(),
        ],
        "slice": {
            "slice_id": REVIEWABLE_FINDINGS_FIRST_SLICE_ID,
            "title": "Extraction Quality Dashboard",
            "metric_family": "extraction_quality",
            "description": "Review extraction readiness derived from persistence and readiness artifacts.",
        },
        "findings": findings,
        "langchain_actions": langchain_actions,
    }


def build_extraction_quality_dashboard_artifact(
    *,
    generated_at: str | None = None,
    artifact_date: str | None = None,
    persistence_contract_path: str | Path | None = None,
    readiness_csv_path: str | Path | None = None,
    foundation_latest_run_ledger_path: str | Path | None = None,
) -> dict[str, Any]:
    """Build the extraction-quality dashboard artifact payload.

    When ``persistence_contract_path`` and ``readiness_csv_path`` are both
    provided, the generator reads them and derives finding rows from real
    extraction/readiness data. If either path is missing, unreadable, or fails
    to parse, ``ReviewableFindingsArtifactError`` is raised before any
    hardcoded fallback can execute.

    Both source paths are required. The checked-in artifact at
    ``docs/data/reviewable-findings/extraction-quality-dashboard.json`` remains
    a stable contract sample, but runtime generation must use source artifacts
    instead of silently falling back to fixture data.
    """
    normalized_generated_at = _normalize_generated_at(generated_at)
    normalized_artifact_date = _normalize_artifact_date(artifact_date)

    if persistence_contract_path is None or readiness_csv_path is None:
        raise ReviewableFindingsArtifactError(
            "both persistence_contract_path and readiness_csv_path must be provided"
        )
    ledger_path = (
        Path(foundation_latest_run_ledger_path)
        if foundation_latest_run_ledger_path is not None
        else None
    )
    return _build_from_sources(
        persistence_contract_path=Path(persistence_contract_path),
        readiness_csv_path=Path(readiness_csv_path),
        generated_at=normalized_generated_at,
        artifact_date=normalized_artifact_date,
        foundation_latest_run_ledger_path=ledger_path,
    )


def write_reviewable_findings_artifact(
    artifact: Mapping[str, Any],
    *,
    output_path: str | Path = REVIEWABLE_FINDINGS_ARTIFACT_PATH,
) -> Path:
    """Validate and write the artifact JSON to a deterministic output path."""
    validate_reviewable_findings_artifact(artifact)
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(artifact, indent=2) + "\n", encoding="utf-8")
    return path
