"""One-PDF pilot harness for deterministic parser/orchestration artifact generation."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal, cast

from pension_data.coverage.component_completeness import (
    build_component_coverage_report_from_manifest,
)
from pension_data.db.models.artifacts import RawArtifactRecord
from pension_data.db.models.funded_actuarial import (
    FUNDED_ACTUARIAL_REQUIRED_METRICS,
    ExtractionDiagnostic,
    FundedActuarialStagingFact,
)
from pension_data.export.workspace_bundle import build_workspace_bundle, write_workspace_bundle
from pension_data.extract.actuarial.metrics import (
    TABLE_ROW_AMBIGUITY_KEY,
    RawFundedActuarialInput,
    extract_funded_and_actuarial_metrics,
)
from pension_data.extract.persistence import (
    build_schema_component_datasets,
    extraction_persistence_contract,
    write_extraction_persistence_artifacts,
)
from pension_data.interop.manager_table import (
    ManagerRow,
    discover_manager_table_pages,
    extract_manager_rows_from_bytes,
)
from pension_data.normalize.financial_units import UnitScale
from pension_data.ops.document_orchestration import (
    DocumentOrchestrationState,
    SourceDocumentJobItem,
    run_document_orchestration,
)
from pension_data.parser.pdf_pipeline import (
    ParserStageEvidence,
    PDFParserInput,
    PDFParserResult,
    parse_pdf_to_funded_input,
)
from pension_data.quality.parser_output_validation import validate_parser_outputs
from pension_data.sources.schema import SOURCE_AUTHORITY_TIERS, SourceAuthorityTier

# Sibling of the ``one_pdf_pilot`` run tree, so run discovery never reaches it.
ONE_PDF_PILOT_REVIEW_DIRNAME = "one_pdf_pilot_review"

_ALLOWED_UNIT_SCALES: tuple[UnitScale, ...] = ("usd", "thousand_usd", "million_usd", "billion_usd")

ONE_PDF_PILOT_REQUIRED_INPUT_FIELDS: tuple[str, ...] = (
    "pdf_path",
    "plan_id",
    "plan_period",
    "effective_date",
    "ingestion_date",
)
ONE_PDF_PILOT_PATH_FIELDS: tuple[str, ...] = ("pdf_path",)
ONE_PDF_PILOT_OPTIONAL_METADATA_FIELDS: tuple[str, ...] = (
    "source_url",
    "source_document_id",
    "fetched_at",
    "mime_type",
    "default_money_unit_scale",
    "source_authority_tier",
)
ONE_PDF_PILOT_OPTIONAL_RUNTIME_FIELDS: tuple[str, ...] = ("output_root", "run_id", "parser_backend")

ONE_PDF_PILOT_ENV_VAR_BY_FIELD: Mapping[str, str] = MappingProxyType(
    {
        "pdf_path": "ONE_PDF_PILOT_PDF_PATH",
        "plan_id": "ONE_PDF_PILOT_PLAN_ID",
        "plan_period": "ONE_PDF_PILOT_PLAN_PERIOD",
        "effective_date": "ONE_PDF_PILOT_EFFECTIVE_DATE",
        "ingestion_date": "ONE_PDF_PILOT_INGESTION_DATE",
        "source_url": "ONE_PDF_PILOT_SOURCE_URL",
        "source_document_id": "ONE_PDF_PILOT_SOURCE_DOCUMENT_ID",
        "fetched_at": "ONE_PDF_PILOT_FETCHED_AT",
        "mime_type": "ONE_PDF_PILOT_MIME_TYPE",
        "default_money_unit_scale": "ONE_PDF_PILOT_DEFAULT_MONEY_UNIT_SCALE",
        "source_authority_tier": "ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER",
        "output_root": "ONE_PDF_PILOT_OUTPUT_ROOT",
        "run_id": "ONE_PDF_PILOT_RUN_ID",
    }
)


def one_pdf_pilot_input_contract() -> dict[str, object]:
    """Canonical one-PDF pilot input contract (flags/env vars/metadata)."""
    return {
        "required_input_fields": ONE_PDF_PILOT_REQUIRED_INPUT_FIELDS,
        "path_fields": ONE_PDF_PILOT_PATH_FIELDS,
        "optional_metadata_fields": ONE_PDF_PILOT_OPTIONAL_METADATA_FIELDS,
        "optional_runtime_fields": ONE_PDF_PILOT_OPTIONAL_RUNTIME_FIELDS,
        "env_var_by_field": dict(ONE_PDF_PILOT_ENV_VAR_BY_FIELD),
        "defaults": {
            "mime_type": "application/pdf",
            "default_money_unit_scale": "million_usd",
            "output_root": "outputs",
            "parser_backend": "auto",
        },
    }


def _resolve_str_arg(
    *,
    field: str,
    value: str | None,
    env: Mapping[str, str],
) -> str | None:
    if value is not None and value.strip():
        return value.strip()
    env_var = ONE_PDF_PILOT_ENV_VAR_BY_FIELD[field]
    from_env = env.get(env_var)
    if from_env is None or not from_env.strip():
        return None
    return from_env.strip()


def resolve_one_pdf_pilot_runtime_options(
    *,
    output_root: str | Path | None,
    run_id: str | None,
    env: Mapping[str, str] | None = None,
) -> tuple[Path, str | None]:
    """Resolve optional runtime fields with CLI-first and env fallback precedence."""
    resolved_env = env if env is not None else os.environ
    output_root_value = (
        str(output_root).strip() if output_root is not None else None
    ) or resolved_env.get(ONE_PDF_PILOT_ENV_VAR_BY_FIELD["output_root"], "outputs").strip()
    run_id_value = _resolve_str_arg(field="run_id", value=run_id, env=resolved_env)
    return Path(output_root_value), run_id_value


def _validate_source_authority_tier(
    value: str | SourceAuthorityTier | None,
) -> SourceAuthorityTier | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("source_authority_tier must be a string or None")
    normalized = value.strip()
    if normalized not in SOURCE_AUTHORITY_TIERS:
        allowed = ", ".join(SOURCE_AUTHORITY_TIERS)
        raise ValueError(f"source_authority_tier must be one of [{allowed}], got: {value}")
    return normalized


def resolve_one_pdf_pilot_input(
    *,
    pdf_path: str | Path | None,
    plan_id: str | None,
    plan_period: str | None,
    effective_date: str | None,
    ingestion_date: str | None,
    source_url: str | None = None,
    source_document_id: str | None = None,
    fetched_at: str | None = None,
    mime_type: str | None = None,
    default_money_unit_scale: str | UnitScale | None = None,
    source_authority_tier: str | SourceAuthorityTier | None = None,
    parser_backend: Literal["auto", "doc-lineage", "legacy"] = "auto",
    env: Mapping[str, str] | None = None,
) -> OnePdfPilotInput:
    """Resolve the canonical one-PDF contract from CLI args with env var fallback."""
    resolved_env = env if env is not None else os.environ
    resolved: dict[str, str] = {}
    missing_fields: list[str] = []

    raw_pdf_path = str(pdf_path) if pdf_path is not None else None
    for field, value in (
        ("pdf_path", raw_pdf_path),
        ("plan_id", plan_id),
        ("plan_period", plan_period),
        ("effective_date", effective_date),
        ("ingestion_date", ingestion_date),
    ):
        resolved_value = _resolve_str_arg(field=field, value=value, env=resolved_env)
        if resolved_value is None:
            missing_fields.append(field)
            continue
        resolved[field] = resolved_value

    if missing_fields:
        missing_env = ", ".join(ONE_PDF_PILOT_ENV_VAR_BY_FIELD[field] for field in missing_fields)
        missing_names = ", ".join(missing_fields)
        raise ValueError(
            f"Missing required one-pdf pilot input fields: {missing_names}. "
            f"Set CLI args or env vars: {missing_env}."
        )

    resolved_source_url = _resolve_str_arg(field="source_url", value=source_url, env=resolved_env)
    resolved_source_document_id = _resolve_str_arg(
        field="source_document_id",
        value=source_document_id,
        env=resolved_env,
    )
    resolved_fetched_at = _resolve_str_arg(field="fetched_at", value=fetched_at, env=resolved_env)
    resolved_mime_type = _resolve_str_arg(field="mime_type", value=mime_type, env=resolved_env)
    if resolved_mime_type is None:
        resolved_mime_type = "application/pdf"

    unit_scale_value = _resolve_str_arg(
        field="default_money_unit_scale",
        value=str(default_money_unit_scale) if default_money_unit_scale is not None else None,
        env=resolved_env,
    )
    if unit_scale_value is None:
        unit_scale_value = "million_usd"
    if unit_scale_value not in _ALLOWED_UNIT_SCALES:
        allowed = ", ".join(_ALLOWED_UNIT_SCALES)
        raise ValueError(
            f"default_money_unit_scale must be one of [{allowed}], got: {unit_scale_value}"
        )

    if source_authority_tier is not None and (
        not isinstance(source_authority_tier, str) or not source_authority_tier.strip()
    ):
        _validate_source_authority_tier(source_authority_tier)
    authority_tier_value = _validate_source_authority_tier(
        _resolve_str_arg(
            field="source_authority_tier",
            value=str(source_authority_tier) if source_authority_tier is not None else None,
            env=resolved_env,
        )
    )

    return OnePdfPilotInput(
        pdf_path=Path(resolved["pdf_path"]),
        plan_id=resolved["plan_id"],
        plan_period=resolved["plan_period"],
        effective_date=resolved["effective_date"],
        ingestion_date=resolved["ingestion_date"],
        default_money_unit_scale=unit_scale_value,
        source_url=resolved_source_url,
        source_document_id=resolved_source_document_id,
        fetched_at=resolved_fetched_at,
        mime_type=resolved_mime_type,
        source_authority_tier=authority_tier_value,
        parser_backend=parser_backend,
    )


@dataclass(frozen=True, slots=True)
class OnePdfPilotInput:
    """Input contract for one deterministic pilot run."""

    pdf_path: Path
    plan_id: str
    plan_period: str
    effective_date: str
    ingestion_date: str
    default_money_unit_scale: UnitScale = "million_usd"
    source_url: str | None = None
    source_document_id: str | None = None
    fetched_at: str | None = None
    mime_type: str = "application/pdf"
    source_authority_tier: SourceAuthorityTier | None = None
    parser_backend: Literal["auto", "doc-lineage", "legacy"] = "auto"

    def __post_init__(self) -> None:
        if self.source_authority_tier is not None:
            object.__setattr__(
                self,
                "source_authority_tier",
                _validate_source_authority_tier(self.source_authority_tier),
            )


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _read_json_row_list(path: Path) -> list[dict[str, object]]:
    if not path.is_file():
        return []
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        return []
    return [dict(row) for row in payload if isinstance(row, dict)]


def _ledger_has_skipped_outcomes(ledger: object) -> bool:
    document_outcomes = getattr(ledger, "document_outcomes", ())
    return any(getattr(outcome, "status", None) == "skipped" for outcome in document_outcomes)


def _resolve_source_locators_for_run(
    *,
    manifest_path: Path,
    source_document_id: str,
    source_locator: str,
    skipped_outcomes: bool,
) -> dict[str, str]:
    locators: dict[str, str] = {}
    if skipped_outcomes and manifest_path.exists():
        try:
            prior_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(
                f"Failed to read prior run manifest for skipped rerun: {manifest_path}"
            ) from exc
        if not isinstance(prior_manifest, Mapping):
            raise ValueError(
                f"Prior run manifest must be a JSON object for skipped rerun: {manifest_path}"
            )
        prior_locators = prior_manifest.get("source_locators")
        if prior_locators is not None and not isinstance(prior_locators, Mapping):
            raise ValueError(
                f"Prior run manifest source_locators must be an object for skipped rerun: {manifest_path}"
            )
        if isinstance(prior_locators, Mapping):
            for doc_id, loc in prior_locators.items():
                if (
                    isinstance(doc_id, str)
                    and doc_id.strip()
                    and isinstance(loc, str)
                    and loc.strip()
                ):
                    locators[doc_id.strip()] = loc.strip()
        prior_input = prior_manifest.get("input")
        if isinstance(prior_input, Mapping):
            prior_doc_id = prior_input.get("source_document_id")
            prior_loc = prior_input.get("source_locator")
            if (
                isinstance(prior_doc_id, str)
                and prior_doc_id.strip()
                and isinstance(prior_loc, str)
                and prior_loc.strip()
            ):
                locators.setdefault(prior_doc_id.strip(), prior_loc.strip())
            elif isinstance(prior_doc_id, str) and prior_doc_id.strip():
                prior_artifacts = prior_manifest.get("artifact_files")
                raw_source_pdf = (
                    prior_artifacts.get("source_pdf")
                    if isinstance(prior_artifacts, Mapping)
                    else None
                )
                if isinstance(raw_source_pdf, str) and raw_source_pdf.strip():
                    run_root = manifest_path.parent.resolve()
                    candidate = Path(raw_source_pdf.strip())
                    resolved_pdf = (
                        candidate.resolve()
                        if candidate.is_absolute()
                        else (run_root / candidate).resolve()
                    )
                    if resolved_pdf.is_relative_to(run_root):
                        locators.setdefault(
                            prior_doc_id.strip(),
                            resolved_pdf.relative_to(run_root).as_posix(),
                        )
                locators.setdefault(prior_doc_id.strip(), source_locator)
    locators[source_document_id] = source_locator
    return locators


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _run_relative_path(path: Path, run_root: Path) -> str:
    return path.resolve().relative_to(run_root.resolve()).as_posix()


def _default_source_document_id(
    *,
    plan_id: str,
    plan_period: str,
    pdf_bytes: bytes,
) -> str:
    fingerprint = hashlib.sha256(pdf_bytes).hexdigest()[:16]
    return f"pilot:{plan_id}:{plan_period}:{fingerprint}"


def _slugify_segment(value: str) -> str:
    cleaned = "".join(ch.lower() if ch.isalnum() else "-" for ch in value.strip())
    compact = "-".join(part for part in cleaned.split("-") if part)
    return compact or "unknown"


def _default_run_id(
    *, plan_id: str, plan_period: str, effective_date: str, pdf_bytes: bytes
) -> str:
    fingerprint = hashlib.sha256(pdf_bytes).hexdigest()[:12]
    return (
        "one-pdf-"
        f"{_slugify_segment(plan_id)}-"
        f"{_slugify_segment(plan_period)}-"
        f"{_slugify_segment(effective_date)}-"
        f"{fingerprint}"
    )


def _coverage_summary(
    *,
    parser_result: Mapping[str, object],
    orchestration_artifacts: Mapping[str, object],
) -> dict[str, object]:
    published_rows = cast(list[dict[str, object]], orchestration_artifacts["published_rows"])
    review_queue_rows = cast(list[dict[str, object]], orchestration_artifacts["review_queue_rows"])
    core_rows = cast(
        list[dict[str, object]],
        orchestration_artifacts.get("staging_core_metrics_rows", published_rows),
    )
    relationship_rows = cast(
        list[dict[str, object]],
        orchestration_artifacts.get(
            "staging_manager_fund_vehicle_relationship_rows",
            orchestration_artifacts.get("manager_relationship_rows", []),
        ),
    )
    warning_rows = cast(list[dict[str, object]], orchestration_artifacts["extraction_warning_rows"])
    missing_metrics = cast(list[str], parser_result["missing_metrics"])

    return {
        "missing_required_metrics": missing_metrics,
        "has_required_funded_metrics": len(missing_metrics) == 0,
        "escalation_required": bool(parser_result["escalation_required"]),
        "published_row_count": len(published_rows),
        "review_queue_row_count": len(review_queue_rows),
        "staging_core_metric_count": len(core_rows),
        "relationship_row_count": len(relationship_rows),
        "warning_row_count": len(warning_rows),
    }


def _parsed_any_required_funded_metric(
    *,
    missing_metrics: tuple[str, ...],
    raw: RawFundedActuarialInput | None,
) -> bool:
    if raw is None:
        return False
    missing = set(missing_metrics)
    return any(metric not in missing for metric in FUNDED_ACTUARIAL_REQUIRED_METRICS)


def _extract_manager_rows_from_pdf(pdf_bytes: bytes) -> tuple[ManagerRow, ...]:
    """Discover manager-table pages dynamically and extract rows with page numbers."""
    rows: list[ManagerRow] = []
    for page_index in discover_manager_table_pages(pdf_bytes):
        rows.extend(extract_manager_rows_from_bytes(pdf_bytes, page_index))
    return tuple(rows)


_StageFacts = tuple[
    ParserStageEvidence, list[FundedActuarialStagingFact], list[ExtractionDiagnostic]
]


def _unique_refs(
    items: Iterable[FundedActuarialStagingFact | ExtractionDiagnostic],
) -> tuple[str, ...]:
    return tuple(dict.fromkeys(ref for item in items for ref in item.evidence_refs))


def _missing_metric_evidence(
    missing_metrics: Sequence[str], stages: Sequence[_StageFacts]
) -> dict[str, dict[str, object]]:
    """Say, for each metric the selected stage lacks, what any attempted stage saw of it."""
    evidence: dict[str, dict[str, object]] = {}
    for metric in missing_metrics:
        found = {
            stage.stage_name: [fact for fact in facts if fact.metric_name == metric]
            for stage, facts, _ in stages
        }
        status = "candidate_in_other_stage"
        seen: Mapping[str, Sequence[FundedActuarialStagingFact | ExtractionDiagnostic]] = found
        if not any(found.values()):
            status = "ambiguous_without_value"
            seen = {
                stage.stage_name: [
                    item
                    for item in diagnostics
                    if item.metric_name == metric and item.evidence_refs
                ]
                for stage, _, diagnostics in stages
            }
        if not any(seen.values()):
            status = "not_found_in_any_stage"
        evidence[metric] = {
            "status": status,
            "stage_names": [name for name, items in seen.items() if items],
            "evidence_refs": list(_unique_refs(item for items in seen.values() for item in items)),
        }
    return evidence


def _cross_stage_diagnostics(
    *,
    selected_stage: str | None,
    missing_metrics: Sequence[str],
    stages: Sequence[_StageFacts],
) -> list[ExtractionDiagnostic]:
    """Queue metrics that only another stage found, and metrics the stages disagree on."""
    diagnostics: list[ExtractionDiagnostic] = []
    for metric in FUNDED_ACTUARIAL_REQUIRED_METRICS:
        found = [
            (stage.stage_name, fact)
            for stage, facts, _ in stages
            for fact in facts
            if fact.metric_name == metric
        ]
        if not found:
            continue
        refs = _unique_refs(fact for _, fact in found)
        if metric in missing_metrics:
            diagnostics.append(
                ExtractionDiagnostic(
                    code="metric_missing_from_selected_stage",
                    severity="error",
                    metric_name=metric,
                    message=(
                        f"'{metric}' is missing from selected stage '{selected_stage}' but has an "
                        f"unverified candidate from: {', '.join(name for name, _ in found)}"
                    ),
                    evidence_refs=refs,
                )
            )
        values = {
            (
                None if fact.normalized_value is None else round(fact.normalized_value, 9),
                fact.normalized_unit,
            )
            for _, fact in found
        }
        if len(values) > 1:
            listed = ", ".join(
                f"{name}={fact.normalized_value} {fact.normalized_unit}" for name, fact in found
            )
            diagnostics.append(
                ExtractionDiagnostic(
                    code="stage_value_conflict",
                    severity="error",
                    metric_name=metric,
                    message=f"parser stages disagree on '{metric}': {listed}",
                    evidence_refs=refs,
                )
            )
    return diagnostics


def _write_incomplete_parse_review_record(
    *,
    pilot_input: OnePdfPilotInput,
    parser_result: PDFParserResult,
    output_root: Path,
    run_id: str,
    pdf_path: Path,
    pdf_bytes: bytes,
    source_document_id: str,
    source_url: str,
    fetched_at: str,
) -> Path | None:
    """Save what every attempted stage located, or return None if no stage located a metric."""
    stages: list[_StageFacts] = []
    for stage in parser_result.stage_evidence:
        facts, diagnostics = extract_funded_and_actuarial_metrics(
            plan_id=pilot_input.plan_id,
            plan_period=pilot_input.plan_period,
            raw=stage.raw,
        )
        # The completeness check already reports each missing metric; passing the extractor's
        # missing_metric diagnostics too would queue every missing metric twice.
        stages.append(
            (stage, facts, [item for item in diagnostics if item.code != "missing_metric"])
        )
    if not any(facts or _unique_refs(diagnostics) for _, facts, diagnostics in stages):
        return None
    # Validate one row per metric, preferring the selected stage's.
    rows_by_metric: dict[str, FundedActuarialStagingFact] = {}
    for _, facts, _ in sorted(
        stages, key=lambda item: item[0].stage_name != parser_result.stage_name
    ):
        for fact in facts:
            rows_by_metric.setdefault(fact.metric_name, fact)
    missing_evidence = _missing_metric_evidence(parser_result.missing_metrics, stages)
    validation = validate_parser_outputs(
        rows=list(rows_by_metric.values()),
        diagnostics=[
            *(item for _, _, diagnostics in stages for item in diagnostics),
            *_cross_stage_diagnostics(
                selected_stage=parser_result.stage_name,
                missing_metrics=parser_result.missing_metrics,
                stages=stages,
            ),
        ],
        plan_id=pilot_input.plan_id,
        plan_period=pilot_input.plan_period,
        missing_metric_evidence_refs={
            metric: cast(list[str], item["evidence_refs"])
            for metric, item in missing_evidence.items()
        },
    )
    pdf_sha256 = hashlib.sha256(pdf_bytes).hexdigest()
    record = {
        "record_type": "one_pdf_pilot_incomplete_parse_review",
        "publication_status": "blocked",
        "run_id": run_id,
        "source": {
            "pdf_path": str(pdf_path),
            "pdf_sha256": pdf_sha256,
            "source_document_id": source_document_id,
            "source_url": source_url,
            "fetched_at": fetched_at,
            "mime_type": pilot_input.mime_type,
            "plan_id": pilot_input.plan_id,
            "plan_period": pilot_input.plan_period,
            "effective_date": pilot_input.effective_date,
            "ingestion_date": pilot_input.ingestion_date,
            "default_money_unit_scale": pilot_input.default_money_unit_scale,
            "source_authority_tier": pilot_input.source_authority_tier,
        },
        "parser": {
            "stage_name": parser_result.stage_name,
            "stage_confidence": parser_result.stage_confidence,
            "escalation_required": parser_result.escalation_required,
        },
        "missing_metrics": list(parser_result.missing_metrics),
        "missing_metric_evidence": missing_evidence,
        "unverified_candidates": [
            {
                **asdict(fact),
                "verification_status": "unverified",
                "stage_name": stage.stage_name,
                "from_selected_stage": stage.stage_name == parser_result.stage_name,
            }
            for stage, facts, _ in stages
            for fact in facts
        ],
        "stages": [
            {
                "stage_name": stage.stage_name,
                "stage_confidence": stage.stage_confidence,
                "missing_metrics": list(stage.missing_metrics),
                "diagnostics": [asdict(item) for item in diagnostics],
                "ambiguous_rows": [
                    {
                        "label": row.get("label", ""),
                        "excerpt": row.get("match_context", ""),
                        "evidence_ref": row.get("evidence_ref", ""),
                        "warning": row[TABLE_ROW_AMBIGUITY_KEY],
                    }
                    for row in stage.raw.table_rows
                    if TABLE_ROW_AMBIGUITY_KEY in row
                ],
            }
            for stage, _, diagnostics in stages
        ],
        "warnings": {
            "actionable_flags": list(parser_result.actionable_flags),
            "validation_findings": [asdict(finding) for finding in validation.findings],
        },
        "review_queue_rows": [
            {
                "queue_id": row.queue_id,
                "plan_id": row.plan_id,
                "plan_period": row.plan_period,
                "metric_name": row.metric_name,
                "confidence": row.confidence,
                "routing_outcome": row.routing_outcome,
                "priority": row.priority,
                "state": row.state,
                "created_at": row.created_at.isoformat(),
                "evidence_refs": list(row.evidence_refs),
            }
            for row in validation.review_queue_rows
        ],
    }
    review_root = output_root / ONE_PDF_PILOT_REVIEW_DIRNAME
    # The PDF fingerprint keeps attempts on different documents under one run ID apart.
    path = review_root / run_id / f"review_record-{pdf_sha256[:12]}.json"
    # An absolute or ".." run ID could otherwise put the record inside a completed run.
    if not path.resolve().is_relative_to(review_root.resolve()):
        raise ValueError(
            "Unable to parse required funded metrics from PDF. Missing metrics: "
            f"{', '.join(parser_result.missing_metrics)}. Review record not saved: "
            f"run ID {run_id!r} resolves outside {review_root}."
        )
    _write_json(path, record)
    return path


def run_one_pdf_pilot(
    *,
    pilot_input: OnePdfPilotInput,
    output_root: Path,
    run_id: str | None = None,
    state: DocumentOrchestrationState | None = None,
    orchestration_clock: str | None = None,
) -> dict[str, str]:
    """Run parser + orchestration for one PDF and persist a deterministic artifact contract."""
    if not pilot_input.plan_id.strip():
        raise ValueError("plan_id is required")
    if not pilot_input.plan_period.strip():
        raise ValueError("plan_period is required")
    if not pilot_input.effective_date.strip():
        raise ValueError("effective_date is required")
    if not pilot_input.ingestion_date.strip():
        raise ValueError("ingestion_date is required")
    if not pilot_input.mime_type.strip():
        raise ValueError("mime_type is required")

    pdf_path = pilot_input.pdf_path.expanduser().resolve()
    if not pdf_path.exists():
        raise FileNotFoundError(f"PDF not found: {pdf_path}")
    pdf_bytes = pdf_path.read_bytes()

    source_url = pilot_input.source_url or pdf_path.as_uri()
    source_document_id = pilot_input.source_document_id or _default_source_document_id(
        plan_id=pilot_input.plan_id,
        plan_period=pilot_input.plan_period,
        pdf_bytes=pdf_bytes,
    )
    fetched_at = pilot_input.fetched_at or _utc_now_iso()
    effective_run_id = run_id or _default_run_id(
        plan_id=pilot_input.plan_id,
        plan_period=pilot_input.plan_period,
        effective_date=pilot_input.effective_date,
        pdf_bytes=pdf_bytes,
    )

    parser_result = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id=source_document_id,
            source_url=source_url,
            effective_date=pilot_input.effective_date,
            ingestion_date=pilot_input.ingestion_date,
            default_money_unit_scale=pilot_input.default_money_unit_scale,
            pdf_bytes=pdf_bytes,
            parser_backend=pilot_input.parser_backend,
            plan_period=pilot_input.plan_period,
        )
    )
    manager_rows = _extract_manager_rows_from_pdf(pdf_bytes)
    has_partial_funded = _parsed_any_required_funded_metric(
        missing_metrics=parser_result.missing_metrics,
        raw=parser_result.raw,
    )
    if not manager_rows and (parser_result.raw is None or parser_result.missing_metrics):
        missing = ", ".join(parser_result.missing_metrics) or "unknown"
        message = (
            f"Unable to parse required funded metrics from PDF. Missing metrics: {missing}. "
            "If this PDF is image-only, OCR fallback must be configured."
        )
        try:
            review_record = _write_incomplete_parse_review_record(
                pilot_input=pilot_input,
                parser_result=parser_result,
                output_root=output_root,
                run_id=effective_run_id,
                pdf_path=pdf_path,
                pdf_bytes=pdf_bytes,
                source_document_id=source_document_id,
                source_url=source_url,
                fetched_at=fetched_at,
            )
        except OSError as exc:
            raise ValueError(
                f"{message} Unable to save the incomplete parse review record: {exc}"
            ) from exc
        if review_record is not None:
            message += f" Unverified evidence saved for review: {review_record}"
        raise ValueError(message)
    if not has_partial_funded and manager_rows:
        missing_metrics = parser_result.missing_metrics or FUNDED_ACTUARIAL_REQUIRED_METRICS
        extra_flags = (
            ("missing_required_funded_metrics",)
            if "missing_required_funded_metrics" not in parser_result.actionable_flags
            else ()
        )
        parser_result = replace(
            parser_result,
            escalation_required=True,
            missing_metrics=missing_metrics,
            actionable_flags=(*parser_result.actionable_flags, *extra_flags),
        )

    if parser_result.raw is None:
        raw_for_orchestration = RawFundedActuarialInput(
            source_document_id=source_document_id,
            source_url=source_url,
            effective_date=pilot_input.effective_date,
            ingestion_date=pilot_input.ingestion_date,
            default_money_unit_scale=pilot_input.default_money_unit_scale,
            text_blocks=(),
            table_rows=(),
            manager_rows=manager_rows,
        )
    else:
        raw_for_orchestration = replace(parser_result.raw, manager_rows=manager_rows)

    parser_payload = {
        "stage_name": parser_result.stage_name,
        "stage_confidence": parser_result.stage_confidence,
        "missing_metrics": list(parser_result.missing_metrics),
        "escalation_required": parser_result.escalation_required,
        "actionable_flags": list(parser_result.actionable_flags),
        "provenance_refs": list(parser_result.provenance_refs),
        "source_evidence": {
            "text_blocks": [
                {
                    "evidence_ref": (
                        raw_for_orchestration.text_block_evidence_refs[index]
                        if index < len(raw_for_orchestration.text_block_evidence_refs)
                        else f"text:{index + 1}"
                    ),
                    "excerpt": block,
                }
                for index, block in enumerate(raw_for_orchestration.text_blocks)
            ],
            "table_rows": [dict(row) for row in raw_for_orchestration.table_rows],
        },
    }

    run_root = output_root / "one_pdf_pilot" / effective_run_id
    run_root.mkdir(parents=True, exist_ok=True)
    parser_json = run_root / "parser_result.json"
    _write_json(parser_json, parser_payload)

    def _parser(_: SourceDocumentJobItem, __: RawArtifactRecord) -> RawFundedActuarialInput:
        return raw_for_orchestration

    job = SourceDocumentJobItem(
        plan_id=pilot_input.plan_id,
        plan_period=pilot_input.plan_period,
        source_url=source_url,
        fetched_at=fetched_at,
        mime_type=pilot_input.mime_type,
        content_bytes=pdf_bytes,
        source_document_id=source_document_id,
        effective_date=pilot_input.effective_date,
        ingestion_date=pilot_input.ingestion_date,
        default_money_unit_scale=pilot_input.default_money_unit_scale,
    )
    flow_path = run_root / "document_orchestration" / effective_run_id / "financial_flow_rows.json"
    # Orchestration rewrites its outputs even when this document is already
    # processed. Capture the prior disclosure before that skipped replay.
    prior_flow_rows = _read_json_row_list(flow_path)
    ledger, next_state, orchestration_artifacts = run_document_orchestration(
        documents=[job],
        parser=_parser,
        state=state or DocumentOrchestrationState(),
        run_id=effective_run_id,
        max_retries_per_stage=1,
        output_root=run_root,
        orchestration_clock=orchestration_clock,
    )

    core_rows = cast(
        list[dict[str, object]],
        orchestration_artifacts.get(
            "staging_core_metrics_rows",
            orchestration_artifacts["published_rows"],
        ),
    )
    relationship_rows = cast(
        list[dict[str, object]],
        orchestration_artifacts.get(
            "staging_manager_fund_vehicle_relationship_rows",
            orchestration_artifacts.get("manager_relationship_rows", []),
        ),
    )
    warning_rows = cast(
        list[dict[str, object]],
        orchestration_artifacts["extraction_warning_rows"],
    )

    if _ledger_has_skipped_outcomes(ledger):
        if not orchestration_artifacts["financial_flow_rows"] and prior_flow_rows:
            orchestration_artifacts["financial_flow_rows"] = prior_flow_rows
            _write_json(flow_path, prior_flow_rows)
        persistence_dir = run_root / "extraction_persistence"
        if not core_rows:
            core_rows = _read_json_row_list(persistence_dir / "staging_core_metrics.json")
        if not relationship_rows:
            relationship_rows = _read_json_row_list(
                persistence_dir / "staging_manager_fund_vehicle_relationships.json"
            )
        if not warning_rows:
            warning_rows = _read_json_row_list(persistence_dir / "extraction_warnings.json")

    schema_component_datasets = build_schema_component_datasets(
        persisted_core_metrics=core_rows,
        relationship_rows=relationship_rows,
        warning_rows=warning_rows,
    )

    persistence_paths = write_extraction_persistence_artifacts(
        {
            "persistence_contract": orchestration_artifacts.get(
                "persistence_contract",
                extraction_persistence_contract(),
            ),
            "staging_core_metrics_rows": core_rows,
            "staging_manager_fund_vehicle_relationship_rows": relationship_rows,
            "extraction_warning_rows": warning_rows,
            "schema_component_datasets": schema_component_datasets,
        },
        output_root=run_root,
    )

    coverage_summary = _coverage_summary(
        parser_result=parser_payload,
        orchestration_artifacts=orchestration_artifacts,
    )
    coverage_json = run_root / "coverage" / "component_coverage_summary.json"
    component_coverage_report = build_component_coverage_report_from_manifest(
        component_manifest_path=Path(persistence_paths["schema_component_datasets_manifest_json"]),
        run_id=effective_run_id,
    )
    if not component_coverage_report["is_valid"]:
        raise ValueError("Schema component coverage validation failed for one-pdf run artifacts")
    component_coverage_report_json = run_root / "coverage" / "component_coverage_report.json"
    _write_json(coverage_json, coverage_summary)
    _write_json(component_coverage_report_json, component_coverage_report)

    validated_authority_tier = _validate_source_authority_tier(pilot_input.source_authority_tier)
    review_context: dict[str, object] = {
        "actionable_flags": list(parser_result.actionable_flags),
        "escalation_required": bool(parser_result.escalation_required),
        "source_authority_status": (
            "declared" if validated_authority_tier is not None else "unknown"
        ),
        "source_authority_tier": validated_authority_tier,
    }

    pdf_sha256 = hashlib.sha256(pdf_bytes).hexdigest()
    source_locator = f"sources/{pdf_sha256}.pdf"
    source_pdf_artifact = run_root / source_locator
    source_pdf_artifact.parent.mkdir(parents=True, exist_ok=True)
    if not source_pdf_artifact.is_file() or source_pdf_artifact.read_bytes() != pdf_bytes:
        source_pdf_artifact.write_bytes(pdf_bytes)

    manifest_json = run_root / "run_manifest.json"
    skipped_outcomes = _ledger_has_skipped_outcomes(ledger)
    source_locators = _resolve_source_locators_for_run(
        manifest_path=manifest_json,
        source_document_id=source_document_id,
        source_locator=source_locator,
        skipped_outcomes=skipped_outcomes,
    )
    resolved_run_root = run_root.resolve()
    persisted_doc_ids: list[str] = []
    for row in core_rows:
        row_doc_id = str(row.get("source_document_id") or "").strip()
        if not row_doc_id:
            continue
        if row_doc_id not in persisted_doc_ids:
            persisted_doc_ids.append(row_doc_id)
    if skipped_outcomes and not manifest_json.exists() and len(persisted_doc_ids) == 1:
        source_locators.setdefault(persisted_doc_ids[0], source_locator)
    for row_doc_id in persisted_doc_ids:
        locator_for_row = source_locators.get(row_doc_id)
        if not locator_for_row:
            raise ValueError(f"Missing source_locator for persisted document {row_doc_id!r}")
        resolved_locator_path = (resolved_run_root / locator_for_row).resolve()
        if (
            not resolved_locator_path.is_relative_to(resolved_run_root)
            or not resolved_locator_path.is_file()
        ):
            raise ValueError(
                f"Persisted source_locator for {row_doc_id!r} must resolve inside run root"
            )
    effective_source_document_id = (
        persisted_doc_ids[0]
        if skipped_outcomes and len(persisted_doc_ids) == 1
        else source_document_id
    )
    effective_source_locator = source_locators.get(effective_source_document_id, source_locator)
    effective_source_pdf = run_root / effective_source_locator

    workspace_bundle_json = run_root / "workspace-bundle.json"
    workspace_bundle = build_workspace_bundle(
        core_rows,
        run_id=effective_run_id,
        last_updated=pilot_input.effective_date,
        review_context=review_context,
        source_locators=source_locators,
    )
    write_workspace_bundle(workspace_bundle_json, workspace_bundle)

    manifest = {
        "run_id": effective_run_id,
        "input": {
            "pdf_path": str(pdf_path),
            "plan_id": pilot_input.plan_id,
            "plan_period": pilot_input.plan_period,
            "effective_date": pilot_input.effective_date,
            "ingestion_date": pilot_input.ingestion_date,
            "source_document_id": effective_source_document_id,
            "source_locator": effective_source_locator,
            "source_url": source_url,
            "fetched_at": fetched_at,
            "mime_type": pilot_input.mime_type,
            "default_money_unit_scale": pilot_input.default_money_unit_scale,
            "source_authority_tier": validated_authority_tier,
        },
        "review_context": review_context,
        "source_locators": source_locators,
        "ledger_status": ledger.status,
        "document_outcome_count": len(ledger.document_outcomes),
        "state": asdict(next_state),
        "artifact_files": {
            "financial_flow_rows_json": _run_relative_path(
                run_root / "document_orchestration" / effective_run_id / "financial_flow_rows.json",
                run_root,
            ),
            "parser_result_json": _run_relative_path(parser_json, run_root),
            "coverage_summary_json": _run_relative_path(coverage_json, run_root),
            "component_coverage_report_json": _run_relative_path(
                component_coverage_report_json, run_root
            ),
            "source_pdf": _run_relative_path(effective_source_pdf, run_root),
            "workspace_bundle_json": _run_relative_path(workspace_bundle_json, run_root),
            "persistence_contract_json": _run_relative_path(
                Path(persistence_paths["persistence_contract_json"]), run_root
            ),
            "staging_core_metrics_json": _run_relative_path(
                Path(persistence_paths["staging_core_metrics_json"]), run_root
            ),
            "staging_manager_fund_vehicle_relationships_json": _run_relative_path(
                Path(persistence_paths["staging_manager_fund_vehicle_relationships_json"]),
                run_root,
            ),
            "extraction_warnings_json": _run_relative_path(
                Path(persistence_paths["extraction_warnings_json"]), run_root
            ),
            "schema_component_datasets_manifest_json": _run_relative_path(
                Path(persistence_paths["schema_component_datasets_manifest_json"]),
                run_root,
            ),
            "orchestration_ledger_json": _run_relative_path(
                run_root / "document_orchestration" / effective_run_id / "ledger.json",
                run_root,
            ),
            "orchestration_published_rows_json": _run_relative_path(
                run_root / "document_orchestration" / effective_run_id / "published_rows.json",
                run_root,
            ),
            "orchestration_review_queue_rows_json": _run_relative_path(
                run_root / "document_orchestration" / effective_run_id / "review_queue_rows.json",
                run_root,
            ),
            "orchestration_state_json": _run_relative_path(
                run_root / "document_orchestration" / effective_run_id / "state.json",
                run_root,
            ),
        },
    }
    _write_json(manifest_json, manifest)

    return {
        "run_id": effective_run_id,
        "run_manifest_json": str(manifest_json),
        "parser_result_json": str(parser_json),
        "coverage_summary_json": str(coverage_json),
        "component_coverage_report_json": str(component_coverage_report_json),
        "source_pdf": str(effective_source_pdf),
        "workspace_bundle_json": str(workspace_bundle_json),
        "persistence_contract_json": persistence_paths["persistence_contract_json"],
        "staging_core_metrics_json": persistence_paths["staging_core_metrics_json"],
        "staging_manager_fund_vehicle_relationships_json": persistence_paths[
            "staging_manager_fund_vehicle_relationships_json"
        ],
        "extraction_warnings_json": persistence_paths["extraction_warnings_json"],
        "schema_component_datasets_manifest_json": persistence_paths[
            "schema_component_datasets_manifest_json"
        ],
        "orchestration_ledger_json": str(
            run_root / "document_orchestration" / effective_run_id / "ledger.json"
        ),
        "orchestration_published_rows_json": str(
            run_root / "document_orchestration" / effective_run_id / "published_rows.json"
        ),
        "orchestration_review_queue_rows_json": str(
            run_root / "document_orchestration" / effective_run_id / "review_queue_rows.json"
        ),
        "orchestration_state_json": str(
            run_root / "document_orchestration" / effective_run_id / "state.json"
        ),
    }
