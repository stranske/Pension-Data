#!/usr/bin/env python3
"""Convert a validated reviewable-findings envelope into a workspace bundle."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from workspace_contract import load_runtime_contract, validate_workspace_bundle  # noqa: E402

from pension_data.langchain.review_artifact import (  # noqa: E402
    validate_reviewable_findings_artifact,
)

FINDINGS_DATASET_KIND = "findings"


def _as_text(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _source_document_from_finding(finding: Mapping[str, Any]) -> str:
    provenance_refs = finding.get("provenance_refs")
    if isinstance(provenance_refs, list):
        for ref in provenance_refs:
            text = _as_text(ref)
            if text.startswith("doc:"):
                return text.split("#", 1)[0]
            if text and not text.endswith(".csv") and "#" not in text:
                return text
        if provenance_refs:
            first = _as_text(provenance_refs[0])
            if first:
                return first.split("#", 1)[0]
    citations = finding.get("citations")
    if isinstance(citations, list):
        for citation in citations:
            text = _as_text(citation)
            if text:
                return text
    return "reviewable-finding"


def _evidence_refs_from_finding(finding: Mapping[str, Any]) -> list[str]:
    refs: list[str] = []
    for key in ("provenance_refs", "citations"):
        values = finding.get(key)
        if not isinstance(values, list):
            continue
        for value in values:
            text = _as_text(value)
            if text and text not in refs:
                refs.append(text)
    return refs or ["n/a"]


def finding_to_workspace_row(finding: Mapping[str, Any]) -> dict[str, Any]:
    """Map one reviewable finding onto a workspace dataset row."""
    row: dict[str, Any] = {
        "finding_id": _as_text(finding.get("finding_id")),
        "entity": _as_text(finding.get("entity")),
        "plan_period": _as_text(finding.get("period")),
        "metric_family": _as_text(finding.get("metric_family")),
        "metric": _as_text(finding.get("metric")),
        "value": finding.get("value"),
        "confidence": finding.get("confidence"),
        "severity": _as_text(finding.get("severity")) or "info",
        "citations": list(finding.get("citations") or []) if isinstance(finding.get("citations"), list) else [],
        "provenance_refs": (
            list(finding.get("provenance_refs") or [])
            if isinstance(finding.get("provenance_refs"), list)
            else []
        ),
        "provenance": {
            "source_document": _source_document_from_finding(finding),
            "evidence_refs": _evidence_refs_from_finding(finding),
        },
    }
    if not row["finding_id"]:
        raise ValueError("finding is missing finding_id")
    return row


def findings_envelope_to_workspace_bundle(
    artifact: Mapping[str, Any],
    *,
    data_origin: str,
    path_label: str = "reviewable-findings",
) -> dict[str, Any]:
    """Validate a findings envelope and return a workspace bundle the renderer accepts."""
    validate_reviewable_findings_artifact(artifact)
    slice_payload = artifact.get("slice")
    if not isinstance(slice_payload, Mapping):
        raise ValueError(f"{path_label} missing slice object")
    findings = artifact.get("findings")
    if not isinstance(findings, list) or not findings:
        raise ValueError(f"{path_label} findings inventory is empty")

    contract = load_runtime_contract()
    generated_at = _as_text(artifact.get("generated_at")) or "unknown"
    slice_id = _as_text(slice_payload.get("slice_id")) or "reviewable_findings"
    bundle = {
        "contractVersion": str(contract["version"]),
        "data_origin": data_origin,
        "datasets": [
            {
                "id": slice_id,
                "name": _as_text(slice_payload.get("title")) or slice_id,
                "domain": _as_text(slice_payload.get("metric_family")) or "reviewable_findings",
                "kind": FINDINGS_DATASET_KIND,
                "freshness": "artifact",
                "lastUpdated": generated_at,
                "rows": [finding_to_workspace_row(finding) for finding in findings],
            }
        ],
        "reviewable_findings": {
            "artifact_id": _as_text(artifact.get("artifact_id")),
            "artifact_type": _as_text(artifact.get("artifact_type")),
            "schema_version": artifact.get("schema_version"),
            "slice_id": slice_id,
        },
    }
    validate_workspace_bundle(
        bundle,
        path_label=path_label,
        accepted_origins={data_origin},
        contract=contract,
    )
    return bundle


def load_findings_workspace_bundle(
    path: Path,
    *,
    data_origin: str,
) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"findings JSON must be an object: {path}")
    return findings_envelope_to_workspace_bundle(payload, data_origin=data_origin, path_label=str(path))