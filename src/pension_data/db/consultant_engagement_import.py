"""Load document-orchestration consultant engagement artifacts into staging tables."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path

from pension_data.db.staging_persistence import (
    map_consultant_engagement_artifact_to_staging_row,
    persist_staging_consultant_engagements,
)
from pension_data.db.strategy import DatabaseEnvironment, bootstrap_database_connection

_PROVENANCE_FIELDS: tuple[str, ...] = (
    "effective_date",
    "ingestion_date",
    "benchmark_version",
    "source_document_id",
)


def _load_json_list(path: Path, *, label: str) -> list[Mapping[str, object]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"unable to load {label} from {path}: {exc}") from exc
    if not isinstance(payload, list):
        raise ValueError(f"{label} at {path} must be a JSON array")
    rows: list[Mapping[str, object]] = []
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            raise ValueError(f"{label} entry at index {index} must be a JSON object")
        rows.append(item)
    return rows


def provenance_by_plan_period(
    published_rows: Sequence[Mapping[str, object]],
    *,
    require_unambiguous: bool = False,
) -> dict[tuple[str, str], dict[str, str]]:
    """Index published-row provenance fields by ``(plan_id, plan_period)``.
    
    Args:
        published_rows: Sequence of published row dicts.
        require_unambiguous: If True, validates that all published rows for a plan/period
            yield exactly one distinct provenance tuple. Rejects ambiguous or missing matches.
    """
    # First, collect all provenance tuples for each plan/period
    provenance_tuples: dict[tuple[str, str], set[tuple[str, str, str, str]]] = {}
    for row in published_rows:
        plan_id = row.get("plan_id")
        plan_period = row.get("plan_period")
        if not isinstance(plan_id, str) or not plan_id.strip():
            continue
        if not isinstance(plan_period, str) or not plan_period.strip():
            continue
        key = (plan_id.strip(), plan_period.strip())
        
        # Extract provenance tuple
        provenance_values: list[str] = []
        for field in _PROVENANCE_FIELDS:
            value = row.get(field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"published row for {key!r} is missing non-empty {field}")
            provenance_values.append(value.strip())
        provenance_tuple = tuple(provenance_values)
        
        if key not in provenance_tuples:
            provenance_tuples[key] = set()
        provenance_tuples[key].add(provenance_tuple)
    
    # Now validate that each plan/period has exactly one provenance tuple (if required)
    indexed: dict[tuple[str, str], dict[str, str]] = {}
    for key, tuples_set in provenance_tuples.items():
        if require_unambiguous and len(tuples_set) != 1:
            raise ValueError(
                f"ambiguous legacy provenance for {key!r}: multiple distinct provenance tuples found"
            )
        # If we have multiple tuples and don't require unambiguous, use the first one
        # (this case shouldn't happen with per-row provenance, but we handle it gracefully)
        provenance_tuple = next(iter(tuples_set))
        provenance = dict(zip(_PROVENANCE_FIELDS, provenance_tuple))
        indexed[key] = provenance
    
    return indexed


def _get_provenance_from_row(
    artifact_row: Mapping[str, object],
) -> dict[str, str] | None:
    """Extract provenance from artifact row if all fields are present and non-empty."""
    provenance: dict[str, str] = {}
    for field in _PROVENANCE_FIELDS:
        value = artifact_row.get(field)
        if not isinstance(value, str) or not value.strip():
            return None
        provenance[field] = value.strip()
    return provenance


def _has_any_artifact_row_without_provenance(
    artifact_rows: Sequence[Mapping[str, object]],
) -> bool:
    """Check if any artifact row is missing provenance fields."""
    for row in artifact_rows:
        if _get_provenance_from_row(row) is None:
            return True
    return False


def _resolve_provenance(
    artifact_row: Mapping[str, object],
    index: int,
    provenance_by_plan: Mapping[tuple[str, str], Mapping[str, str]],
) -> dict[str, str]:
    """Resolve provenance for a single artifact row.
    
    Prefers per-row provenance when available. Otherwise uses published-row provenance.
    """
    plan_id = artifact_row.get("plan_id")
    plan_period = artifact_row.get("plan_period")
    if not isinstance(plan_id, str) or not plan_id.strip():
        raise ValueError(f"consultant engagement artifact at index {index} requires plan_id")
    if not isinstance(plan_period, str) or not plan_period.strip():
        raise ValueError(
            f"consultant engagement artifact at index {index} requires plan_period"
        )
    
    # Try to get provenance from the artifact row itself
    row_provenance = _get_provenance_from_row(artifact_row)
    if row_provenance is not None:
        return row_provenance
    
    # Fall back to published-row provenance
    provenance = provenance_by_plan.get((plan_id.strip(), plan_period.strip()))
    if provenance is None:
        raise ValueError(
            "published_rows provenance is required for "
            f"{plan_id.strip()!r}/{plan_period.strip()!r}"
        )
    return provenance


def map_consultant_engagement_artifact_rows(
    artifact_rows: Sequence[Mapping[str, object]],
    *,
    provenance_by_plan: Mapping[tuple[str, str], Mapping[str, str]],
) -> list[dict[str, object]]:
    """Map orchestration artifact rows into persistence-ready staging rows."""
    staging_rows: list[dict[str, object]] = []
    for index, artifact_row in enumerate(artifact_rows):
        provenance = _resolve_provenance(artifact_row, index, provenance_by_plan)
        staging_rows.append(
            map_consultant_engagement_artifact_to_staging_row(
                artifact_row,
                effective_date=str(provenance["effective_date"]),
                ingestion_date=str(provenance["ingestion_date"]),
                benchmark_version=str(provenance["benchmark_version"]),
                source_document_id=str(provenance["source_document_id"]),
            )
        )
    return staging_rows


def load_consultant_engagement_staging_rows(run_dir: Path) -> list[dict[str, object]]:
    """Load ``consultant_engagement_rows.json`` from a document-orchestration run directory."""
    run_path = Path(run_dir)
    artifact_path = run_path / "consultant_engagement_rows.json"
    published_path = run_path / "published_rows.json"
    artifact_rows = _load_json_list(artifact_path, label="consultant engagement rows")
    published_rows = _load_json_list(published_path, label="published rows")
    
    # Only require unambiguous provenance when we have legacy artifact rows
    # (rows without provenance fields that need to fall back to published_rows)
    require_unambiguous = _has_any_artifact_row_without_provenance(artifact_rows)
    
    provenance = provenance_by_plan_period(published_rows, require_unambiguous=require_unambiguous)
    return map_consultant_engagement_artifact_rows(
        artifact_rows,
        provenance_by_plan=provenance,
    )


def import_consultant_engagements_from_run(
    run_dir: Path,
    *,
    environment: DatabaseEnvironment = "local",
    database_url: str | None = None,
    apply_migrations_on_boot: bool = True,
) -> int:
    """Bootstrap the configured database and import consultant engagements from a run."""
    rows = load_consultant_engagement_staging_rows(run_dir)
    config, connection = bootstrap_database_connection(
        environment=environment,
        database_url=database_url,
        apply_migrations_on_boot=apply_migrations_on_boot,
    )
    try:
        return persist_staging_consultant_engagements(
            connection,
            dialect=config.dialect,
            rows=rows,
        )
    finally:
        connection.close()


def import_consultant_engagements_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for importing consultant engagement artifacts into staging."""
    import argparse

    parser = argparse.ArgumentParser(
        description=(
            "Import consultant_engagement_rows.json from a document-orchestration run "
            "directory into staging_consultant_engagements."
        ),
    )
    parser.add_argument(
        "run_dir",
        type=Path,
        help="Path to a document_orchestration/<run_id> output directory.",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Database URL (sqlite:/// or postgresql://). Defaults to local SQLite.",
    )
    parser.add_argument(
        "--environment",
        choices=("local", "production"),
        default="local",
        help="Database environment for strategy resolution.",
    )
    parser.add_argument(
        "--skip-migrations",
        action="store_true",
        help="Do not apply migrations on connect.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    inserted = import_consultant_engagements_from_run(
        args.run_dir,
        environment=args.environment,
        database_url=args.database_url,
        apply_migrations_on_boot=not args.skip_migrations,
    )
    print(json.dumps({"inserted": inserted, "run_dir": str(args.run_dir)}, sort_keys=True))
    return 0
