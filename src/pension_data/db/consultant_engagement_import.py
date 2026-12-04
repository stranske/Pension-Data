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
) -> dict[tuple[str, str], dict[str, str]]:
    """Index published-row provenance fields by ``(plan_id, plan_period)``."""
    indexed: dict[tuple[str, str], dict[str, str]] = {}
    for row in published_rows:
        plan_id = row.get("plan_id")
        plan_period = row.get("plan_period")
        if not isinstance(plan_id, str) or not plan_id.strip():
            continue
        if not isinstance(plan_period, str) or not plan_period.strip():
            continue
        key = (plan_id.strip(), plan_period.strip())
        if key in indexed:
            continue
        provenance: dict[str, str] = {}
        for field in _PROVENANCE_FIELDS:
            value = row.get(field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"published row for {key!r} is missing non-empty {field}")
            provenance[field] = value.strip()
        indexed[key] = provenance
    return indexed


def map_consultant_engagement_artifact_rows(
    artifact_rows: Sequence[Mapping[str, object]],
    *,
    provenance_by_plan: Mapping[tuple[str, str], Mapping[str, str]],
) -> list[dict[str, object]]:
    """Map orchestration artifact rows into persistence-ready staging rows."""
    staging_rows: list[dict[str, object]] = []
    for index, artifact_row in enumerate(artifact_rows):
        plan_id = artifact_row.get("plan_id")
        plan_period = artifact_row.get("plan_period")
        if not isinstance(plan_id, str) or not plan_id.strip():
            raise ValueError(f"consultant engagement artifact at index {index} requires plan_id")
        if not isinstance(plan_period, str) or not plan_period.strip():
            raise ValueError(
                f"consultant engagement artifact at index {index} requires plan_period"
            )
        provenance = provenance_by_plan.get((plan_id.strip(), plan_period.strip()))
        if provenance is None:
            raise ValueError(
                "published_rows provenance is required for "
                f"{plan_id.strip()!r}/{plan_period.strip()!r}"
            )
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
    provenance = provenance_by_plan_period(published_rows)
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
