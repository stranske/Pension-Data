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


def _non_empty_text(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _artifact_row_provenance(
    artifact_row: Mapping[str, object],
    *,
    index: int,
) -> dict[str, str] | None:
    """Return per-row provenance, ``None`` for legacy rows, or raise on partial provenance."""
    if not any(field in artifact_row for field in _PROVENANCE_FIELDS):
        return None
    provenance: dict[str, str] = {}
    missing: list[str] = []
    for field in _PROVENANCE_FIELDS:
        value = _non_empty_text(artifact_row.get(field))
        if value is None:
            missing.append(field)
        else:
            provenance[field] = value
    if missing:
        raise ValueError(
            f"consultant engagement artifact at index {index} has partial provenance; "
            f"missing {', '.join(missing)}"
        )
    return provenance


def _artifact_source_url(artifact_row: Mapping[str, object]) -> str | None:
    source_metadata = artifact_row.get("source_metadata")
    if not isinstance(source_metadata, Mapping):
        return None
    source_url = _non_empty_text(source_metadata.get("source_url"))
    if source_url == "not_disclosed":
        return None
    return source_url


def resolve_legacy_provenance(
    artifact_row: Mapping[str, object],
    *,
    plan_id: str,
    plan_period: str,
    published_rows: Sequence[Mapping[str, object]],
) -> dict[str, str]:
    """Resolve provenance for a legacy artifact row from published rows.

    Published rows are matched on ``(plan_id, plan_period)`` and, when both the artifact
    and the published rows carry a source URL, on ``source_url``. The match must yield
    exactly one distinct provenance tuple; missing or ambiguous matches raise.
    """
    candidates = [
        row
        for row in published_rows
        if _non_empty_text(row.get("plan_id")) == plan_id
        and _non_empty_text(row.get("plan_period")) == plan_period
    ]
    source_url = _artifact_source_url(artifact_row)
    if source_url is not None and any(_non_empty_text(row.get("source_url")) for row in candidates):
        candidates = [
            row for row in candidates if _non_empty_text(row.get("source_url")) == source_url
        ]
    key = (plan_id, plan_period, source_url)
    tuples: set[tuple[str, ...]] = set()
    for row in candidates:
        values: list[str] = []
        for field in _PROVENANCE_FIELDS:
            value = _non_empty_text(row.get(field))
            if value is None:
                raise ValueError(f"published row for {key!r} is missing non-empty {field}")
            values.append(value)
        tuples.add(tuple(values))
    if not tuples:
        raise ValueError(f"published_rows provenance is required for {key!r}")
    if len(tuples) > 1:
        raise ValueError(
            f"ambiguous published_rows provenance for {key!r}: "
            f"{len(tuples)} distinct provenance tuples"
        )
    return dict(zip(_PROVENANCE_FIELDS, next(iter(tuples)), strict=True))


def map_consultant_engagement_artifact_rows(
    artifact_rows: Sequence[Mapping[str, object]],
    *,
    published_rows: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    """Map orchestration artifact rows into persistence-ready staging rows.

    Per-row provenance written by document orchestration is preferred; legacy rows
    without it fall back to :func:`resolve_legacy_provenance`.
    """
    staging_rows: list[dict[str, object]] = []
    for index, artifact_row in enumerate(artifact_rows):
        plan_id = _non_empty_text(artifact_row.get("plan_id"))
        plan_period = _non_empty_text(artifact_row.get("plan_period"))
        if plan_id is None:
            raise ValueError(f"consultant engagement artifact at index {index} requires plan_id")
        if plan_period is None:
            raise ValueError(
                f"consultant engagement artifact at index {index} requires plan_period"
            )
        provenance = _artifact_row_provenance(artifact_row, index=index)
        if provenance is None:
            provenance = resolve_legacy_provenance(
                artifact_row,
                plan_id=plan_id,
                plan_period=plan_period,
                published_rows=published_rows,
            )
        staging_rows.append(
            map_consultant_engagement_artifact_to_staging_row(
                artifact_row,
                effective_date=provenance["effective_date"],
                ingestion_date=provenance["ingestion_date"],
                benchmark_version=provenance["benchmark_version"],
                source_document_id=provenance["source_document_id"],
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
    return map_consultant_engagement_artifact_rows(
        artifact_rows,
        published_rows=published_rows,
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
