"""Tests for consultant engagement artifact import entry points."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from pension_data.db.consultant_engagement_import import (
    import_consultant_engagements_cli,
    import_consultant_engagements_from_run,
)
from pension_data.db.strategy import connect_database, resolve_database_config


def _write_run_dir(run_dir: Path) -> None:
    run_dir.mkdir(parents=True)
    engagement_rows = [
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "consultant_name": "Mercer",
            "consultant_canonical_id": "consultant:mercer",
            "linkage_status": "resolved",
            "role_description": "Investment consultant",
            "is_disclosed": True,
            "confidence": 0.86,
            "evidence_refs": ["p.20"],
            "source_metadata": {"source_url": "https://example.org/ca-2024.pdf"},
        }
    ]
    published_rows = [
        {
            "fact_id": "fact:cli:test",
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "effective_date": "2024-06-30",
            "ingestion_date": "2026-03-03",
            "benchmark_version": "v1",
            "source_document_id": "doc:ca:2024:v1",
        }
    ]
    (run_dir / "consultant_engagement_rows.json").write_text(
        json.dumps(engagement_rows),
        encoding="utf-8",
    )
    (run_dir / "published_rows.json").write_text(
        json.dumps(published_rows),
        encoding="utf-8",
    )


def test_import_consultant_engagements_cli_inserts_and_is_idempotent(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    run_dir = tmp_path / "run-cli"
    _write_run_dir(run_dir)
    database_url = f"sqlite:///{tmp_path / 'staging.sqlite'}"
    argv = [str(run_dir), "--database-url", database_url]

    assert import_consultant_engagements_cli(argv) == 0
    first_output = json.loads(capsys.readouterr().out.strip())
    assert first_output == {"inserted": 1, "run_dir": str(run_dir)}

    assert import_consultant_engagements_cli(argv) == 0
    second_output = json.loads(capsys.readouterr().out.strip())
    assert second_output == {"inserted": 0, "run_dir": str(run_dir)}

    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        count = connection.execute(
            "SELECT COUNT(*) FROM staging_consultant_engagements"
        ).fetchone()[0]
        row = connection.execute("""
            SELECT consultant_name, role_description, relationship_completeness,
                   source_document_id, benchmark_version
            FROM staging_consultant_engagements
            """).fetchone()
    finally:
        connection.close()

    assert count == 1
    assert row == (
        "Mercer",
        "Investment consultant",
        "complete",
        "doc:ca:2024:v1",
        "v1",
    )


def test_import_consultant_engagements_cli_malformed_batch_leaves_prior_rows(
    tmp_path: Path,
) -> None:
    run_dir = tmp_path / "run-rollback"
    _write_run_dir(run_dir)
    database_url = f"sqlite:///{tmp_path / 'rollback.sqlite'}"
    argv = [str(run_dir), "--database-url", database_url]
    assert import_consultant_engagements_cli(argv) == 0

    malformed = json.loads(
        (run_dir / "consultant_engagement_rows.json").read_text(encoding="utf-8")
    )
    malformed[0]["role_description"] = ""
    (run_dir / "consultant_engagement_rows.json").write_text(
        json.dumps(malformed),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="requires non-empty role_description"):
        import_consultant_engagements_cli(argv)

    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        count = connection.execute(
            "SELECT COUNT(*) FROM staging_consultant_engagements"
        ).fetchone()[0]
    finally:
        connection.close()
    assert count == 1


def test_import_with_per_row_provenance_uses_artifact_fields(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Test that per-row provenance in artifact rows is preferred over published rows."""
    run_dir = tmp_path / "run-per-row"
    run_dir.mkdir(parents=True)
    
    # Artifact rows with provenance fields
    engagement_rows = [
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "consultant_name": "Mercer",
            "consultant_canonical_id": "consultant:mercer",
            "linkage_status": "resolved",
            "role_description": "Investment consultant",
            "is_disclosed": True,
            "confidence": 0.86,
            "evidence_refs": ["p.20"],
            "source_metadata": {"source_url": "https://example.org/ca-2024.pdf"},
            # Per-row provenance - should be used
            "source_document_id": "doc:ca:2024:artifact",
            "effective_date": "2024-06-30",
            "ingestion_date": "2026-03-05",
            "benchmark_version": "v2",
        }
    ]
    
    # Published rows with different provenance
    published_rows = [
        {
            "fact_id": "fact:cli:test",
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "effective_date": "2024-06-30",
            "ingestion_date": "2026-03-03",  # Different from artifact
            "benchmark_version": "v1",  # Different from artifact
            "source_document_id": "doc:ca:2024:published",  # Different from artifact
        }
    ]
    
    (run_dir / "consultant_engagement_rows.json").write_text(
        json.dumps(engagement_rows),
        encoding="utf-8",
    )
    (run_dir / "published_rows.json").write_text(
        json.dumps(published_rows),
        encoding="utf-8",
    )
    
    database_url = f"sqlite:///{tmp_path / 'per_row.sqlite'}"
    argv = [str(run_dir), "--database-url", database_url]
    
    assert import_consultant_engagements_cli(argv) == 0
    
    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        row = connection.execute(
            """
            SELECT source_document_id, effective_date, ingestion_date, benchmark_version
            FROM staging_consultant_engagements
            """
        ).fetchone()
    finally:
        connection.close()
    
    # Should use artifact row provenance, not published row provenance
    assert row == ("doc:ca:2024:artifact", "2024-06-30", "2026-03-05", "v2")


def test_import_legacy_compatibility_uses_published_rows(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Test that legacy artifact rows without provenance use published rows."""
    run_dir = tmp_path / "run-legacy"
    run_dir.mkdir(parents=True)
    
    # Artifact rows WITHOUT provenance fields (legacy)
    engagement_rows = [
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "consultant_name": "Mercer",
            "consultant_canonical_id": "consultant:mercer",
            "linkage_status": "resolved",
            "role_description": "Investment consultant",
            "is_disclosed": True,
            "confidence": 0.86,
            "evidence_refs": ["p.20"],
            "source_metadata": {"source_url": "https://example.org/ca-2024.pdf"},
            # No provenance fields - should fall back to published rows
        }
    ]
    
    # Published rows with provenance
    published_rows = [
        {
            "fact_id": "fact:cli:test",
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "effective_date": "2024-06-30",
            "ingestion_date": "2026-03-03",
            "benchmark_version": "v1",
            "source_document_id": "doc:ca:2024:published",
        }
    ]
    
    (run_dir / "consultant_engagement_rows.json").write_text(
        json.dumps(engagement_rows),
        encoding="utf-8",
    )
    (run_dir / "published_rows.json").write_text(
        json.dumps(published_rows),
        encoding="utf-8",
    )
    
    database_url = f"sqlite:///{tmp_path / 'legacy.sqlite'}"
    argv = [str(run_dir), "--database-url", database_url]
    
    assert import_consultant_engagements_cli(argv) == 0
    
    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        row = connection.execute(
            """
            SELECT source_document_id, effective_date, ingestion_date, benchmark_version
            FROM staging_consultant_engagements
            """
        ).fetchone()
    finally:
        connection.close()
    
    # Should use published row provenance
    assert row == ("doc:ca:2024:published", "2024-06-30", "2026-03-03", "v1")


def test_import_ambiguous_published_rows_fails(
    tmp_path: Path,
) -> None:
    """Test that ambiguous published rows (multiple provenance tuples) fails before writing."""
    run_dir = tmp_path / "run-ambiguous"
    run_dir.mkdir(parents=True)
    
    # Artifact rows WITHOUT provenance fields
    engagement_rows = [
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "consultant_name": "Mercer",
            "consultant_canonical_id": "consultant:mercer",
            "linkage_status": "resolved",
            "role_description": "Investment consultant",
            "is_disclosed": True,
            "confidence": 0.86,
            "evidence_refs": ["p.20"],
            "source_metadata": {"source_url": "https://example.org/ca-2024.pdf"},
        }
    ]
    
    # Published rows with TWO different provenance tuples for same plan/period
    published_rows = [
        {
            "fact_id": "fact:cli:test:1",
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "effective_date": "2024-06-30",
            "ingestion_date": "2026-03-03",
            "benchmark_version": "v1",
            "source_document_id": "doc:ca:2024:v1",
        },
        {
            "fact_id": "fact:cli:test:2",
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "effective_date": "2024-06-30",
            "ingestion_date": "2026-03-04",  # Different ingestion date
            "benchmark_version": "v2",  # Different benchmark version
            "source_document_id": "doc:ca:2024:v2",  # Different source document
        }
    ]
    
    (run_dir / "consultant_engagement_rows.json").write_text(
        json.dumps(engagement_rows),
        encoding="utf-8",
    )
    (run_dir / "published_rows.json").write_text(
        json.dumps(published_rows),
        encoding="utf-8",
    )
    
    database_url = f"sqlite:///{tmp_path / 'ambiguous.sqlite'}"
    
    # Should fail with ValueError about ambiguous provenance before any rows are written
    with pytest.raises(ValueError, match="ambiguous legacy provenance"):
        import_consultant_engagements_from_run(
            run_dir,
            database_url=database_url,
            apply_migrations_on_boot=True,
        )
