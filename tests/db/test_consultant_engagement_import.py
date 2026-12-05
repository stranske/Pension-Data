"""Tests for consultant engagement artifact import entry points."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from pension_data.db.consultant_engagement_import import import_consultant_engagements_cli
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


def _legacy_engagement(source_url: str) -> dict[str, object]:
    return {
        "plan_id": "CA-PERS",
        "plan_period": "FY2024",
        "consultant_name": "Mercer",
        "consultant_canonical_id": "consultant:mercer",
        "linkage_status": "resolved",
        "role_description": "Investment consultant",
        "is_disclosed": True,
        "confidence": 0.86,
        "evidence_refs": ["p.20"],
        "source_metadata": {"source_url": source_url},
    }


def _published(
    fact_id: str, source_url: str, document_id: str, effective_date: str
) -> dict[str, object]:
    return {
        "fact_id": fact_id,
        "plan_id": "CA-PERS",
        "plan_period": "FY2024",
        "source_url": source_url,
        "effective_date": effective_date,
        "ingestion_date": "2026-03-03",
        "benchmark_version": "v1",
        "source_document_id": document_id,
    }


def _write_rows(
    run_dir: Path,
    engagements: list[dict[str, object]],
    published: list[dict[str, object]],
) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "consultant_engagement_rows.json").write_text(
        json.dumps(engagements), encoding="utf-8"
    )
    (run_dir / "published_rows.json").write_text(json.dumps(published), encoding="utf-8")


def _stored_provenance(database_url: str) -> list[tuple[object, ...]]:
    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        rows: list[tuple[object, ...]] = connection.execute("""
            SELECT source_document_id, effective_date, ingestion_date, benchmark_version
            FROM staging_consultant_engagements
            ORDER BY source_document_id
            """).fetchall()
    finally:
        connection.close()
    return rows


def test_legacy_rows_resolve_provenance_by_source_url_for_shared_plan_period(
    tmp_path: Path,
) -> None:
    run_dir = tmp_path / "run-legacy"
    _write_rows(
        run_dir,
        [
            _legacy_engagement("https://example.org/a.pdf"),
            _legacy_engagement("https://example.org/b.pdf"),
        ],
        [
            _published("fact:a", "https://example.org/a.pdf", "doc:a", "2024-06-30"),
            _published("fact:b", "https://example.org/b.pdf", "doc:b", "2024-07-31"),
        ],
    )
    database_url = f"sqlite:///{tmp_path / 'legacy.sqlite'}"
    argv = [str(run_dir), "--database-url", database_url]

    assert import_consultant_engagements_cli(argv) == 0
    assert import_consultant_engagements_cli(argv) == 0
    assert _stored_provenance(database_url) == [
        ("doc:a", "2024-06-30", "2026-03-03", "v1"),
        ("doc:b", "2024-07-31", "2026-03-03", "v1"),
    ]


@pytest.mark.parametrize(
    ("engagements", "published", "message"),
    [
        (
            [_legacy_engagement("https://example.org/a.pdf")],
            [
                _published("fact:a1", "https://example.org/a.pdf", "doc:a", "2024-06-30"),
                _published("fact:a2", "https://example.org/a.pdf", "doc:a2", "2024-07-31"),
            ],
            "ambiguous published_rows provenance",
        ),
        (
            [_legacy_engagement("https://example.org/missing.pdf")],
            [_published("fact:a", "https://example.org/a.pdf", "doc:a", "2024-06-30")],
            "published_rows provenance is required",
        ),
        (
            [{**_legacy_engagement("https://example.org/a.pdf"), "source_document_id": "doc:a"}],
            [_published("fact:a", "https://example.org/a.pdf", "doc:a", "2024-06-30")],
            "partial provenance",
        ),
        (
            [
                {
                    **_legacy_engagement("https://example.org/a.pdf"),
                    "source_document_id": None,
                }
            ],
            [_published("fact:a", "https://example.org/a.pdf", "doc:a", "2024-06-30")],
            "partial provenance",
        ),
    ],
    ids=["ambiguous", "missing", "partial", "null_source_document_id"],
)
def test_unresolvable_legacy_batch_fails_before_writing(
    tmp_path: Path,
    engagements: list[dict[str, object]],
    published: list[dict[str, object]],
    message: str,
) -> None:
    run_dir = tmp_path / "run-bad"
    resolvable = {
        **_legacy_engagement("https://example.org/ok.pdf"),
        "consultant_canonical_id": "consultant:callan",
        "consultant_name": "Callan",
    }
    _write_rows(
        run_dir,
        [resolvable, *engagements],
        [_published("fact:ok", "https://example.org/ok.pdf", "doc:ok", "2024-06-30"), *published],
    )
    database_url = f"sqlite:///{tmp_path / 'bad.sqlite'}"

    with pytest.raises(ValueError, match=message):
        import_consultant_engagements_cli([str(run_dir), "--database-url", database_url])

    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        tables = connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'staging_consultant_engagements'"
        ).fetchall()
        count = (
            connection.execute("SELECT COUNT(*) FROM staging_consultant_engagements").fetchone()[0]
            if tables
            else 0
        )
    finally:
        connection.close()
    assert count == 0
