"""Tests for immutable raw artifact ingestion and supersession lineage."""

from __future__ import annotations

import hashlib

import pytest

from pension_data.db.models.artifacts import RawArtifactRecord
from pension_data.ingest.artifacts import (
    RawArtifactIngestionInput,
    ingest_raw_artifacts,
    ingest_raw_artifacts_with_ids,
    lineage_for_artifact,
)


def _input(
    *, fetched_at: str, content: bytes, source_url: str = "https://example.org/ca-2024.pdf"
) -> RawArtifactIngestionInput:
    return RawArtifactIngestionInput(
        plan_id="CA-PERS",
        plan_period="FY2024",
        source_url=source_url,
        fetched_at=fetched_at,
        mime_type="application/pdf",
        content_bytes=content,
    )


def test_reingesting_same_content_does_not_create_duplicate_active_artifacts() -> None:
    first_records, first_metrics = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-02T00:00:00Z", content=b"same-bytes")],
    )
    assert first_metrics.new_count == 1
    assert len(first_records) == 1
    assert first_records[0].is_active

    second_records, second_metrics = ingest_raw_artifacts(
        existing_records=first_records,
        inputs=[_input(fetched_at="2026-03-03T00:00:00Z", content=b"same-bytes")],
    )
    assert second_metrics.new_count == 0
    assert second_metrics.unchanged_count == 1
    assert len(second_records) == 1
    assert second_records[0].is_active
    assert second_records[0].last_seen_at == "2026-03-03T00:00:00Z"


def test_split_run_late_fetch_does_not_supersede_newer_active_revision() -> None:
    """March 5 first, then unseen March 2 (offset TZ), then March 5 replay."""
    march5_v2 = _input(fetched_at="2026-03-05T00:00:00Z", content=b"v2")
    march2_v1 = _input(fetched_at="2026-03-02T08:00:00-08:00", content=b"v1")
    chronological_inputs = [
        _input(fetched_at="2026-03-02T00:00:00Z", content=b"v1"),
        _input(fetched_at="2026-03-05T00:00:00Z", content=b"v2"),
    ]

    chrono_records, _ = ingest_raw_artifacts(existing_records=[], inputs=chronological_inputs)
    chrono_active = [row for row in chrono_records if row.is_active][0]

    split_records, _ = ingest_raw_artifacts(existing_records=[], inputs=[march5_v2])
    split_records, split_metrics, split_ids = ingest_raw_artifacts_with_ids(
        existing_records=split_records,
        inputs=[march2_v1],
    )
    assert split_metrics.new_count == 1
    assert split_ids == [None]
    split_records, replay_metrics, replay_ids = ingest_raw_artifacts_with_ids(
        existing_records=split_records,
        inputs=[march5_v2],
    )
    assert replay_metrics.unchanged_count == 1
    assert replay_ids[0] is not None

    split_active = [row for row in split_records if row.is_active][0]
    assert split_active.checksum_sha256 == chrono_active.checksum_sha256
    assert len([row for row in split_records if row.is_active]) == 1
    for row in split_records:
        assert _record_interval_ok(row)

    revert, revert_metrics = ingest_raw_artifacts(
        existing_records=split_records,
        inputs=[_input(fetched_at="2026-03-07T00:00:00Z", content=b"v1")],
    )
    assert revert_metrics.superseded_count == 1
    assert [row for row in revert if row.is_active][0].checksum_sha256 == hashlib.sha256(
        b"v1"
    ).hexdigest()


def _record_interval_ok(row: RawArtifactRecord) -> bool:
    first = row.first_seen_at
    last = row.last_seen_at
    return first <= last


def test_revised_content_creates_supersession_linked_artifact() -> None:
    baseline, _metrics = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-02T00:00:00Z", content=b"v1")],
    )
    revised_records, revised_metrics = ingest_raw_artifacts(
        existing_records=baseline,
        inputs=[_input(fetched_at="2026-03-05T00:00:00Z", content=b"v2")],
    )
    assert revised_metrics.superseded_count == 1
    assert len(revised_records) == 2

    inactive = [row for row in revised_records if not row.is_active][0]
    active = [row for row in revised_records if row.is_active][0]
    assert active.supersedes_artifact_id == inactive.artifact_id
    assert inactive.superseded_by_artifact_id == active.artifact_id
    assert inactive.byte_size == 2
    assert active.byte_size == 2


def test_ingestion_records_keep_required_provenance_metadata() -> None:
    records, _metrics = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-02T00:00:00Z", content=b"payload")],
    )
    row = records[0]
    assert row.source_url == "https://example.org/ca-2024.pdf"
    assert row.fetched_at == "2026-03-02T00:00:00Z"
    assert row.mime_type == "application/pdf"
    assert row.byte_size == len(b"payload")
    assert len(row.checksum_sha256) == 64


def test_failed_inputs_are_counted_and_skipped() -> None:
    records, metrics = ingest_raw_artifacts(
        existing_records=[],
        inputs=[
            _input(fetched_at="2026-03-02T00:00:00Z", content=b"ok"),
            RawArtifactIngestionInput(
                plan_id="CA-PERS",
                plan_period="FY2024",
                source_url="",
                fetched_at="2026-03-02T00:00:01Z",
                mime_type="application/pdf",
                content_bytes=b"bad",
            ),
            RawArtifactIngestionInput(
                plan_id="CA-PERS",
                plan_period="FY2024",
                source_url="https://example.org/ca-2024.pdf",
                fetched_at="   ",
                mime_type="application/pdf",
                content_bytes=b"bad",
            ),
        ],
    )
    assert metrics.new_count == 1
    assert metrics.failed_count == 2
    assert len(records) == 1


def test_invalid_iso8601_timestamp_inputs_are_counted_and_skipped() -> None:
    records, metrics = ingest_raw_artifacts(
        existing_records=[],
        inputs=[
            _input(fetched_at="2026-03-02T00:00:00Z", content=b"ok"),
            _input(fetched_at="2026-03-02T00:00:00", content=b"naive"),
            _input(fetched_at="not-a-timestamp", content=b"invalid"),
        ],
    )
    assert metrics.new_count == 1
    assert metrics.failed_count == 2
    assert len(records) == 1


def test_existing_records_with_multiple_active_rows_for_same_key_raise() -> None:
    first_records, _ = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-02T00:00:00Z", content=b"v1")],
    )
    duplicate_active = RawArtifactRecord(
        artifact_id="artifact:duplicate",
        plan_id="CA-PERS",
        plan_period="FY2024",
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        mime_type="application/pdf",
        byte_size=2,
        checksum_sha256="f" * 64,
        is_active=True,
        supersedes_artifact_id=None,
        superseded_by_artifact_id=None,
        first_seen_at="2026-03-03T00:00:00Z",
        last_seen_at="2026-03-03T00:00:00Z",
    )
    with pytest.raises(
        ValueError,
        match="multiple active artifacts for key CA-PERS\\|FY2024\\|https://example.org/ca-2024.pdf",
    ):
        ingest_raw_artifacts(
            existing_records=[first_records[0], duplicate_active],
            inputs=[_input(fetched_at="2026-03-04T00:00:00Z", content=b"v2")],
        )


def test_same_instant_superseded_revision_retry_returns_id_late_retry_returns_none() -> None:
    """Equal-instant revisions plus a later active row; retries differ by lineage role."""
    instant = "2026-03-02T00:00:00Z"
    v1 = _input(fetched_at=instant, content=b"v1")
    v2 = _input(fetched_at=instant, content=b"v2")
    records, _ = ingest_raw_artifacts(existing_records=[], inputs=[v1])
    records, _ = ingest_raw_artifacts(existing_records=records, inputs=[v2])
    records, _ = ingest_raw_artifacts(
        existing_records=records,
        inputs=[_input(fetched_at="2026-03-10T00:00:00Z", content=b"v3")],
    )
    inactive_v1 = [
        row
        for row in records
        if not row.is_active and row.checksum_sha256 == hashlib.sha256(b"v1").hexdigest()
    ][0]
    v1_retry_id = inactive_v1.artifact_id

    _, _, retry_ids = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[v1])
    assert retry_ids == [v1_retry_id]

    march5_v2 = _input(fetched_at="2026-03-05T00:00:00Z", content=b"v2-late-bytes")
    late_march2 = _input(fetched_at="2026-03-02T08:00:00-08:00", content=b"late-only")
    split_records, _, _ = ingest_raw_artifacts_with_ids(existing_records=[], inputs=[march5_v2])
    split_records, _, late_ids = ingest_raw_artifacts_with_ids(
        existing_records=split_records, inputs=[late_march2]
    )
    assert late_ids == [None]
    _, _, late_retry_ids = ingest_raw_artifacts_with_ids(
        existing_records=split_records, inputs=[late_march2]
    )
    assert late_retry_ids == [None]


def test_two_late_revisions_same_instant_retry_returns_none() -> None:
    """March-5 active, then two distinct late payloads at the same instant stay rejected on retry."""
    instant = "2026-03-02T00:00:00Z"
    march5_active = _input(fetched_at="2026-03-05T00:00:00Z", content=b"active-v2")
    late_a = _input(fetched_at=instant, content=b"late-a")
    late_b = _input(fetched_at=instant, content=b"late-b")

    records, _, _ = ingest_raw_artifacts_with_ids(existing_records=[], inputs=[march5_active])
    records, _, late_a_ids = ingest_raw_artifacts_with_ids(
        existing_records=records, inputs=[late_a]
    )
    assert late_a_ids == [None]
    records, _, late_b_ids = ingest_raw_artifacts_with_ids(
        existing_records=records, inputs=[late_b]
    )
    assert late_b_ids == [None]

    _, _, late_a_retry = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[late_a])
    assert late_a_retry == [None]
    _, _, late_b_retry = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[late_b])
    assert late_b_retry == [None]


def test_three_same_instant_revisions_retry_keep_ids_and_late_sibling_stays_rejected() -> None:
    instant = "2026-03-02T00:00:00Z"
    accepted = [_input(fetched_at=instant, content=content) for content in (b"v1", b"v2", b"v3")]
    late = _input(fetched_at=instant, content=b"late")
    records: list[RawArtifactRecord] = []
    accepted_ids: list[str | None] = []
    for item in accepted:
        records, _, ids = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[item])
        accepted_ids.extend(ids)
    assert None not in accepted_ids
    records, _ = ingest_raw_artifacts(
        existing_records=records,
        inputs=[_input(fetched_at="2026-03-05T00:00:00Z", content=b"v4")],
    )

    for item, accepted_id in zip(accepted, accepted_ids, strict=True):
        _, _, ids = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[item])
        assert ids == [accepted_id]

    records, _, late_ids = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[late])
    assert late_ids == [None]
    for item, expected_id in zip([*accepted, late], [*accepted_ids, None], strict=True):
        replayed, _, ids = ingest_raw_artifacts_with_ids(existing_records=records, inputs=[item])
        assert ids == [expected_id]
        assert replayed == records


def test_late_revision_spliced_into_lineage_when_active_has_predecessor() -> None:
    records, _ = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-01T00:00:00Z", content=b"a")],
    )
    records, _ = ingest_raw_artifacts(
        existing_records=records,
        inputs=[_input(fetched_at="2026-03-05T00:00:00Z", content=b"b")],
    )
    active_b = [row for row in records if row.is_active][0]
    records, _, late_ids = ingest_raw_artifacts_with_ids(
        existing_records=records,
        inputs=[_input(fetched_at="2026-03-03T00:00:00Z", content=b"c")],
    )
    assert late_ids == [None]
    late_c = [
        row
        for row in records
        if not row.is_active and row.checksum_sha256 == hashlib.sha256(b"c").hexdigest()
    ][0]
    lineage_b = lineage_for_artifact(records=records, artifact_id=active_b.artifact_id)
    lineage_c = lineage_for_artifact(records=records, artifact_id=late_c.artifact_id)
    assert [row.checksum_sha256 for row in lineage_b] == [
        hashlib.sha256(label).hexdigest() for label in (b"a", b"c", b"b")
    ]
    assert [row.artifact_id for row in lineage_c] == [row.artifact_id for row in lineage_b]


def test_late_revision_before_root_predecessor_stays_chronological() -> None:
    records, _ = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-01T00:00:00Z", content=b"a")],
    )
    records, _ = ingest_raw_artifacts(
        existing_records=records,
        inputs=[_input(fetched_at="2026-03-05T00:00:00Z", content=b"b")],
    )
    active_b = [row for row in records if row.is_active][0]
    records, _, late_ids = ingest_raw_artifacts_with_ids(
        existing_records=records,
        inputs=[_input(fetched_at="2026-02-20T00:00:00Z", content=b"c")],
    )
    assert late_ids == [None]
    lineage_b = lineage_for_artifact(records=records, artifact_id=active_b.artifact_id)
    assert [row.checksum_sha256 for row in lineage_b] == [
        hashlib.sha256(label).hexdigest() for label in (b"c", b"a", b"b")
    ]


def test_lineage_query_returns_supersession_chain_for_audit() -> None:
    first_records, _ = ingest_raw_artifacts(
        existing_records=[],
        inputs=[_input(fetched_at="2026-03-02T00:00:00Z", content=b"v1")],
    )
    second_records, _ = ingest_raw_artifacts(
        existing_records=first_records,
        inputs=[_input(fetched_at="2026-03-03T00:00:00Z", content=b"v2")],
    )
    active_artifact_id = [row.artifact_id for row in second_records if row.is_active][0]
    lineage = lineage_for_artifact(records=second_records, artifact_id=active_artifact_id)

    assert len(lineage) == 2
    assert lineage[0].is_active is False
    assert lineage[1].is_active is True
    assert lineage[0].superseded_by_artifact_id == lineage[1].artifact_id


def test_lineage_query_stops_when_supersession_cycle_is_present() -> None:
    first = RawArtifactRecord(
        artifact_id="artifact:a",
        plan_id="CA-PERS",
        plan_period="FY2024",
        source_url="https://example.org/ca.pdf",
        fetched_at="2026-03-01T00:00:00Z",
        mime_type="application/pdf",
        byte_size=1,
        checksum_sha256="a" * 64,
        is_active=False,
        supersedes_artifact_id="artifact:b",
        superseded_by_artifact_id="artifact:b",
        first_seen_at="2026-03-01T00:00:00Z",
        last_seen_at="2026-03-01T00:00:00Z",
    )
    second = RawArtifactRecord(
        artifact_id="artifact:b",
        plan_id="CA-PERS",
        plan_period="FY2024",
        source_url="https://example.org/ca.pdf",
        fetched_at="2026-03-02T00:00:00Z",
        mime_type="application/pdf",
        byte_size=1,
        checksum_sha256="b" * 64,
        is_active=True,
        supersedes_artifact_id="artifact:a",
        superseded_by_artifact_id="artifact:a",
        first_seen_at="2026-03-02T00:00:00Z",
        last_seen_at="2026-03-02T00:00:00Z",
    )

    lineage = lineage_for_artifact(records=[first, second], artifact_id="artifact:a")
    assert [row.artifact_id for row in lineage] == ["artifact:b", "artifact:a"]
