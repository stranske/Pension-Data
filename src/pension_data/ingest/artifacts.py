"""Raw-file ingestion with checksum dedupe and supersession lineage."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from pension_data.db.models.artifacts import IngestionRunMetrics, RawArtifactRecord


@dataclass(frozen=True, slots=True)
class RawArtifactIngestionInput:
    """Raw file payload and provenance metadata for one ingestion candidate."""

    plan_id: str
    plan_period: str
    source_url: str
    fetched_at: str
    mime_type: str
    content_bytes: bytes


def _artifact_key(*, plan_id: str, plan_period: str, source_url: str) -> tuple[str, str, str]:
    return (plan_id.strip(), plan_period.strip(), source_url.strip())


def _checksum_sha256(content_bytes: bytes) -> str:
    return hashlib.sha256(content_bytes).hexdigest()


def _artifact_id(*, artifact_key: tuple[str, str, str], checksum: str, fetched_at: str) -> str:
    key_payload = "|".join((*artifact_key, checksum, fetched_at))
    digest = hashlib.sha256(key_payload.encode("utf-8")).hexdigest()[:24]
    return f"artifact:{digest}"


def _parse_utc_timestamp(value: str) -> datetime | None:
    stripped = value.strip()
    try:
        parsed = datetime.fromisoformat(stripped)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def ingest_raw_artifacts(
    *,
    existing_records: list[RawArtifactRecord],
    inputs: list[RawArtifactIngestionInput],
) -> tuple[list[RawArtifactRecord], IngestionRunMetrics]:
    """Ingest raw artifacts with deterministic dedupe and supersession behavior."""
    records, metrics, _ = ingest_raw_artifacts_with_ids(
        existing_records=existing_records, inputs=inputs
    )
    return records, metrics


def _record_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def _was_accepted_before_same_instant_supersession(
    records_by_id: dict[str, RawArtifactRecord], record: RawArtifactRecord
) -> bool:
    """Tell an accepted zero-width row from a late one spliced in at the same instant.

    Late rows are spliced after accepted rows sharing their instant, so only an accepted
    row has a same-instant successor whose observation window advanced.
    """
    visited = {record.artifact_id}
    successor_id = record.superseded_by_artifact_id
    while successor_id is not None and successor_id not in visited:
        visited.add(successor_id)
        successor = records_by_id.get(successor_id)
        if successor is None or successor.first_seen_at != record.first_seen_at:
            return False
        if _record_timestamp(successor.last_seen_at) > _record_timestamp(successor.first_seen_at):
            return True
        successor_id = successor.superseded_by_artifact_id
    return False


def ingest_raw_artifacts_with_ids(
    *,
    existing_records: list[RawArtifactRecord],
    inputs: list[RawArtifactIngestionInput],
) -> tuple[list[RawArtifactRecord], IngestionRunMetrics, list[str | None]]:
    """Also return each input's artifact ID in input order, or None if rejected.

    Job-item contract validation (required source-document fields) runs in document
    orchestration discovery before inputs are built; this layer ingests only the
    rows callers pass through.

    When a revised payload arrives with a fetch instant earlier than the active
    artifact's observation window, the row is stored as an inactive historical
    record (lineage preserved, newer active row unchanged) and the input mapping
    is ``None`` so orchestration can treat the job item as rejected for publish.
    """
    records_by_id = {row.artifact_id: row for row in existing_records}
    input_artifact_ids: list[str | None] = [None] * len(inputs)
    active_by_key: dict[tuple[str, str, str], str] = {}
    superseded_by_checksum: dict[tuple[str, str, str, str], list[RawArtifactRecord]] = defaultdict(
        list
    )
    for row in sorted(
        existing_records, key=lambda current: (current.first_seen_at, current.artifact_id)
    ):
        key = _artifact_key(
            plan_id=row.plan_id,
            plan_period=row.plan_period,
            source_url=row.source_url,
        )
        if not row.is_active:
            superseded_by_checksum[(*key, row.checksum_sha256)].append(row)
            continue
        existing_active = active_by_key.get(key)
        if existing_active is not None and existing_active != row.artifact_id:
            msg = (
                "existing_records contains multiple active artifacts for key "
                f"{key[0]}|{key[1]}|{key[2]}"
            )
            raise ValueError(msg)
        active_by_key[key] = row.artifact_id

    new_count = 0
    unchanged_count = 0
    superseded_count = 0
    failed_count = 0

    valid_inputs: list[tuple[tuple[str, str, str], datetime, int]] = []
    for index, item in enumerate(inputs):
        artifact_key = _artifact_key(
            plan_id=item.plan_id,
            plan_period=item.plan_period,
            source_url=item.source_url,
        )
        fetched_time = _parse_utc_timestamp(item.fetched_at)
        if not all(artifact_key) or not item.mime_type.strip() or fetched_time is None:
            failed_count += 1
            continue
        valid_inputs.append((artifact_key, fetched_time, index))

    for artifact_key, fetched_time, index in sorted(valid_inputs):
        item = inputs[index]
        fetched_at = fetched_time.isoformat().replace("+00:00", "Z")
        checksum = _checksum_sha256(item.content_bytes)
        artifact_id = _artifact_id(
            artifact_key=artifact_key, checksum=checksum, fetched_at=fetched_at
        )
        active_artifact_id = active_by_key.get(artifact_key)
        if active_artifact_id is not None:
            if artifact_id in records_by_id:
                existing = records_by_id[artifact_id]
                active_row = records_by_id[active_artifact_id]
                if (
                    not existing.is_active
                    and existing.first_seen_at == existing.last_seen_at
                    and fetched_time < _record_timestamp(active_row.first_seen_at)
                ):
                    if _was_accepted_before_same_instant_supersession(records_by_id, existing):
                        input_artifact_ids[index] = artifact_id
                    else:
                        input_artifact_ids[index] = None
                    unchanged_count += 1
                    continue
                # Keep the original lineage when replaying an already-ingested revision.
                input_artifact_ids[index] = artifact_id
                unchanged_count += 1
                continue
            active_row = records_by_id[active_artifact_id]
            # An unchanged fetch may have used an older artifact's ID before supersession.
            historical = max(
                (
                    (first_seen, row.artifact_id)
                    for row in superseded_by_checksum.get((*artifact_key, checksum), [])
                    if (first_seen := datetime.fromisoformat(row.first_seen_at))
                    <= fetched_time
                    <= datetime.fromisoformat(row.last_seen_at)
                ),
                default=None,
            )
            if historical is not None:
                input_artifact_ids[index] = historical[1]
                unchanged_count += 1
                continue
            if active_row.checksum_sha256 == checksum:
                if fetched_time > _record_timestamp(active_row.last_seen_at):
                    records_by_id[active_artifact_id] = replace(active_row, last_seen_at=fetched_at)
                input_artifact_ids[index] = active_artifact_id
                unchanged_count += 1
                continue
            if fetched_time < _record_timestamp(active_row.first_seen_at):
                chain = lineage_for_artifact(
                    records=list(records_by_id.values()),
                    artifact_id=active_artifact_id,
                )
                predecessor_id: str | None = None
                successor_id = chain[0].artifact_id if chain else active_artifact_id
                for chain_row in chain:
                    if _record_timestamp(chain_row.first_seen_at) <= fetched_time:
                        predecessor_id = chain_row.artifact_id
                        continue
                    successor_id = chain_row.artifact_id
                    break
                else:
                    successor_id = active_artifact_id
                late_record = RawArtifactRecord(
                    artifact_id=artifact_id,
                    plan_id=artifact_key[0],
                    plan_period=artifact_key[1],
                    source_url=artifact_key[2],
                    fetched_at=fetched_at,
                    mime_type=item.mime_type.strip(),
                    byte_size=len(item.content_bytes),
                    checksum_sha256=checksum,
                    is_active=False,
                    supersedes_artifact_id=predecessor_id,
                    superseded_by_artifact_id=successor_id,
                    first_seen_at=fetched_at,
                    last_seen_at=fetched_at,
                )
                records_by_id[artifact_id] = late_record
                superseded_by_checksum[(*artifact_key, checksum)].append(late_record)
                if predecessor_id is not None:
                    predecessor = records_by_id[predecessor_id]
                    records_by_id[predecessor_id] = replace(
                        predecessor,
                        superseded_by_artifact_id=artifact_id,
                    )
                successor = records_by_id[successor_id]
                records_by_id[successor_id] = replace(
                    successor,
                    supersedes_artifact_id=artifact_id,
                )
                new_count += 1
                input_artifact_ids[index] = None
                continue
            records_by_id[active_artifact_id] = replace(
                active_row,
                is_active=False,
                superseded_by_artifact_id=artifact_id,
                last_seen_at=fetched_at,
            )
            superseded_count += 1
        else:
            new_count += 1

        records_by_id[artifact_id] = RawArtifactRecord(
            artifact_id=artifact_id,
            plan_id=artifact_key[0],
            plan_period=artifact_key[1],
            source_url=artifact_key[2],
            fetched_at=fetched_at,
            mime_type=item.mime_type.strip(),
            byte_size=len(item.content_bytes),
            checksum_sha256=checksum,
            is_active=True,
            supersedes_artifact_id=active_artifact_id,
            superseded_by_artifact_id=None,
            first_seen_at=fetched_at,
            last_seen_at=fetched_at,
        )
        active_by_key[artifact_key] = artifact_id
        input_artifact_ids[index] = artifact_id

    records = sorted(
        records_by_id.values(),
        key=lambda row: (
            row.plan_id,
            row.plan_period,
            row.source_url,
            row.first_seen_at,
            row.artifact_id,
        ),
    )
    return (
        records,
        IngestionRunMetrics(
            new_count=new_count,
            unchanged_count=unchanged_count,
            superseded_count=superseded_count,
            failed_count=failed_count,
        ),
        input_artifact_ids,
    )


def lineage_for_artifact(
    *, records: list[RawArtifactRecord], artifact_id: str
) -> list[RawArtifactRecord]:
    """Return full supersession lineage chain for one artifact id."""
    records_by_id = {row.artifact_id: row for row in records}
    current = records_by_id.get(artifact_id)
    if current is None:
        return []

    # Walk to root artifact, guarding against cycles.
    visited_up: set[str] = {current.artifact_id}
    while current.supersedes_artifact_id is not None:
        parent = records_by_id.get(current.supersedes_artifact_id)
        if parent is None:
            break
        if parent.artifact_id in visited_up:
            break
        visited_up.add(parent.artifact_id)
        current = parent

    lineage: list[RawArtifactRecord] = [current]
    visited_down: set[str] = {current.artifact_id}
    while lineage[-1].superseded_by_artifact_id is not None:
        child_id = lineage[-1].superseded_by_artifact_id or ""
        if child_id in visited_down:
            break
        child = records_by_id.get(child_id)
        if child is None:
            break
        visited_down.add(child.artifact_id)
        lineage.append(child)
    return lineage
