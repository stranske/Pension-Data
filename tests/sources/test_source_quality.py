"""Tests for source-quality schema and validation gates."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, cast

import pytest

from pension_data.ops.foundation import (
    _build_discovery_records,
    _build_source_map_contexts,
    _resolve_seed_expected_plan_identity,
    _SourceMapPlanContext,
    categorize_failure,
)
from pension_data.sources.discovery import classify_official_resolution, discovery_resolution_rows
from pension_data.sources.schema import CrawlConstraints, SourceMapEntry, SourceMapRecord
from pension_data.sources.validate import (
    SourceValidationError,
    authority_resolution_consistency_errors,
    validate_source_map,
    validate_source_map_record,
)


def _source_map_seed_entry(**overrides: object) -> SourceMapEntry:
    defaults: dict[str, object] = {
        "plan_id": "CA-PERS",
        "plan_name": "CalPERS",
        "expected_plan_identity": "CA-PERS",
        "seed_url": "https://reports.ca.gov/pensions",
        "allowed_domains": ("reports.ca.gov",),
        "doc_type_hints": ("annual_report",),
        "pagination_hints": ("single_page",),
        "crawl_constraints": CrawlConstraints(max_pages=5, max_depth=1),
        "source_authority_tier": "official",
        "mismatch_reason": None,
        "overrides": None,
    }
    defaults.update(overrides)
    return SourceMapEntry(**defaults)  # type: ignore[arg-type]


def _valid_record() -> SourceMapRecord:
    return SourceMapRecord(
        plan_id="CA-PERS",
        plan_period="FY2024",
        cohort="state",
        source_url="https://example.gov/acfr.pdf",
        source_authority_tier="official",
        official_resolution_state="available_official",
        expected_plan_identity="CA-PERS",
        observed_plan_identity=None,
        mismatch_reason=None,
    )


def test_validate_source_map_record_requires_valid_authority_tier() -> None:
    record = replace(_valid_record(), source_authority_tier="high-confidence-third-party")
    errors = validate_source_map_record(record)
    assert "available_official requires source_authority_tier" in "\n".join(errors)


def test_validate_source_map_record_accepts_official_mirror_with_available_official() -> None:
    record = replace(_valid_record(), source_authority_tier="official-mirror")
    assert validate_source_map_record(record) == []


def test_validate_source_map_record_accepts_stale_period_on_official_source() -> None:
    record = replace(
        _valid_record(),
        source_authority_tier="official",
        mismatch_reason="stale_period",
    )
    assert validate_source_map_record(record) == []


def test_validate_source_map_record_accepts_legitimate_third_party_non_official_context() -> None:
    record = replace(
        _valid_record(),
        plan_id="TX-ERS",
        official_resolution_state="available_non_official_only",
        source_authority_tier="high-confidence-third-party",
        mismatch_reason="non_official_only",
    )
    assert validate_source_map_record(record) == []


def test_validate_source_map_record_rejects_official_tier_with_non_official_only_resolution() -> (
    None
):
    record = replace(
        _valid_record(),
        official_resolution_state="available_non_official_only",
        source_authority_tier="official",
        mismatch_reason="non_official_only",
    )
    errors = validate_source_map_record(record)
    assert "available_non_official_only cannot use an official authority tier" in "\n".join(errors)


def test_authority_resolution_consistency_errors_flags_third_party_available_official() -> None:
    record = replace(
        _valid_record(),
        source_authority_tier="high-confidence-third-party",
        official_resolution_state="available_official",
    )
    errors = authority_resolution_consistency_errors(record)
    assert errors == [
        "available_official requires source_authority_tier of 'official' or 'official-mirror'"
    ]


def test_authority_resolution_consistency_errors_accepts_official_and_contextual_third_party() -> (
    None
):
    official = _valid_record()
    stale_official = replace(official, mismatch_reason="stale_period")
    third_party = replace(
        official,
        plan_id="TX-ERS",
        official_resolution_state="available_non_official_only",
        source_authority_tier="high-confidence-third-party",
        mismatch_reason="non_official_only",
    )
    assert authority_resolution_consistency_errors(official) == []
    assert authority_resolution_consistency_errors(stale_official) == []
    assert authority_resolution_consistency_errors(third_party) == []


def test_validate_source_map_record_rejects_unknown_mismatch_reason() -> None:
    record = replace(
        _valid_record(),
        official_resolution_state="not_found",
        mismatch_reason=cast(Any, "unknown"),
    )
    errors = validate_source_map_record(record)
    assert "invalid mismatch_reason 'unknown'" in "\n".join(errors)


def test_validate_source_map_record_requires_wrong_plan_identity_delta() -> None:
    same_identity = replace(
        _valid_record(),
        official_resolution_state="available_official",
        source_authority_tier="official",
        mismatch_reason="wrong_plan",
        observed_plan_identity="CA-PERS",
    )
    errors = validate_source_map_record(same_identity)
    assert "wrong_plan mismatch requires different expected/observed identities" in "\n".join(
        errors
    )


def test_validate_source_map_record_allows_wrong_plan_with_available_official() -> None:
    record = replace(
        _valid_record(),
        official_resolution_state="available_official",
        source_authority_tier="official",
        mismatch_reason="wrong_plan",
        observed_plan_identity="CALPERS-ALT",
    )
    assert validate_source_map_record(record) == []


def test_validate_source_map_record_requires_non_official_mismatch_state_alignment() -> None:
    record = replace(
        _valid_record(),
        official_resolution_state="available_non_official_only",
        source_authority_tier="high-confidence-third-party",
        mismatch_reason=None,
    )
    errors = validate_source_map_record(record)
    assert "available_non_official_only requires mismatch_reason of non_official_only" in "\n".join(
        errors
    )


def test_validate_source_map_record_rejects_observed_identity_without_wrong_plan() -> None:
    record = replace(
        _valid_record(),
        mismatch_reason="stale_period",
        observed_plan_identity="CA-PERS-MISMATCH",
    )
    errors = validate_source_map_record(record)
    assert "observed_plan_identity is only valid when mismatch_reason is wrong_plan" in "\n".join(
        errors
    )


def test_matching_and_missing_observations_without_other_errors_stay_unchanged() -> None:
    missing_observation = replace(
        _valid_record(),
        observed_plan_identity=None,
        mismatch_reason=None,
    )
    assert validate_source_map_record(missing_observation) == []

    unnormalized_matching = replace(
        _valid_record(),
        expected_plan_identity="CA-PERS",
        observed_plan_identity="CA-PERS",
        mismatch_reason=None,
    )
    assert validate_source_map_record(unnormalized_matching) == [
        "observed_plan_identity is only valid when mismatch_reason is wrong_plan"
    ]

    records = _build_discovery_records(
        fixture={
            "discovered_records": [
                {
                    "plan_id": "CA-PERS",
                    "plan_period": "FY2024",
                    "cohort": "state",
                    "source_url": "https://reports.ca.gov/pensions/ca-pers-fy2024.pdf",
                    "source_authority_tier": "official",
                    "official_resolution_state": "available_official",
                    "expected_plan_identity": "CA-PERS",
                    "observed_plan_identity": "CA-PERS",
                    "mismatch_reason": None,
                },
                {
                    "plan_id": "TX-ERS",
                    "plan_period": "FY2024",
                    "cohort": "state",
                    "source_url": "https://ers.texas.gov/reports/tx-ers-fy2024.pdf",
                    "source_authority_tier": "official-mirror",
                    "official_resolution_state": "available_official",
                    "expected_plan_identity": "TX-ERS",
                    "observed_plan_identity": None,
                    "mismatch_reason": None,
                },
            ]
        },
        source_map_context_by_plan={
            "CA-PERS": _SourceMapPlanContext(
                allowed_domains=("reports.ca.gov",),
                expected_plan_identity_by_domain={"reports.ca.gov": "CA-PERS"},
            ),
            "TX-ERS": _SourceMapPlanContext(
                allowed_domains=("ers.texas.gov",),
                expected_plan_identity_by_domain={"ers.texas.gov": "TX-ERS"},
            ),
        },
        registry_plan_ids={"CA-PERS", "TX-ERS"},
    )
    assert len(records) == 2
    for record in records:
        assert record.mismatch_reason is None
        assert record.observed_plan_identity is None
        assert validate_source_map_record(record) == []


def test_build_source_map_contexts_raises_on_conflicting_seed_host_identities() -> None:
    entries = [
        _source_map_seed_entry(
            seed_url="https://reports.ca.gov/path-a",
            expected_plan_identity="CA-PERS",
        ),
        _source_map_seed_entry(
            seed_url="https://reports.ca.gov/path-b",
            expected_plan_identity="TX-ERS",
        ),
    ]
    with pytest.raises(ValueError, match="conflicting expected_plan_identity.*seed host"):
        _build_source_map_contexts(entries)


def test_build_source_map_contexts_raises_on_conflicting_domain_identities() -> None:
    entries = [
        _source_map_seed_entry(
            seed_url="https://a.example.gov/seed",
            allowed_domains=("shared.example.gov",),
            expected_plan_identity="CA-PERS",
        ),
        _source_map_seed_entry(
            seed_url="https://b.example.gov/seed",
            allowed_domains=("shared.example.gov",),
            expected_plan_identity="TX-ERS",
        ),
    ]
    with pytest.raises(ValueError, match="allowed domain 'shared.example.gov'"):
        _build_source_map_contexts(entries)


def test_build_source_map_contexts_resolves_overlapping_domains_with_one_identity() -> None:
    entry = _source_map_seed_entry(
        allowed_domains=("ers.texas.gov", "texas.gov"),
        expected_plan_identity="TX-ERS",
    )
    contexts = _build_source_map_contexts([entry])
    context = contexts["CA-PERS"]
    assert context.expected_plan_identity_by_domain["ers.texas.gov"] == "TX-ERS"
    assert context.expected_plan_identity_by_domain["texas.gov"] == "TX-ERS"
    assert (
        _resolve_seed_expected_plan_identity(
            plan_id="CA-PERS",
            host="ers.texas.gov",
            context=context,
        )
        == "TX-ERS"
    )


def test_resolve_seed_expected_plan_identity_raises_when_host_has_no_mapped_identity() -> None:
    context = _SourceMapPlanContext(
        allowed_domains=("reports.ca.gov", "unknown.example.gov"),
        expected_plan_identity_by_domain={"reports.ca.gov": "CA-PERS"},
    )
    with pytest.raises(ValueError, match="has no source-map expected_plan_identity"):
        _resolve_seed_expected_plan_identity(
            plan_id="CA-PERS",
            host="unknown.example.gov",
            context=context,
        )


def test_resolve_seed_expected_plan_identity_raises_when_domain_identities_ambiguous() -> None:
    context = _SourceMapPlanContext(
        allowed_domains=("texas.gov", "ers.texas.gov"),
        expected_plan_identity_by_domain={
            "texas.gov": "TX-ERS-A",
            "ers.texas.gov": "TX-ERS-B",
        },
    )
    with pytest.raises(ValueError, match="ambiguous source-map expected_plan_identity"):
        _resolve_seed_expected_plan_identity(
            plan_id="TX-ERS",
            host="ers.texas.gov",
            context=context,
        )


def test_build_discovery_records_raises_when_host_has_no_mapped_identity() -> None:
    context = _SourceMapPlanContext(
        allowed_domains=("reports.ca.gov", "orphan.example.gov"),
        expected_plan_identity_by_domain={"reports.ca.gov": "CA-PERS"},
    )
    with pytest.raises(ValueError, match="has no source-map expected_plan_identity"):
        _build_discovery_records(
            fixture={
                "discovered_records": [
                    {
                        "plan_id": "CA-PERS",
                        "plan_period": "FY2024",
                        "cohort": "state",
                        "source_url": "https://orphan.example.gov/pensions/ca-pers-fy2024.pdf",
                        "source_authority_tier": "official",
                        "official_resolution_state": "available_official",
                        "expected_plan_identity": "CA-PERS",
                        "observed_plan_identity": None,
                        "mismatch_reason": None,
                    }
                ]
            },
            source_map_context_by_plan={"CA-PERS": context},
            registry_plan_ids={"CA-PERS"},
        )


def test_build_discovery_records_raises_when_seed_identity_is_ambiguous_for_host() -> None:
    context = _SourceMapPlanContext(
        allowed_domains=("texas.gov", "ers.texas.gov"),
        expected_plan_identity_by_domain={
            "texas.gov": "TX-ERS-A",
            "ers.texas.gov": "TX-ERS-B",
        },
    )
    with pytest.raises(ValueError, match="ambiguous source-map expected_plan_identity"):
        _build_discovery_records(
            fixture={
                "discovered_records": [
                    {
                        "plan_id": "TX-ERS",
                        "plan_period": "FY2024",
                        "cohort": "state",
                        "source_url": "https://ers.texas.gov/reports/tx-ers-fy2024.pdf",
                        "source_authority_tier": "official-mirror",
                        "official_resolution_state": "available_official",
                        "expected_plan_identity": "TX-ERS-B",
                        "observed_plan_identity": None,
                        "mismatch_reason": None,
                    }
                ]
            },
            source_map_context_by_plan={"TX-ERS": context},
            registry_plan_ids={"TX-ERS"},
        )


def test_source_map_seed_host_conflict_categorizes_as_source_map_breakage() -> None:
    message = (
        "ValueError: conflicting expected_plan_identity for "
        "CA-PERS seed host 'reports.ca.gov': 'CA-PERS' vs 'TX-ERS'"
    )
    assert categorize_failure(stage="source_map", message=message) == "source_map_breakage"


def test_build_discovery_records_uses_seed_identity_and_flags_wrong_plan_before_clearing() -> None:
    records = _build_discovery_records(
        fixture={
            "discovered_records": [
                {
                    "plan_id": "TX-ERS",
                    "plan_period": "FY2024",
                    "cohort": "state",
                    "source_url": "https://ers.texas.gov/reports/tx-ers-fy2024.pdf",
                    "source_authority_tier": "official-mirror",
                    "official_resolution_state": "available_official",
                    "expected_plan_identity": "CA-PERS",
                    "observed_plan_identity": "CA-PERS",
                    "mismatch_reason": None,
                }
            ]
        },
        source_map_context_by_plan={
            "TX-ERS": _SourceMapPlanContext(
                allowed_domains=("ers.texas.gov",),
                expected_plan_identity_by_domain={"ers.texas.gov": "TX-ERS"},
            ),
        },
        registry_plan_ids={"TX-ERS"},
    )
    record = records[0]
    assert record.expected_plan_identity == "TX-ERS"
    assert record.observed_plan_identity == "CA-PERS"
    assert record.mismatch_reason == "wrong_plan"


def test_build_discovery_records_normalizes_matching_identity_with_explicit_mismatch_reasons() -> (
    None
):
    records = _build_discovery_records(
        fixture={
            "discovered_records": [
                {
                    "plan_id": "CA-PERS",
                    "plan_period": "FY2024",
                    "cohort": "state",
                    "source_url": "https://reports.ca.gov/pensions/ca-pers-fy2024-stale.pdf",
                    "source_authority_tier": "official",
                    "official_resolution_state": "available_official",
                    "expected_plan_identity": "CA-PERS",
                    "observed_plan_identity": "CA-PERS",
                    "mismatch_reason": "stale_period",
                },
                {
                    "plan_id": "TX-ERS",
                    "plan_period": "FY2024",
                    "cohort": "state",
                    "source_url": "https://ers.texas.gov/reports/tx-ers-fy2024-wrong-plan.pdf",
                    "source_authority_tier": "official-mirror",
                    "official_resolution_state": "available_official",
                    "expected_plan_identity": "TX-ERS",
                    "observed_plan_identity": "TX-ERS",
                    "mismatch_reason": "wrong_plan",
                },
            ]
        },
        source_map_context_by_plan={
            "CA-PERS": _SourceMapPlanContext(
                allowed_domains=("reports.ca.gov",),
                expected_plan_identity_by_domain={"reports.ca.gov": "CA-PERS"},
            ),
            "TX-ERS": _SourceMapPlanContext(
                allowed_domains=("ers.texas.gov",),
                expected_plan_identity_by_domain={"ers.texas.gov": "TX-ERS"},
            ),
        },
        registry_plan_ids={"CA-PERS", "TX-ERS"},
    )
    records_by_plan = {record.plan_id: record for record in records}

    stale_record = records_by_plan["CA-PERS"]
    assert stale_record.observed_plan_identity is None
    assert stale_record.mismatch_reason == "stale_period"
    assert validate_source_map_record(stale_record) == []

    wrong_plan_record = records_by_plan["TX-ERS"]
    assert wrong_plan_record.observed_plan_identity == "TX-ERS"
    assert wrong_plan_record.mismatch_reason == "wrong_plan"
    assert validate_source_map_record(wrong_plan_record) == [
        "wrong_plan mismatch requires different expected/observed identities"
    ]


def test_validate_source_map_record_requires_stale_period_to_use_available_official() -> None:
    record = replace(
        _valid_record(),
        official_resolution_state="not_found",
        source_authority_tier="high-confidence-third-party",
        mismatch_reason="stale_period",
    )
    errors = validate_source_map_record(record)
    assert (
        "stale_period mismatch requires official_resolution_state of available_official"
        in "\n".join(errors)
    )


def test_validate_source_map_raises_for_invalid_batch() -> None:
    valid = _valid_record()
    invalid = replace(valid, official_resolution_state="available_non_official_only")
    with pytest.raises(SourceValidationError):
        validate_source_map([valid, invalid])


def test_validate_source_map_record_accepts_known_system_overrides() -> None:
    record = replace(
        _valid_record(),
        system_overrides={
            "requires_javascript": True,
            "pagination_mode": "next_link",
            "document_format_hint": "pdf",
            "request_timeout_seconds": 25,
            "rate_limit_per_minute": 10,
            "force_canonical_host": "example.gov",
        },
    )
    assert validate_source_map_record(record) == []


def test_validate_source_map_record_rejects_unknown_override_keys() -> None:
    record = replace(
        _valid_record(),
        system_overrides={"unsupported_key": "value"},
    )
    errors = validate_source_map_record(record)
    assert "unknown system_overrides keys ['unsupported_key']" in "\n".join(errors)


def test_validate_source_map_record_rejects_invalid_override_values() -> None:
    record = replace(
        _valid_record(),
        system_overrides={
            "requires_javascript": "yes",
            "pagination_mode": "cursor",
            "request_timeout_seconds": 0,
        },
    )
    errors = validate_source_map_record(record)
    joined = "\n".join(errors)
    assert "system_overrides.requires_javascript must be a boolean" in joined
    assert "system_overrides.pagination_mode must be one of" in joined
    assert "system_overrides.request_timeout_seconds must be a positive integer" in joined


def test_validate_source_map_rejects_conflicting_per_system_overrides() -> None:
    first = replace(
        _valid_record(),
        plan_period="FY2023",
        system_overrides={"pagination_mode": "single_page"},
    )
    second = replace(
        _valid_record(),
        plan_period="FY2024",
        system_overrides={"pagination_mode": "next_link"},
    )
    with pytest.raises(SourceValidationError) as exc_info:
        validate_source_map([first, second])

    assert "conflicting system_overrides for plan_id 'CA-PERS'" in str(exc_info.value)


@pytest.mark.parametrize(
    ("has_official_source", "has_non_official_source", "expected"),
    [
        (True, True, "available_official"),
        (False, True, "available_non_official_only"),
        (False, False, "not_found"),
    ],
)
def test_classify_official_resolution(
    *,
    has_official_source: bool,
    has_non_official_source: bool,
    expected: str,
) -> None:
    assert (
        classify_official_resolution(
            has_official_source=has_official_source,
            has_non_official_source=has_non_official_source,
        )
        == expected
    )


def test_discovery_output_includes_resolution_state_per_plan_period() -> None:
    rows = discovery_resolution_rows(
        [
            _valid_record(),
            replace(
                _valid_record(),
                plan_id="TX-ERS",
                plan_period="FY2023",
                official_resolution_state="available_non_official_only",
                source_authority_tier="high-confidence-third-party",
            ),
        ]
    )
    assert rows == [
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "cohort": "state",
            "official_resolution_state": "available_official",
        },
        {
            "plan_id": "TX-ERS",
            "plan_period": "FY2023",
            "cohort": "state",
            "official_resolution_state": "available_non_official_only",
        },
    ]
