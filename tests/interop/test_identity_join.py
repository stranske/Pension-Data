"""Identity-map reader join contract tests (Manager-Database fixtures stage)."""

from __future__ import annotations

import hashlib
import importlib
import json
from dataclasses import replace
from pathlib import Path

import pytest

from pension_data.interop.identity_join import (
    IdentityMapEntry,
    IdentityMapError,
    load_identity_map,
    resolve_names,
)
from pension_data.interop.identity_normalize import normalize_name

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "upstream"
PINNED_MAP = FIXTURES / "manager-database" / "identity-map-manager.json"
VECTORS = FIXTURES / "identity_name_vectors.json"
PINS = FIXTURES / "PINS.json"
JOINS = ROOT / "interop" / "joins.json"


def test_reference_map_resolves_manager_names() -> None:
    identity_map = load_identity_map(PINNED_MAP)
    names = [
        "Summit-Arc Advisors",
        "SUMMIT ARC ADVISORS L.L.C.",
        "Northbeam Capital",
        "Reference Fund",
        "Unknown Partners LP",
    ]
    results = resolve_names(names, identity_map)
    assert [item.canonical_id for item in results] == [
        "manager:crd_999001",
        "manager:crd_999001",
        "manager:cik_0000000002",
        "manager:cik_0000000001",
        "manager:unresolved_unknown_partners",
    ]
    assert [item.resolved for item in results] == [True, True, True, True, False]


def test_reader_refuses_unknown_version_and_type(tmp_path: Path) -> None:
    base = json.loads(PINNED_MAP.read_text(encoding="utf-8"))

    bad_version = dict(base)
    bad_version["schema_version"] = "identity-map/v2"
    version_path = tmp_path / "bad-version.json"
    version_path.write_text(json.dumps(bad_version), encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(version_path)):
        load_identity_map(version_path)

    bad_entity = dict(base)
    bad_entity["entity_type"] = "fund"
    entity_path = tmp_path / "bad-entity.json"
    entity_path.write_text(json.dumps(bad_entity), encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(entity_path)):
        load_identity_map(entity_path)

    list_path = tmp_path / "bare-list.json"
    list_path.write_text("[]", encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(list_path)):
        load_identity_map(list_path)

    bad_entries_type = dict(base)
    bad_entries_type["entries"] = {}
    entries_type_path = tmp_path / "bad-entries-type.json"
    entries_type_path.write_text(json.dumps(bad_entries_type), encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(entries_type_path)):
        load_identity_map(entries_type_path)

    bad_entry_shape = dict(base)
    bad_entry_shape["entries"] = ["not-an-object"]
    entry_shape_path = tmp_path / "bad-entry-shape.json"
    entry_shape_path.write_text(json.dumps(bad_entry_shape), encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(entry_shape_path)):
        load_identity_map(entry_shape_path)

    bad_canonical = dict(base)
    bad_canonical["entries"] = [
        {
            "aliases": ["Example Manager"],
            "canonical_id": "manager:bad id",
        }
    ]
    canonical_path = tmp_path / "bad-canonical-id.json"
    canonical_path.write_text(json.dumps(bad_canonical), encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(canonical_path)):
        load_identity_map(canonical_path)

    missing_aliases = dict(base)
    missing_aliases["entries"] = [{"canonical_id": "manager:cik_0000000001", "aliases": []}]
    aliases_path = tmp_path / "missing-aliases.json"
    aliases_path.write_text(json.dumps(missing_aliases), encoding="utf-8")
    with pytest.raises(IdentityMapError, match=str(aliases_path)):
        load_identity_map(aliases_path)


def test_two_matching_entries_are_ambiguous() -> None:
    identity_map = load_identity_map(PINNED_MAP)
    duplicated_entries = identity_map.entries + (
        IdentityMapEntry(
            canonical_id="manager:cik_0000000099",
            aliases=("Northbeam Capital",),
        ),
    )
    ambiguous_identity_map = replace(identity_map, entries=duplicated_entries)
    results = resolve_names(["Northbeam Capital"], ambiguous_identity_map)
    assert len(results) == 1
    assert results[0].canonical_id == "manager:unresolved_northbeam_capital"
    assert results[0].reason == "ambiguous"
    assert results[0].resolved is False


def test_copied_normalizer_matches_vectors() -> None:
    vectors_payload = json.loads(VECTORS.read_text(encoding="utf-8"))
    for vector in vectors_payload["vectors"]:
        assert normalize_name(vector["input"]) == vector["key"]

    pins = json.loads(PINS.read_text(encoding="utf-8"))
    expected_sha = next(
        pin["sha256"] for pin in pins["pins"] if pin["name"] == "manager-database-identity"
    )
    digest = hashlib.sha256(PINNED_MAP.read_bytes()).hexdigest()
    assert digest == expected_sha


def _test_function_exists(test_ref: str) -> None:
    module_path, function_name = test_ref.split("::", 1)
    module = importlib.import_module(module_path.replace("/", ".").removesuffix(".py"))
    assert hasattr(module, function_name), test_ref
    assert callable(getattr(module, function_name))


def test_joins_file_declares_identity_join() -> None:
    payload = json.loads(JOINS.read_text(encoding="utf-8"))
    fixture_joins = [join for join in payload["joins"] if join.get("stage") == "fixtures"]
    real_document_joins = [
        join for join in payload["joins"] if join.get("stage") == "real_documents"
    ]
    assert len(fixture_joins) == 1
    assert len(real_document_joins) == 1

    for join in (fixture_joins[0], real_document_joins[0]):
        assert join["upstream"] == "stranske/Manager-Database"
        _test_function_exists(join["test"])
