"""Load upstream ``identity-map/v1`` artifacts and resolve display names."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pension_data.interop.identity_normalize import is_canonical_id, normalize_name, unresolved_id


class IdentityMapError(ValueError):
    """Raised when an ``identity-map/v1`` file fails validation."""


@dataclass(frozen=True, slots=True)
class IdentityMapEntry:
    canonical_id: str
    aliases: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class IdentityMap:
    path: Path
    entity_type: str
    schema_version: str
    entries: tuple[IdentityMapEntry, ...]


@dataclass(frozen=True, slots=True)
class Resolution:
    printed_name: str
    key: str
    canonical_id: str
    resolved: bool
    matched_alias: str | None
    reason: Literal["exact_alias", "no_match", "ambiguous"]


def _require_mapping(path: Path, payload: object) -> dict[str, Any]:
    if isinstance(payload, list):
        raise IdentityMapError(f"{path}: expected a JSON object, got a list")
    if not isinstance(payload, dict):
        raise IdentityMapError(f"{path}: expected a JSON object, got {type(payload).__name__}")
    return payload


def _identity_map_from_payload(
    map_path: Path, payload: object, *, entity_type: str = "manager"
) -> IdentityMap:
    data = _require_mapping(map_path, payload)

    schema_version = data.get("schema_version")
    if schema_version != "identity-map/v1":
        raise IdentityMapError(
            f"{map_path}: schema_version must be identity-map/v1, got {schema_version!r}"
        )

    file_entity_type = data.get("entity_type")
    if file_entity_type != entity_type:
        raise IdentityMapError(
            f"{map_path}: entity_type must be {entity_type!r}, got {file_entity_type!r}"
        )

    raw_entries = data.get("entries")
    if not isinstance(raw_entries, list):
        raise IdentityMapError(f"{map_path}: entries must be a list")

    entries: list[IdentityMapEntry] = []
    for index, raw_entry in enumerate(raw_entries):
        if not isinstance(raw_entry, dict):
            raise IdentityMapError(f"{map_path}: entries[{index}] must be an object")
        canonical_id = raw_entry.get("canonical_id")
        if not isinstance(canonical_id, str) or not canonical_id:
            raise IdentityMapError(f"{map_path}: entry missing canonical_id")
        if not is_canonical_id(canonical_id):
            raise IdentityMapError(
                f"{map_path}: canonical_id {canonical_id!r} does not match fleet pattern"
            )
        aliases = raw_entry.get("aliases")
        if not isinstance(aliases, list) or not aliases:
            raise IdentityMapError(f"{map_path}: entry missing aliases")
        alias_strings: list[str] = []
        for alias in aliases:
            if not isinstance(alias, str) or not alias:
                raise IdentityMapError(f"{map_path}: entry aliases must be non-empty strings")
            alias_strings.append(alias)
        entries.append(IdentityMapEntry(canonical_id=canonical_id, aliases=tuple(alias_strings)))

    return IdentityMap(
        path=map_path,
        entity_type=entity_type,
        schema_version=schema_version,
        entries=tuple(entries),
    )


def load_identity_map(path: Path | str, *, entity_type: str = "manager") -> IdentityMap:
    map_path = Path(path)
    return _identity_map_from_payload(
        map_path, json.loads(map_path.read_text(encoding="utf-8")), entity_type=entity_type
    )


def load_identity_map_bytes(
    path: Path | str, data: bytes, *, entity_type: str = "manager"
) -> IdentityMap:
    map_path = Path(path)
    return _identity_map_from_payload(
        map_path, json.loads(data.decode("utf-8")), entity_type=entity_type
    )


def resolve_names(names: Sequence[str], identity_map: IdentityMap) -> list[Resolution]:
    entity_type = identity_map.entity_type
    results: list[Resolution] = []
    for printed_name in names:
        key = normalize_name(printed_name)
        matching: list[tuple[IdentityMapEntry, str]] = []
        for entry in identity_map.entries:
            for alias in entry.aliases:
                if normalize_name(alias) == key:
                    matching.append((entry, alias))
                    break
        if len(matching) == 1:
            entry, alias = matching[0]
            results.append(
                Resolution(
                    printed_name=printed_name,
                    key=key,
                    canonical_id=entry.canonical_id,
                    resolved=True,
                    matched_alias=alias,
                    reason="exact_alias",
                )
            )
        elif len(matching) == 0:
            results.append(
                Resolution(
                    printed_name=printed_name,
                    key=key,
                    canonical_id=unresolved_id(entity_type, printed_name),
                    resolved=False,
                    matched_alias=None,
                    reason="no_match",
                )
            )
        else:
            results.append(
                Resolution(
                    printed_name=printed_name,
                    key=key,
                    canonical_id=unresolved_id(entity_type, printed_name),
                    resolved=False,
                    matched_alias=None,
                    reason="ambiguous",
                )
            )
    return results
