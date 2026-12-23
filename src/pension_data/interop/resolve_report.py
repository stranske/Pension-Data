"""Resolve portfolio manager rows on a PDF report page through an identity map."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from pension_data.interop.identity_join import (
    IdentityMapError,
    load_identity_map_bytes,
    resolve_names,
)
from pension_data.interop.manager_table import extract_manager_rows_from_bytes

SCHEMA_VERSION = "pension-data-resolutions/v1"


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write_json_atomic(out_path: Path, payload: dict[str, Any]) -> None:
    content = json.dumps(payload, indent=2) + "\n"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=out_path.parent,
            prefix=f".{out_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
        os.replace(tmp_path, out_path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                tmp_path.unlink()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pension_data.interop.resolve_report",
        description=(
            "Resolve portfolio manager rows on one PDF report page through an identity map."
        ),
    )
    parser.add_argument(
        "--identity-map",
        type=Path,
        required=True,
        help="Path to an identity-map/v1 JSON file.",
    )
    parser.add_argument(
        "--pdf",
        type=Path,
        required=True,
        help="Path to the PDF report file.",
    )
    parser.add_argument(
        "--page-index",
        type=int,
        required=True,
        help="Zero-based page index in the PDF report.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        required=True,
        help="Output directory where resolutions.json will be written.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    identity_map_path: Path = args.identity_map
    pdf_path: Path = args.pdf
    page_index: int = args.page_index
    out_dir: Path = args.out

    try:
        if page_index < 0:
            raise ValueError(f"page_index must be non-negative, got {page_index}")

        identity_map_bytes = identity_map_path.read_bytes()
        identity_map_sha256 = _sha256_bytes(identity_map_bytes)
        identity_map = load_identity_map_bytes(identity_map_path, identity_map_bytes)

        pdf_bytes = pdf_path.read_bytes()
        pdf_sha256 = _sha256_bytes(pdf_bytes)
        manager_rows = extract_manager_rows_from_bytes(pdf_bytes, page_index)
        resolutions = resolve_names([row.name for row in manager_rows], identity_map)

        rows_payload: list[dict[str, Any]] = [
            {
                "printed_name": row.name,
                "asset_class": row.asset_class,
                "page": row.page,
                "canonical_id": resolution.canonical_id,
                "resolved": resolution.resolved,
                "reason": resolution.reason,
            }
            for row, resolution in zip(manager_rows, resolutions, strict=True)
        ]

        total = len(rows_payload)
        resolved = sum(1 for resolution in resolutions if resolution.resolved)

        payload: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "pdf_sha256": pdf_sha256,
            "identity_map_sha256": identity_map_sha256,
            "page_index": page_index,
            "total": total,
            "resolved": resolved,
            "rows": rows_payload,
        }

        _write_json_atomic(out_dir / "resolutions.json", payload)
    except (IdentityMapError, OSError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2

    print(f"resolved {resolved} of {total} (page_index {page_index})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
