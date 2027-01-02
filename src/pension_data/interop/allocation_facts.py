"""Write a report's stated year-end asset allocation as dictionary facts with page evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import date
from io import BytesIO
from pathlib import Path
from typing import Any

from pypdf import PdfReader
from pypdf.errors import DependencyError, PyPdfError

CLASS_TERMS: dict[str, str] = {
    "domestic equity": "alloc.equity_weight",
    "international equity": "alloc.equity_weight",
    "other equity": "alloc.equity_weight",
    "domestic fixed income": "alloc.fixed_income_weight",
    "global fixed income": "alloc.fixed_income_weight",
    "other fixed income": "alloc.fixed_income_weight",
    "real estate": "alloc.real_estate_weight",
    "other assets": "alloc.alternatives_weight",
    "cash equivalents": "alloc.cash_weight",
}

_PHRASE = "asset allocation of the Plan was comprised as follows:"
_SUM_TOLERANCE = 0.1
# The contract's entity_ref shape, limited to the one entity type the alloc.* terms allow.
_ENTITY_REF = re.compile(r"pension:[a-z0-9][a-z0-9_.:-]*")
# A list separator: a comma, "and", or both, but only "and" before a number splits a label.
_SEPARATOR = re.compile(r",\s*(?:and\s+)?|\s+and\s+(?=\d)")
_PART = re.compile(r"(?P<number>\d+(?:\.\d+)?)%\s(?P<label>.+)")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _read_sentence(pdf_bytes: bytes, page_index: int) -> tuple[str, list[str]]:
    """Return the whole allocation sentence and its printed `<number>% <label>` parts."""
    pages = PdfReader(BytesIO(pdf_bytes)).pages
    if not 0 <= page_index < len(pages):
        raise ValueError(f"page_index {page_index} is outside the report's {len(pages)} pages")
    text = " ".join((pages[page_index].extract_text() or "").split())
    phrase_start = text.find(_PHRASE)
    if phrase_start < 0:
        raise ValueError(f"page_index {page_index} does not contain {_PHRASE!r}")
    list_start = phrase_start + len(_PHRASE)
    # The appended space lets a sentence that closes the page end like any other.
    list_end = f"{text} ".find(". ", list_start)
    if list_end < 0:
        raise ValueError(f"the allocation sentence does not end on page_index {page_index}")
    previous_end = text.rfind(". ", 0, phrase_start)
    sentence_start = 0 if previous_end < 0 else previous_end + 2
    return text[sentence_start : list_end + 1], _SEPARATOR.split(text[list_start:list_end].strip())


def _parse_parts(parts: list[str]) -> list[tuple[str, float]]:
    pairs: list[tuple[str, float]] = []
    for part in parts:
        match = _PART.fullmatch(part)
        if match is None:
            raise ValueError(f"cannot read allocation part {part!r}")
        label = match["label"].lower()
        if label not in CLASS_TERMS:
            raise ValueError(f"unknown allocation label {label!r}")
        pairs.append((label, float(match["number"])))
    total = round(sum(percent for _, percent in pairs), 4)
    if round(abs(total - 100), 4) > _SUM_TOLERANCE:
        raise ValueError(f"allocation percentages sum to {total}, not 100")
    return pairs


def read_allocation_sentence(pdf_path: Path | str, page_index: int) -> list[tuple[str, float]]:
    """Return the printed (label, percent) pairs from one zero-based page, in order."""
    _, parts = _read_sentence(Path(pdf_path).read_bytes(), page_index)
    return _parse_parts(parts)


def build_allocation_facts(
    pdf_path: Path | str, page_index: int, *, entity_ref: str, as_of: str
) -> dict[str, Any]:
    """Return a fact-set/v1 payload with one fact per allocation term."""
    if _ENTITY_REF.fullmatch(entity_ref) is None:
        raise ValueError(f"entity_ref must match {_ENTITY_REF.pattern}, got {entity_ref!r}")
    if date.fromisoformat(as_of).isoformat() != as_of:
        raise ValueError(f"as_of must be YYYY-MM-DD, got {as_of!r}")
    path = Path(pdf_path)
    pdf_bytes = path.read_bytes()
    pdf_sha256 = _sha256(pdf_bytes)
    sentence, parts = _read_sentence(pdf_bytes, page_index)
    pairs = _parse_parts(parts)

    facts: list[dict[str, Any]] = []
    for term in dict.fromkeys(CLASS_TERMS.values()):
        members = [
            (part, percent)
            for part, (label, percent) in zip(parts, pairs, strict=True)
            if CLASS_TERMS[label] == term
        ]
        if not members:
            raise ValueError(f"the allocation sentence states no class for {term}")
        percent_sum = sum(percent for _, percent in members)
        variable_id = "var:" + _sha256(f"{entity_ref}|{term}|{as_of}|{pdf_sha256}".encode())
        facts.append(
            {
                "schema_version": "tracked-variable/v1",
                "variable_id": variable_id,
                "ontology_key": term,
                "entity_ref": entity_ref,
                "document_id": f"document:{pdf_sha256}",
                "value": round(percent_sum / 100, 4),
                "unit": "ratio",
                "as_reported_value": round(percent_sum, 1),
                "as_reported_unit": "percent",
                "value_text": " + ".join(part for part, _ in members),
                "as_of": as_of,
                "status": "asserted",
                "text_basis": "native",
                "evidence": {
                    "schema_version": "evidence-object/v1",
                    "evidence_id": "evidence:sha256:"
                    + _sha256(f"{variable_id}|{page_index}".encode()),
                    "fact_ref": variable_id,
                    "source_id": pdf_sha256,
                    "method": "text",
                    "excerpt": sentence,
                    "locator": {"page": page_index},
                },
                "provenance": {
                    "document": {"source_id": pdf_sha256, "locator": {"page": page_index}},
                    "mirror": {
                        "blob_path": f"source/{path.name}",
                        "mirror_root": ".",
                        "page_anchor": f"#page={page_index + 1}",
                    },
                },
            }
        )
    return {
        "schema_version": "fact-set/v1",
        "producer": "stranske/Pension-Data",
        "dictionary_version": "1",
        "facts": facts,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pension_data.interop.allocation_facts",
        description="Write a report's stated year-end asset allocation as dictionary facts.",
    )
    parser.add_argument("--pdf", type=Path, required=True, help="Path to the PDF report.")
    parser.add_argument(
        "--page-index", type=int, required=True, help="Zero-based page of the allocation sentence."
    )
    parser.add_argument("--entity-ref", required=True, help="Canonical id of the pension plan.")
    parser.add_argument("--as-of", required=True, help="Allocation date, YYYY-MM-DD.")
    parser.add_argument(
        "--out", type=Path, required=True, help="Folder where facts.json is written."
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        payload = build_allocation_facts(
            args.pdf, args.page_index, entity_ref=args.entity_ref, as_of=args.as_of
        )
        args.out.mkdir(parents=True, exist_ok=True)
        (args.out / "facts.json").write_text(
            json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n"
        )
    # DependencyError (an AES-encrypted report without the cryptography package) is not a PyPdfError.
    except (OSError, DependencyError, PyPdfError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    facts = payload["facts"]
    total = sum(fact["value"] for fact in facts)
    print(f"allocation {len(facts)} classes, sum {total:.4f} (page_index {args.page_index})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
