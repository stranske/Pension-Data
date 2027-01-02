"""Write a report's stated year-end asset allocation as dictionary facts with page evidence."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import sys
import tempfile
from datetime import date
from io import BytesIO
from pathlib import Path
from typing import Any

from pypdf import PdfReader
from pypdf.errors import DependencyError, PyPdfError

from pension_data.interop.identity_normalize import canonical_id, normalize_name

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

_MONTHS: dict[str, int] = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}
_MONTH_PATTERN = "|".join(_MONTHS)
_MONTH_DAY_YEAR = rf"(?P<month>{_MONTH_PATTERN})\s+(?P<day>\d{{1,2}}),\s*(?P<year>\d{{4}})\b"
_REPORT_DATE_LEAD = (
    r"\b(?:(?:for\s+the\s+)?fiscal\s+years?\s+(?:ending|ended)"
    r"|for\s+the\s+years?\s+(?:ending|ended)"
    r"|as\s+of)\s+"
)
_FULL_TEXT_DATE = rf"(?:{_MONTH_PATTERN})\s+\d{{1,2}},\s*\d{{4}}\b"
_COMP_TEXT_ITEM = rf"(?:{_FULL_TEXT_DATE}|(?:19|20)\d{{2}}\b)"
# A bare year can inherit month and day in a list joined by "and". Comma-only
# lists need complete dates to avoid treating numbers in the next clause as dates.
_TEXT_REPORT_DATE = re.compile(
    rf"{_REPORT_DATE_LEAD}{_MONTH_DAY_YEAR}"
    rf"(?P<tail>(?:,\s*{_COMP_TEXT_ITEM})*,?\s+and\s+{_COMP_TEXT_ITEM}|(?:,\s*{_FULL_TEXT_DATE})*)",
    re.IGNORECASE,
)
_TEXT_DATE_TAIL_PART = re.compile(
    rf"(?:(?P<month>{_MONTH_PATTERN})\s+(?P<day>\d{{1,2}}),\s*)?(?P<year>\d{{4}})\b",
    re.IGNORECASE,
)
_ISO_DATE = r"\d{4}-\d{2}-\d{2}\b"
_ISO_REPORT_DATE = re.compile(
    rf"{_REPORT_DATE_LEAD}(?P<iso>{_ISO_DATE})"
    rf"(?P<tail>(?:,\s*{_ISO_DATE})*(?:,?\s+and\s+{_ISO_DATE})?)",
    re.IGNORECASE,
)
_ISO_DATE_PART = re.compile(_ISO_DATE)

# Standalone heading lines naming a pension plan (excluding prose sentences and section titles).
_PLAN_TITLE_LINE = re.compile(
    r"^(?:[A-Z][A-Za-z0-9'\u2019&/-]*"
    r"(?:\s+(?:of|and|for|the|in|&|[A-Z][A-Za-z0-9'\u2019&/-]*))*)$"
)
_PENSION_TITLE_KEYWORD = re.compile(r"\b(?:pension|retirement)\b", re.IGNORECASE)
_PLAN_ENTITY_KIND = re.compile(r"\b(?:system|plan|fund|association|trust)\b", re.IGNORECASE)
_NON_PLAN_TITLE_WORDS = re.compile(
    r"\b(?:board|trustees|report|statement|schedule|section|notes|department|"
    r"history|summary|actuarial|investment|financial|comprehensive|audit|auditors)\b",
    re.IGNORECASE,
)
_SENTENCE_PUNCTUATION = re.compile(r"[.;:?!]")
_MAX_HEADER_WORDS = 12


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _extract_sentence(raw_page_text: str, page_index: int) -> tuple[str, list[str]]:
    """Return the whole allocation sentence and its printed `<number>% <label>` parts."""
    text = " ".join(raw_page_text.split())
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


def _read_sentence(pdf_bytes: bytes, page_index: int) -> tuple[str, list[str]]:
    """Return the whole allocation sentence and its printed `<number>% <label>` parts."""
    pages = PdfReader(BytesIO(pdf_bytes)).pages
    if not 0 <= page_index < len(pages):
        raise ValueError(f"page_index {page_index} is outside the report's {len(pages)} pages")
    return _extract_sentence(pages[page_index].extract_text() or "", page_index)


def _extract_plan_refs(raw_page_text: str) -> set[str]:
    """Return canonical pension entity_refs from standalone plan title headings on one page."""
    refs: set[str] = set()
    for raw_line in raw_page_text.splitlines():
        line = " ".join(raw_line.split())
        if not line:
            continue
        if _SENTENCE_PUNCTUATION.search(line) or len(line.split()) > _MAX_HEADER_WORDS:
            break
        if line.endswith(("'s", "\u2019s")):
            continue
        if (
            _PLAN_TITLE_LINE.fullmatch(line)
            and _PENSION_TITLE_KEYWORD.search(line)
            and _PLAN_ENTITY_KIND.search(line)
            and not _NON_PLAN_TITLE_WORDS.search(line)
        ):
            refs.add(canonical_id("pension", normalize_name(line)))
    return refs


def _verify_report_entity_ref(
    cover_text: str | None, page_text: str, page_index: int, entity_ref: str
) -> None:
    """Verify the supplied entity_ref against the report's cover and allocation page headings."""
    plan_refs = _extract_plan_refs(page_text)
    if cover_text is not None:
        plan_refs |= _extract_plan_refs(cover_text)
    if not plan_refs:
        raise ValueError(
            f"cannot verify entity_ref {entity_ref!r}: "
            f"report states no identifiable pension plan title on cover or page_index {page_index}"
        )
    if len(plan_refs) > 1:
        found = ", ".join(sorted(plan_refs))
        raise ValueError(
            f"cannot verify entity_ref {entity_ref!r}: "
            f"report states ambiguous pension plan titles ({found})"
        )
    (report_entity_ref,) = tuple(plan_refs)
    if entity_ref != report_entity_ref:
        raise ValueError(
            f"entity_ref {entity_ref!r} does not match report plan {report_entity_ref!r}"
        )


def _iso_from_month_day_year(month_name: str, day_str: str, year_str: str, page_index: int) -> str:
    try:
        return date(int(year_str), _MONTHS[month_name.lower()], int(day_str)).isoformat()
    except ValueError as exc:
        raise ValueError(
            f"invalid reporting date {month_name} {day_str}, {year_str} on page_index {page_index}"
        ) from exc


def _extract_reporting_dates(raw_page_text: str, page_index: int) -> set[str]:
    """Return distinct ISO reporting dates stated on the allocation page."""
    text = " ".join(raw_page_text.split())
    dates: set[str] = set()
    for match in _TEXT_REPORT_DATE.finditer(text):
        month, day = match["month"], match["day"]
        dates.add(_iso_from_month_day_year(month, day, match["year"], page_index))
        for tail_match in _TEXT_DATE_TAIL_PART.finditer(match["tail"] or ""):
            dates.add(
                _iso_from_month_day_year(
                    tail_match["month"] or month,
                    tail_match["day"] or day,
                    tail_match["year"],
                    page_index,
                )
            )
    for match in _ISO_REPORT_DATE.finditer(text):
        raw_isos = [match["iso"], *_ISO_DATE_PART.findall(match["tail"] or "")]
        for raw_iso in raw_isos:
            try:
                dates.add(date.fromisoformat(raw_iso).isoformat())
            except ValueError as exc:
                raise ValueError(
                    f"invalid reporting date {raw_iso!r} on page_index {page_index}"
                ) from exc
    return dates


def _verify_report_as_of(page_text: str, page_index: int, as_of: str) -> None:
    """Verify the supplied as_of date against the reporting date stated on the allocation page."""
    dates = _extract_reporting_dates(page_text, page_index)
    if not dates:
        raise ValueError(
            f"cannot verify as_of {as_of!r}: page_index {page_index} states no reporting date"
        )
    if len(dates) > 1:
        found = ", ".join(sorted(dates))
        raise ValueError(
            f"cannot verify as_of {as_of!r}: "
            f"page_index {page_index} states ambiguous reporting dates ({found})"
        )
    (report_as_of,) = tuple(dates)
    if as_of != report_as_of:
        raise ValueError(
            f"as_of {as_of!r} does not match report date {report_as_of!r} on page_index {page_index}"
        )


def _write_json_atomic(out_path: Path, payload: dict[str, Any]) -> None:
    """Write JSON atomically via a same-directory temporary file and os.replace."""
    content = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=out_path.parent,
            prefix=f".{out_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, out_path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                tmp_path.unlink()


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
    pages = PdfReader(BytesIO(pdf_bytes)).pages
    if not 0 <= page_index < len(pages):
        raise ValueError(f"page_index {page_index} is outside the report's {len(pages)} pages")
    page_text = pages[page_index].extract_text() or ""
    cover_text = (pages[0].extract_text() or "") if page_index != 0 else None
    sentence, parts = _extract_sentence(page_text, page_index)
    _verify_report_entity_ref(cover_text, page_text, page_index, entity_ref)
    _verify_report_as_of(page_text, page_index, as_of)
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
        _write_json_atomic(args.out / "facts.json", payload)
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
