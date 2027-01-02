"""Tests for python -m pension_data.interop.allocation_facts."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest
from pypdf import PdfWriter
from pypdf.errors import DependencyError
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from pension_data.interop.allocation_facts import (
    build_allocation_facts,
    main,
    read_allocation_sentence,
)

ROOT = Path(__file__).resolve().parents[2]
PDF = ROOT / "tests" / "fixtures" / "public_corpus" / "okfprs" / "2024-Combined-ACFR-OKFF.pdf"
PAGE_INDEX = 80
ENTITY_REF = "pension:oklahoma_firefighters_pension_and_retirement_system"
AS_OF = "2024-06-30"
VALID_ALLOCATION_SENTENCE = (
    "At year end, the asset allocation of the Plan was comprised as follows: "
    "43.2% domestic equity, 15.0% international equity, 4.2% other equity, "
    "7.3% domestic fixed income, 5.5% global fixed income, 6.3% other fixed income, "
    "9.8% real estate, 8.4% other assets, and 0.3% cash equivalents."
)


def _cli_args(
    out_dir: Path,
    entity_ref: str = ENTITY_REF,
    as_of: str = AS_OF,
    *,
    pdf: Path = PDF,
    page_index: int = PAGE_INDEX,
) -> list[str]:
    return [
        "--pdf",
        str(pdf),
        "--page-index",
        str(page_index),
        "--entity-ref",
        entity_ref,
        "--as-of",
        as_of,
        "--out",
        str(out_dir),
    ]


def _pdf_with_pages(path: Path, pages_lines: list[list[str]]) -> Path:
    """Write a minimal PDF whose pages contain the given lines of text."""
    writer = PdfWriter()
    for lines in pages_lines:
        page = writer.add_blank_page(width=612, height=792)
        font = DictionaryObject(
            {
                NameObject("/Type"): NameObject("/Font"),
                NameObject("/Subtype"): NameObject("/Type1"),
                NameObject("/BaseFont"): NameObject("/Helvetica"),
            }
        )
        page[NameObject("/Resources")] = DictionaryObject(
            {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})}
        )
        commands = ["BT", "/F1 10 Tf", "50 750 Td", "14 TL"]
        for index, line in enumerate(lines):
            escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            commands.append(f"({escaped}) Tj" if index == 0 else f"T* ({escaped}) Tj")
        commands.append("ET")
        stream = DecodedStreamObject()
        stream.set_data("\n".join(commands).encode("ascii"))
        page[NameObject("/Contents")] = stream
    buffer = io.BytesIO()
    writer.write(buffer)
    path.write_bytes(buffer.getvalue())
    return path


def test_okfprs_2024_allocation_reads_nine_printed_classes() -> None:
    assert read_allocation_sentence(PDF, PAGE_INDEX) == [
        ("domestic equity", 43.2),
        ("international equity", 15.0),
        ("other equity", 4.2),
        ("domestic fixed income", 7.3),
        ("global fixed income", 5.5),
        ("other fixed income", 6.3),
        ("real estate", 9.8),
        ("other assets", 8.4),
        ("cash equivalents", 0.3),
    ]

    facts = build_allocation_facts(PDF, PAGE_INDEX, entity_ref=ENTITY_REF, as_of=AS_OF)["facts"]
    assert [(fact["ontology_key"], fact["value"], fact["value_text"]) for fact in facts] == [
        (
            "alloc.equity_weight",
            0.624,
            "43.2% domestic equity + 15.0% international equity + 4.2% other equity",
        ),
        (
            "alloc.fixed_income_weight",
            0.191,
            "7.3% domestic fixed income + 5.5% global fixed income + 6.3% other fixed income",
        ),
        ("alloc.real_estate_weight", 0.098, "9.8% real estate"),
        ("alloc.alternatives_weight", 0.084, "8.4% other assets"),
        ("alloc.cash_weight", 0.003, "0.3% cash equivalents"),
    ]
    assert [fact["as_reported_value"] for fact in facts] == [62.4, 19.1, 9.8, 8.4, 0.3]
    for fact in facts:
        assert fact["entity_ref"] == ENTITY_REF
        assert fact["as_of"] == AS_OF
        assert fact["evidence"]["locator"]["page"] == PAGE_INDEX
        assert fact["evidence"]["excerpt"].startswith("At year end, the asset allocation")
        assert fact["evidence"]["excerpt"].endswith("and 0.3% cash equivalents.")
        assert fact["provenance"]["mirror"]["page_anchor"] == "#page=81"


def test_allocation_facts_validate_against_the_synced_contract(tmp_path: Path) -> None:
    assert main(_cli_args(tmp_path)) == 0
    completed = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "validate_run_contract.py"),
            "--fact-set",
            str(tmp_path / "facts.json"),
            "--dictionary",
            str(ROOT / "docs" / "contracts" / "dictionary" / "terms.json"),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr


def test_cli_prints_summary_and_is_byte_stable(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    outputs: list[bytes] = []
    for name in ("first", "second"):
        assert main(_cli_args(tmp_path / name)) == 0
        assert capsys.readouterr().out == "allocation 5 classes, sum 1.0000 (page_index 80)\n"
        outputs.append((tmp_path / name / "facts.json").read_bytes())
    assert outputs[0] == outputs[1]


@pytest.mark.parametrize(
    ("page_text", "message"),
    [
        ("No allocation here.", "does not contain"),
        ("60.0% domestic equity, and 40.0% timber.", "timber"),
        ("60.0% domestic equity, and 30.0% real estate.", "sum to 90.0"),
    ],
)
def test_unreadable_allocation_is_refused(
    monkeypatch: pytest.MonkeyPatch, page_text: str, message: str
) -> None:
    prefix = "" if message == "does not contain" else "The asset allocation of the Plan was "
    text = f"{prefix}comprised as follows: {page_text}"
    monkeypatch.setattr("pypdf.PageObject.extract_text", lambda _self: text)
    with pytest.raises(ValueError, match=message):
        read_allocation_sentence(PDF, PAGE_INDEX)


@pytest.mark.parametrize(
    "entity_ref", ["", "okfprs", "Oklahoma Firefighters", "pension:", "manager:okfprs"]
)
def test_cli_refuses_an_entity_ref_the_contract_rejects(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], entity_ref: str
) -> None:
    assert main(_cli_args(tmp_path, entity_ref)) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "entity_ref must match" in captured.err
    assert not (tmp_path / "facts.json").exists()


def test_cli_reports_a_report_pypdf_cannot_decrypt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def _needs_cryptography(_stream: object) -> None:
        raise DependencyError("cryptography>=3.1 is required for AES algorithm")

    monkeypatch.setattr("pension_data.interop.allocation_facts.PdfReader", _needs_cryptography)
    assert main(_cli_args(tmp_path)) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "cryptography>=3.1 is required for AES algorithm\n"


@pytest.mark.parametrize(
    ("entity_ref", "as_of", "expected_error"),
    [
        (
            "pension:other_plan",
            "2025-06-30",
            "does not match report plan",
        ),
        (
            "pension:other_plan",
            AS_OF,
            "does not match report plan",
        ),
        (
            "pension:oklahoma",
            AS_OF,
            "does not match report plan",
        ),
        (
            "pension:mariner",
            AS_OF,
            "does not match report plan",
        ),
        (
            ENTITY_REF,
            "2025-06-30",
            "does not match report date '2024-06-30'",
        ),
        (
            ENTITY_REF,
            "2023-06-30",
            "does not match report date '2024-06-30'",
        ),
        (
            ENTITY_REF,
            "2024-11-19",
            "does not match report date '2024-06-30'",
        ),
    ],
)
def test_refuses_mismatched_plan_or_date_on_committed_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    entity_ref: str,
    as_of: str,
    expected_error: str,
) -> None:
    with pytest.raises(ValueError, match=expected_error):
        build_allocation_facts(PDF, PAGE_INDEX, entity_ref=entity_ref, as_of=as_of)

    assert main(_cli_args(tmp_path, entity_ref=entity_ref, as_of=as_of)) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert expected_error in captured.err
    assert not (tmp_path / "facts.json").exists()


def test_refuses_absent_or_ambiguous_plan_attribution(tmp_path: Path) -> None:
    absent_pdf = _pdf_with_pages(
        tmp_path / "absent_plan.pdf",
        [
            ["2024", "Annual Comprehensive Financial Report"],
            [
                "For the fiscal year ending June 30, 2024, performance was positive.",
                VALID_ALLOCATION_SENTENCE,
            ],
        ],
    )
    with pytest.raises(ValueError, match="no identifiable pension plan title"):
        build_allocation_facts(absent_pdf, 1, entity_ref=ENTITY_REF, as_of=AS_OF)

    conflicting_pdf = _pdf_with_pages(
        tmp_path / "conflicting_plan.pdf",
        [
            ["Oklahoma Firefighters Pension and Retirement System", "2024"],
            [
                "Texas Municipal Retirement System",
                "For the fiscal year ending June 30, 2024, performance was positive.",
                VALID_ALLOCATION_SENTENCE,
            ],
        ],
    )
    with pytest.raises(ValueError, match="ambiguous pension plan titles"):
        build_allocation_facts(conflicting_pdf, 1, entity_ref=ENTITY_REF, as_of=AS_OF)


def test_refuses_absent_or_ambiguous_reporting_date(tmp_path: Path) -> None:
    absent_date_pdf = _pdf_with_pages(
        tmp_path / "absent_date.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "November 19, 2024",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="states no reporting date"):
        build_allocation_facts(absent_date_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    comparative_date_pdf = _pdf_with_pages(
        tmp_path / "comparative_date.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "For the fiscal years ended June 30, 2024 and 2023, total assets grew.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="ambiguous reporting dates"):
        build_allocation_facts(comparative_date_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    conflicting_date_pdf = _pdf_with_pages(
        tmp_path / "conflicting_date.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "For the fiscal year ending June 30, 2024, total assets grew.",
                "Values are also reviewed as of June 30, 2023.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="ambiguous reporting dates"):
        build_allocation_facts(conflicting_date_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    comparative_as_of_pdf = _pdf_with_pages(
        tmp_path / "comparative_as_of.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "As of June 30, 2024, and June 30, 2023, total assets grew.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="ambiguous reporting dates"):
        build_allocation_facts(comparative_as_of_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    multi_year_pdf = _pdf_with_pages(
        tmp_path / "multi_year.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "For the years ended June 30, 2024, 2023, and 2022, total assets grew.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="ambiguous reporting dates"):
        build_allocation_facts(multi_year_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    comparative_iso_pdf = _pdf_with_pages(
        tmp_path / "comparative_iso.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "As of 2024-06-30 and 2023-06-30, total assets grew.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="ambiguous reporting dates"):
        build_allocation_facts(comparative_iso_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    invalid_date_pdf = _pdf_with_pages(
        tmp_path / "invalid_date.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "As of February 30, 2024, total assets grew.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="invalid reporting date"):
        build_allocation_facts(invalid_date_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)

    invalid_iso_date_pdf = _pdf_with_pages(
        tmp_path / "invalid_iso_date.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "As of 2024-02-30, total assets grew.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    with pytest.raises(ValueError, match="invalid reporting date"):
        build_allocation_facts(invalid_iso_date_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)


@pytest.mark.parametrize(
    "date_heading",
    [
        "For the fiscal years ended June 30, 2024, June 30, 2023",
        "For the fiscal years ended 2024-06-30, 2023-06-30",
        "For the fiscal years ended June 30, 2024, 2023-06-30",
        "For the fiscal years ended 2024-06-30, June 30, 2023",
        "As of June 30, 2024 and 2023-06-30",
        "As of 2024-06-30 and June 30, 2023",
    ],
)
def test_cli_refuses_multiple_reporting_dates_in_one_heading(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], date_heading: str
) -> None:
    pdf = _pdf_with_pages(
        tmp_path / "comparative.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                date_heading,
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )

    assert main(_cli_args(tmp_path, pdf=pdf, page_index=0)) == 2
    assert "ambiguous reporting dates (2023-06-30, 2024-06-30)" in capsys.readouterr().err
    assert not (tmp_path / "facts.json").exists()


@pytest.mark.parametrize(
    "date_text",
    [
        "As of June 30, 2024, portfolio compliance was verified.",
        "As of 2024-06-30 and June 30, 2024, portfolio compliance was verified.",
    ],
)
def test_accepts_unambiguous_cover_plan_and_as_of_date(tmp_path: Path, date_text: str) -> None:
    synthetic_pdf = _pdf_with_pages(
        tmp_path / "synthetic_ok.pdf",
        [
            ["Oklahoma Firefighters Pension and Retirement System", "2024"],
            [
                date_text,
                VALID_ALLOCATION_SENTENCE,
            ],
        ],
    )
    payload = build_allocation_facts(synthetic_pdf, 1, entity_ref=ENTITY_REF, as_of=AS_OF)
    assert len(payload["facts"]) == 5
    assert all(
        fact["entity_ref"] == ENTITY_REF and fact["as_of"] == AS_OF for fact in payload["facts"]
    )


def test_accepts_unambiguous_iso_reporting_date(tmp_path: Path) -> None:
    iso_pdf = _pdf_with_pages(
        tmp_path / "synthetic_iso_ok.pdf",
        [
            [
                "Oklahoma Firefighters Pension and Retirement System",
                "As of 2024-06-30, portfolio compliance was verified.",
                VALID_ALLOCATION_SENTENCE,
            ]
        ],
    )
    iso_payload = build_allocation_facts(iso_pdf, 0, entity_ref=ENTITY_REF, as_of=AS_OF)
    assert len(iso_payload["facts"]) == 5
    assert all(fact["as_of"] == AS_OF for fact in iso_payload["facts"])
    with pytest.raises(ValueError, match="does not match report date '2024-06-30'"):
        build_allocation_facts(iso_pdf, 0, entity_ref=ENTITY_REF, as_of="2025-06-30")


def test_partial_write_failure_preserves_existing_facts_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    facts_path = out_dir / "facts.json"
    original_content = json.dumps({"schema_version": "fact-set/v1", "facts": []}) + "\n"
    facts_path.write_text(original_content, encoding="utf-8", newline="\n")

    real_named_temporary_file = tempfile.NamedTemporaryFile
    real_path_open = Path.open

    class _PartialWriteFile:
        def __init__(self, wrapped: Any) -> None:
            self._wrapped = wrapped
            self.name = getattr(wrapped, "name", "")

        def __enter__(self) -> _PartialWriteFile:
            self._wrapped.__enter__()
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
            return bool(self._wrapped.__exit__(exc_type, exc, tb))

        def write(self, data: str) -> int:
            self._wrapped.write(data[:16])
            self._wrapped.flush()
            raise OSError("simulated disk full after partial write")

        def flush(self) -> None:
            self._wrapped.flush()

        def fileno(self) -> int:
            return int(self._wrapped.fileno())

    def _failing_named_temporary_file(*args: Any, **kwargs: Any) -> _PartialWriteFile:
        return _PartialWriteFile(real_named_temporary_file(*args, **kwargs))

    def _failing_path_open(self: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        handle = real_path_open(self, mode, *args, **kwargs)
        if self == facts_path and "w" in mode:
            return _PartialWriteFile(handle)
        return handle

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", _failing_named_temporary_file)
    monkeypatch.setattr(Path, "open", _failing_path_open)

    exit_code = main(_cli_args(out_dir))
    captured = capsys.readouterr()

    assert exit_code == 2
    assert captured.out == ""
    assert "simulated disk full after partial write" in captured.err
    assert facts_path.read_text(encoding="utf-8") == original_content
    assert list(out_dir.iterdir()) == [facts_path]


def test_replace_failure_preserves_existing_facts_json_and_cleans_temp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    facts_path = out_dir / "facts.json"
    original_content = json.dumps({"schema_version": "fact-set/v1", "facts": []}) + "\n"
    facts_path.write_text(original_content, encoding="utf-8", newline="\n")

    def _failing_replace(_src: Any, _dst: Any) -> None:
        raise OSError("simulated atomic replace failure")

    monkeypatch.setattr(os, "replace", _failing_replace)

    exit_code = main(_cli_args(out_dir))
    captured = capsys.readouterr()

    assert exit_code == 2
    assert captured.out == ""
    assert "simulated atomic replace failure" in captured.err
    assert facts_path.read_text(encoding="utf-8") == original_content
    assert list(out_dir.iterdir()) == [facts_path]
