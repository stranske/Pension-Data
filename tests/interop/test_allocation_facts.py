"""Tests for python -m pension_data.interop.allocation_facts."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from pypdf.errors import DependencyError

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


def _cli_args(out_dir: Path, entity_ref: str = ENTITY_REF) -> list[str]:
    return [
        "--pdf",
        str(PDF),
        "--page-index",
        str(PAGE_INDEX),
        "--entity-ref",
        entity_ref,
        "--as-of",
        AS_OF,
        "--out",
        str(out_dir),
    ]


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
