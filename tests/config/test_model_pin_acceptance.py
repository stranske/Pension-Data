"""Guardrails for fleet model-pin freshness (issue #1114 acceptance greps)."""

from __future__ import annotations

from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FOUNDATION = _REPO_ROOT / "src" / "pension_data" / "langchain" / "foundation.py"
_SLOTS = _REPO_ROOT / "config" / "llm_slots.json"
_NOT_A_PIN = "model-pin: not-a-pin"


def _lines_lacking_exemption(path: Path, needle: str) -> list[str]:
    return [
        line
        for line in path.read_text(encoding="utf-8").splitlines()
        if needle in line and _NOT_A_PIN not in line
    ]


def test_foundation_has_no_stale_gpt_4o_mini_without_not_a_pin_marker() -> None:
    assert _lines_lacking_exemption(_FOUNDATION, "gpt-4o-mini") == []


def test_llm_slots_has_no_stale_gpt_5_4_without_not_a_pin_marker() -> None:
    assert _lines_lacking_exemption(_SLOTS, "gpt-5.4") == []


def test_llm_slots_has_no_stale_claude_sonnet_5_5_without_not_a_pin_marker() -> None:
    assert _lines_lacking_exemption(_SLOTS, "claude-sonnet-5-5") == []
