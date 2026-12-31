"""Exercise scripts/web/build_quant_workspace.py in-process.

Integration tests already spawn this script as a subprocess, which never imports the module
under coverage and does not observe ``main()``'s failure exit path directly. The except branch
that maps producer ``ValueError``s to exit code 1 must be checked for ambiguous pilot flow rows,
including disclosed mixed with undisclosed rows and duplicate undisclosed rows.

deliberate-break: in ``workspace_producer.py``, move the ``len(flow_rows) > 1`` guard to after
the disclosure loop as ``len(flows) > 1``; ``mixed-disclosed-first`` cases here and in
``test_invalid_input_never_replaces_previous_artifact`` must fail until reverted.
"""

# deliberate-break: test=tests/web/test_build_quant_workspace_cli.py::test_ambiguous_pilot_flow_rows_exit_nonzero_and_preserve_output[mixed-disclosed-first] test-file=tests/web/test_build_quant_workspace_cli.py break-file=src/pension_data/quant/workspace_producer.py

from __future__ import annotations

import copy
import importlib.util
import json
import shutil
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from pension_data.quant.workspace_producer import build_quant_workspace, write_quant_workspace

_REPO_ROOT = Path(__file__).resolve().parents[2]
_CLI = _REPO_ROOT / "scripts" / "web" / "build_quant_workspace.py"
_COMPLETED_PILOT_FLOWS = (
    Path(__file__).resolve().parents[1] / "quant" / "fixtures" / "completed_pilot_run_with_flows"
)
_FLOW_REL = Path("document_orchestration/quant-fixture/financial_flow_rows.json")


def _load_cli_module():
    spec = importlib.util.spec_from_file_location("build_quant_workspace_cli", _CLI)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _undisclosed_row(template: dict) -> dict:
    return {
        **copy.deepcopy(template),
        "employer_contributions_usd": None,
        "employee_contributions_usd": None,
        "benefit_payments_usd": None,
        "refunds_usd": None,
        "evidence_refs": [],
    }


def _mutate_flow_rows(mutator: Callable[[list[dict]], None]) -> Callable[[Path], None]:
    def apply(run_dir: Path) -> None:
        flow_path = run_dir / _FLOW_REL
        rows = json.loads(flow_path.read_text(encoding="utf-8"))
        mutator(rows)
        flow_path.write_text(json.dumps(rows), encoding="utf-8")

    return apply


@pytest.mark.parametrize(
    ("case_id", "mutate"),
    [
        (
            "duplicate-disclosed",
            _mutate_flow_rows(lambda rows: rows.append(copy.deepcopy(rows[0]))),
        ),
        (
            "mixed-disclosed-first",
            _mutate_flow_rows(lambda rows: rows.append(_undisclosed_row(rows[0]))),
        ),
        (
            "mixed-undisclosed-first",
            _mutate_flow_rows(lambda rows: rows.insert(0, _undisclosed_row(rows[0]))),
        ),
        (
            "two-undisclosed",
            _mutate_flow_rows(
                lambda rows: rows.__setitem__(
                    slice(None),
                    [_undisclosed_row(rows[0]), _undisclosed_row(rows[0])],
                )
            ),
        ),
    ],
    ids=[
        "duplicate-disclosed",
        "mixed-disclosed-first",
        "mixed-undisclosed-first",
        "two-undisclosed",
    ],
)
def test_ambiguous_pilot_flow_rows_exit_nonzero_and_preserve_output(
    tmp_path: Path, case_id: str, mutate: Callable[[Path], None], capsys: pytest.CaptureFixture[str]
) -> None:
    del case_id  # ids-only label for deliberate-break targeting
    run_dir = tmp_path / "completed_pilot_run_with_flows"
    shutil.copytree(_COMPLETED_PILOT_FLOWS, run_dir)
    out = tmp_path / "quant-workspace.generated.json"
    write_quant_workspace(out, build_quant_workspace(run_dir))
    before = out.read_bytes()

    mutate(run_dir)
    cli = _load_cli_module()
    exit_code = cli.main(["--pilot-run-dir", str(run_dir), "--out", str(out)])
    captured = capsys.readouterr()

    assert exit_code == 1
    assert "quant producer failed:" in captured.err
    assert "multiple cash-flow rows" in captured.err
    assert out.read_bytes() == before
