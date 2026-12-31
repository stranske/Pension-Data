"""Tests for the static web workspace data-origin contract."""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest

from pension_data.export.workspace_bundle import build_workspace_bundle
from pension_data.sources.schema import SOURCE_AUTHORITY_TIERS, SourceAuthorityTier

ROOT = Path(__file__).resolve().parents[2]
WEB_DIR = ROOT / "apps" / "web"
SMOKE_PATH = ROOT / "scripts" / "web" / "smoke_test.py"

spec = importlib.util.spec_from_file_location("web_smoke_test", SMOKE_PATH)
assert spec is not None and spec.loader is not None
web_smoke_test = importlib.util.module_from_spec(spec)
spec.loader.exec_module(web_smoke_test)

SERVE_PATH = ROOT / "scripts" / "web" / "serve_local.py"
_serve_spec = importlib.util.spec_from_file_location("web_serve_local", SERVE_PATH)
assert _serve_spec is not None and _serve_spec.loader is not None
web_serve_local = importlib.util.module_from_spec(_serve_spec)
_serve_spec.loader.exec_module(web_serve_local)

BUILD_PATH = ROOT / "scripts" / "web" / "build_workspace_bundle.py"
_build_spec = importlib.util.spec_from_file_location("web_build_workspace_bundle", BUILD_PATH)
assert _build_spec is not None and _build_spec.loader is not None
web_build_workspace_bundle = importlib.util.module_from_spec(_build_spec)
_build_spec.loader.exec_module(web_build_workspace_bundle)

ADAPTER_PATH = ROOT / "scripts" / "web" / "findings_workspace_adapter.py"
_adapter_spec = importlib.util.spec_from_file_location("findings_workspace_adapter", ADAPTER_PATH)
assert _adapter_spec is not None and _adapter_spec.loader is not None
findings_workspace_adapter = importlib.util.module_from_spec(_adapter_spec)
_adapter_spec.loader.exec_module(findings_workspace_adapter)


def _bundle(*, version: str, data_origin: str = "generated") -> dict[str, object]:
    return {
        "contractVersion": version,
        "data_origin": data_origin,
        "datasets": [{"name": "core", "rows": []}],
    }


def _runtime_version() -> str:
    return str(web_smoke_test._load_runtime_contract()["version"])


def test_smoke_and_serve_agree_on_a_good_bundle() -> None:
    # #639: a known-good bundle is accepted by BOTH consumers.
    good = _bundle(version=_runtime_version())
    assert (
        web_smoke_test._assert_workspace_bundle(good, path_label="good", reject_fixture=False)
        == "generated"
    )
    web_serve_local._assert_workspace_bundle(
        good, path_label="good", allow_fixture_demo=True
    )  # does not raise


def test_smoke_and_serve_agree_on_contract_version_mismatch() -> None:
    # #639: the divergence that let serve_local serve a bundle smoke rejected.
    bad = _bundle(version="9.9.9-mismatch")
    with pytest.raises(ValueError, match="does not match runtime contract"):
        web_smoke_test._assert_workspace_bundle(bad, path_label="bad", reject_fixture=False)
    with pytest.raises(ValueError, match="does not match runtime contract"):
        web_serve_local._assert_workspace_bundle(bad, path_label="bad", allow_fixture_demo=True)


def test_all_three_consumers_share_one_rule_owner() -> None:
    # #639 AC3: smoke_test, serve_local, and build_workspace_bundle must call the one
    # canonical validator rather than keeping parallel contract logic of their own.
    canonical = web_smoke_test.validate_workspace_bundle
    assert web_serve_local.validate_workspace_bundle is canonical
    assert web_build_workspace_bundle.validate_workspace_bundle is canonical
    assert canonical.__module__ == "workspace_contract"


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("escalation_required", "true", "escalation_required"),
        ("actionable_flags", "manual_review_needed", "actionable_flags"),
        ("actionable_flags", [""], "actionable_flags"),
        ("source_authority_tier", "unverified-blog", "source_authority_tier"),
        ("source_authority_status", "unknown", "source_authority_status"),
        ("source_authority_status", "inferred", "source_authority_status"),
        ("source_authority_tier", None, "source_authority_status"),
    ],
)
def test_runtime_consumers_reject_invalid_review_context(
    field: str, value: object, message: str
) -> None:
    payload = build_workspace_bundle(
        [
            {
                "metric_name": "funded_ratio",
                "normalized_value": 0.81,
                "source_document_id": "annual-report",
            }
        ],
        run_id="run-review",
        last_updated="2024-06-30",
        review_context={
            "actionable_flags": ["manual_review_needed"],
            "escalation_required": True,
            "source_authority_status": "declared",
            "source_authority_tier": "official",
        },
    )
    payload["datasets"][0]["rows"][0]["review_context"][field] = value
    for consumer in (web_smoke_test, web_serve_local, web_build_workspace_bundle):
        with pytest.raises(ValueError, match=message):
            consumer.validate_workspace_bundle(
                payload, path_label="invalid context", accepted_origins={"generated"}
            )


def test_builder_rejects_a_contract_version_mismatched_bundle() -> None:
    # #639 AC5: the builder rejects the same known-bad bundle its peers reject, using
    # the contract it stamps bundles from.
    contract = web_build_workspace_bundle.load_runtime_contract(
        web_build_workspace_bundle.CONTRACT_PATH
    )
    accepted = web_build_workspace_bundle.allowed_data_origins(contract) - {"fixture"}
    with pytest.raises(ValueError, match="does not match runtime contract"):
        web_build_workspace_bundle.validate_workspace_bundle(
            _bundle(version="9.9.9-mismatch"),
            path_label="bad",
            accepted_origins=accepted,
            contract=contract,
        )


def test_builder_rejects_fixture_origin_even_when_contract_allows_it() -> None:
    # #639: builder output must be generated data; fixture is only valid for the
    # checked-in demo path, not for the generated-bundle producer.
    contract = web_build_workspace_bundle.load_runtime_contract(
        web_build_workspace_bundle.CONTRACT_PATH
    )
    accepted = web_build_workspace_bundle.allowed_data_origins(contract) - {"fixture"}
    with pytest.raises(ValueError, match="requires data_origin of generated, live"):
        web_build_workspace_bundle.validate_workspace_bundle(
            _bundle(version=str(contract["version"]), data_origin="fixture"),
            path_label="generated workspace bundle",
            accepted_origins=accepted,
            contract=contract,
        )


def _copy_web_fixture(tmp_path: Path) -> Path:
    target = tmp_path / "web"
    for relative in web_smoke_test.REQUIRED_LOCAL_FILES:
        source = WEB_DIR / relative
        destination = target / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(source.read_bytes())
    return target


def _write_runtime_config(base_dir: Path) -> None:
    runtime_path = base_dir / "config" / "runtime.json"
    runtime_path.write_text(
        json.dumps(
            {
                "environment": "runtime-test",
                "apiBaseUrl": "https://api.example.test",
                "artifactBaseUrl": "https://artifacts.example.test",
            }
        ),
        encoding="utf-8",
    )


def test_packaged_workspace_declares_fixture_origin() -> None:
    contract = json.loads((ROOT / "apps" / "contracts" / "runtime-contract.json").read_text())
    workspace = json.loads((WEB_DIR / "data" / "workspace.json").read_text())

    assert "data_origin" in contract["workspaceBundle"]["requiredTopLevelFields"]
    assert contract["workspaceBundle"]["dataOrigins"] == ["fixture", "generated", "live"]
    assert workspace["data_origin"] == "fixture"


def test_runtime_contract_requires_data_origin_top_level_field(tmp_path: Path) -> None:
    contract_path = tmp_path / "runtime-contract.json"
    contract = json.loads((ROOT / "apps" / "contracts" / "runtime-contract.json").read_text())
    contract["workspaceBundle"]["requiredTopLevelFields"] = ["contractVersion", "datasets"]
    contract_path.write_text(json.dumps(contract), encoding="utf-8")

    original_contract_path = web_smoke_test.CONTRACT_PATH
    try:
        web_smoke_test.CONTRACT_PATH = contract_path
        with pytest.raises(ValueError, match="missing required workspace fields: data_origin"):
            web_smoke_test._load_runtime_contract()
    finally:
        web_smoke_test.CONTRACT_PATH = original_contract_path


def test_local_smoke_accepts_checked_in_fixture_bundle() -> None:
    web_smoke_test._smoke_local(WEB_DIR, require_runtime=False)


def test_runtime_required_smoke_rejects_fixture_bundle(tmp_path: Path) -> None:
    base_dir = _copy_web_fixture(tmp_path)
    _write_runtime_config(base_dir)

    with pytest.raises(
        ValueError,
        match=r"fixture workspace bundle is not allowed for runtime smoke: .*data/workspace\.json",
    ):
        web_smoke_test._smoke_local(base_dir, require_runtime=True)


def test_remote_expect_runtime_rejects_fixture_bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture_workspace = json.loads(
        (WEB_DIR / "data" / "workspace.json").read_text(encoding="utf-8")
    )

    def fake_fetch_text(url: str, *, headers: dict[str, str] | None = None) -> str:
        del headers
        if url.endswith("/"):
            return (
                "<html><body>Cloudflare Web Workspace Foundation"
                '<span data-testid="environment-badge"></span>'
                '<span data-testid="data-origin-badge"></span></body></html>'
            )
        if url.endswith("config/default.json"):
            return json.dumps(
                {
                    "environment": "prod",
                    "apiBaseUrl": "https://api.example.test",
                    "artifactBaseUrl": "https://artifacts.example.test",
                }
            )
        if url.endswith("manifest.webmanifest"):
            return json.dumps({"name": "Pension Data", "start_url": "/"})
        if (
            url.endswith("sw.js")
            or url.endswith("app.js")
            or url.endswith("icons/pension-data-mark-192.png")
            or url.endswith("icons/pension-data-mark-512.png")
        ):
            return "ok"
        if url.endswith("data/workspace.json"):
            return json.dumps(fixture_workspace)
        raise AssertionError(f"unexpected url: {url}")

    monkeypatch.setattr(web_smoke_test, "_fetch_text", fake_fetch_text)

    with pytest.raises(ValueError, match="fixture workspace bundle is not allowed"):
        web_smoke_test._smoke_url("https://example.test", expect_runtime=True, headers=None)


def test_remote_public_deploy_rejects_live_bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    live_workspace = json.loads((WEB_DIR / "data" / "workspace.json").read_text(encoding="utf-8"))
    live_workspace["data_origin"] = "live"

    def fake_fetch_text(url: str, *, headers: dict[str, str] | None = None) -> str:
        del headers
        if url.endswith("/"):
            return (
                "<html><body>Cloudflare Web Workspace Foundation"
                '<span data-testid="environment-badge"></span>'
                '<span data-testid="data-origin-badge"></span></body></html>'
            )
        if url.endswith("config/default.json"):
            return json.dumps(
                {
                    "environment": "prod",
                    "apiBaseUrl": "https://api.example.test",
                    "artifactBaseUrl": "https://artifacts.example.test",
                }
            )
        if url.endswith("manifest.webmanifest"):
            return json.dumps({"name": "Pension Data", "start_url": "/"})
        if (
            url.endswith("sw.js")
            or url.endswith("app.js")
            or url.endswith("icons/pension-data-mark-192.png")
            or url.endswith("icons/pension-data-mark-512.png")
        ):
            return "ok"
        if url.endswith("data/workspace.json"):
            return json.dumps(live_workspace)
        raise AssertionError(f"unexpected url: {url}")

    monkeypatch.setattr(web_smoke_test, "_fetch_text", fake_fetch_text)

    with pytest.raises(
        ValueError,
        match=r"Refusing to deploy non-synthetic bundle to external Cloudflare Pages: .*data/workspace\.json",
    ):
        web_smoke_test._smoke_url("https://example.test", expect_runtime=False, headers=None)


def test_remote_public_deploy_accepts_fixture_bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture_workspace = json.loads(
        (WEB_DIR / "data" / "workspace.json").read_text(encoding="utf-8")
    )

    def fake_fetch_text(url: str, *, headers: dict[str, str] | None = None) -> str:
        del headers
        if url.endswith("/"):
            return (
                "<html><body>Cloudflare Web Workspace Foundation"
                '<span data-testid="environment-badge"></span>'
                '<span data-testid="data-origin-badge"></span></body></html>'
            )
        if url.endswith("config/default.json"):
            return json.dumps(
                {
                    "environment": "prod",
                    "apiBaseUrl": "https://api.example.test",
                    "artifactBaseUrl": "https://artifacts.example.test",
                }
            )
        if url.endswith("manifest.webmanifest"):
            return json.dumps({"name": "Pension Data", "start_url": "/"})
        if (
            url.endswith("sw.js")
            or url.endswith("app.js")
            or url.endswith("icons/pension-data-mark-192.png")
            or url.endswith("icons/pension-data-mark-512.png")
        ):
            return "ok"
        if url.endswith("data/workspace.json"):
            return json.dumps(fixture_workspace)
        raise AssertionError(f"unexpected url: {url}")

    monkeypatch.setattr(web_smoke_test, "_fetch_text", fake_fetch_text)

    web_smoke_test._smoke_url("https://example.test", expect_runtime=False, headers=None)


def test_missing_or_unknown_origin_fails_workspace_validation() -> None:
    workspace = json.loads((WEB_DIR / "data" / "workspace.json").read_text())
    workspace.pop("data_origin")
    with pytest.raises(ValueError, match="requires data_origin"):
        web_smoke_test._assert_workspace_bundle(
            workspace,
            path_label="data/workspace.json",
            reject_fixture=False,
        )

    workspace["data_origin"] = "sample"
    workspace["contractVersion"] = "1.0.0"
    with pytest.raises(ValueError, match="requires data_origin"):
        web_smoke_test._assert_workspace_bundle(
            workspace,
            path_label="data/workspace.json",
            reject_fixture=False,
        )


def test_workspace_contract_version_must_match_runtime_contract() -> None:
    workspace = json.loads((WEB_DIR / "data" / "workspace.json").read_text())
    workspace["contractVersion"] = "0.0.0"
    with pytest.raises(ValueError, match="does not match runtime contract"):
        web_smoke_test._assert_workspace_bundle(
            workspace,
            path_label="data/workspace.json",
            reject_fixture=False,
        )


def test_ui_surfaces_fixture_origin_marker() -> None:
    index = (WEB_DIR / "index.html").read_text(encoding="utf-8")
    app = (WEB_DIR / "renderer-shell" / "app.js").read_text(encoding="utf-8")

    assert 'data-testid="data-origin-badge"' in index
    assert "Using packaged fixture bundle (demo data)." in index
    assert "Demo data - not live" in app
    assert "packaged bundle (fixture demo)" in app
    assert "data_origin" in app


@pytest.mark.parametrize("authority_tier", [None, *SOURCE_AUTHORITY_TIERS])
@pytest.mark.parametrize("escalation_required", [None, False, True])
def test_ui_formatting_filters_reset_and_row_click_render_details(
    authority_tier: SourceAuthorityTier | None, escalation_required: bool | None
) -> None:
    """Run the shipped browser script against a tiny DOM instead of source markers."""
    if shutil.which("node") is None:
        pytest.skip("node is required for browser-script regression coverage")

    flags = (
        ["doc_lineage_unreadable_pages:1", "manual_review_needed"]
        if escalation_required is True
        else []
    )
    review_context = {
        "escalation_required": escalation_required,
        "actionable_flags": flags,
        "source_authority_tier": authority_tier,
        "source_authority_status": "declared" if authority_tier is not None else "unknown",
    }
    expected_details = {
        "Parser Escalation": (
            "unknown"
            if escalation_required is None
            else "required (true)" if escalation_required else "not required (false)"
        ),
        "Actionable Flags": " · ".join(flags) if flags else "none",
        "Source Authority": f"{authority_tier} (declared)" if authority_tier else "unknown",
    }

    script = f"""
const fs = require("fs");
const vm = require("vm");
class Element {{
  constructor(id = "") {{ this.id = id; this.children = []; this.listeners = {{}}; this._text = ""; this.value = ""; this.dataset = {{}}; this.classList = {{ add() {{}} }}; }}
  get textContent() {{ return this._text; }}
  set textContent(value) {{ this._text = String(value); this.children = []; }}
  appendChild(child) {{ this.children.push(child); return child; }}
  append(...children) {{ children.forEach((child) => this.appendChild(child)); }}
  addEventListener(name, handler) {{ (this.listeners[name] ||= []).push(handler); }}
  trigger(name, event = {{}}) {{ for (const handler of this.listeners[name] || []) handler(event); }}
  setAttribute() {{}}
}}
const elements = new Map();
const byId = (id) => elements.get(id) || (elements.set(id, new Element(id)), elements.get(id));
const document = {{
  getElementById: byId,
  createElement: () => new Element(),
  createDocumentFragment: () => new Element(),
  createTextNode: (text) => {{ const node = new Element(); node.textContent = text; return node; }},
  querySelector: () => new Element(),
}};
const source = fs.readFileSync({json.dumps(str(WEB_DIR / "renderer-shell" / "app.js"))}, "utf8")
  .replace(/init\\(\\)\\.catch\\([\\s\\S]*$/, "")
  + "\\nglobalThis.__app = {{ state, renderTable, bindFilterHandlers }};";
const context = {{ document, Node: Element, window: {{ setTimeout: () => 0, clearTimeout: () => {{}} }}, console, URLSearchParams }};
vm.runInNewContext(source, context);
const {{ state, renderTable, bindFilterHandlers }} = context.__app;
["table-head", "table-body", "result-count", "detail-content", "clear-filters", "filter-entity", "filter-period", "filter-family", "filter-source", "filter-severity", "filter-confidence", "filter-confidence-value"].forEach(byId);
state.datasets = [{{ id: "demo", rows: [
  {{ entity: "CA", plan_period: "FY2024", metric_family: "funded", metric: "funded_ratio", value: 0.81, confidence: 0.92, provenance: {{ source_document: "calpers", evidence_refs: ["p1"] }}, review_context: {json.dumps(review_context)} }},
  {{ entity: "NY", plan_period: "FY2024", metric_family: "cash", metric: "contributions", value: 1500000000, confidence: 0.75, provenance: {{ source_document: "nycers", evidence_refs: ["p2"] }} }},
] }}];
state.selectedDatasetId = "demo";
state.selectedRowIndex = null;
state.config = {{ artifactBaseUrl: "https://artifacts.example.test" }};
state.filters = {{ entity: "", period: "", family: "", source: "", severity: "all", minConfidence: 0 }};
bindFilterHandlers();
renderTable();
const rows = byId("table-body").children;
if (rows.length !== 2 || rows[0].children[4].textContent !== "81%" || rows[1].children[4].textContent !== "$1.5B") throw new Error("formatted table rows were not rendered");
byId("filter-entity").value = "missing";
byId("filter-entity").trigger("input");
if (byId("result-count").textContent !== "Showing 0 of 2 records" || byId("table-body").children[0].children[0].textContent !== "No records match current filters.") throw new Error("filter empty state was not rendered");
byId("clear-filters").trigger("click");
if (byId("filter-entity").value !== "" || byId("result-count").textContent !== "2 records") throw new Error("clear filters did not restore the table");
byId("table-body").children[0].trigger("click");
const detail = byId("detail-content").children[0];
if (state.selectedRowIndex !== 0 || !detail || detail.children.length === 0) throw new Error("row click did not render record details");
const detailEntries = Object.fromEntries(detail.children.map((item) => [item.children[0].textContent, item.children[1].textContent]));
for (const [label, expected] of Object.entries({json.dumps(expected_details)})) {{
  if (detailEntries[label] !== expected) throw new Error(`${{label}}: expected ${{expected}}, got ${{detailEntries[label]}}`);
}}
byId("table-body").children[1].trigger("click");
const legacyDetail = byId("detail-content").children[0];
const legacyEntries = Object.fromEntries(legacyDetail.children.map((item) => [item.children[0].textContent, item.children[1].textContent]));
if (legacyEntries["Parser Escalation"] !== "unknown" || legacyEntries["Actionable Flags"] !== "none" || legacyEntries["Source Authority"] !== "unknown") throw new Error("legacy unknown review_context details were not rendered");
"""
    subprocess.run(["node", "-e", script], check=True, cwd=ROOT)


def _write_readiness_sources(tmp_path: Path) -> tuple[Path, Path]:
    contract_path = tmp_path / "persistence_contract.json"
    contract_path.write_text(
        json.dumps(
            {
                "staging_core_metrics": ["plan_id", "plan_period", "metric_name"],
                "extraction_warnings": ["plan_id", "plan_period", "warning_code"],
            }
        ),
        encoding="utf-8",
    )
    readiness_path = tmp_path / "source_authority_readiness.csv"
    readiness_path.write_text(
        "plan_id,plan_period,cohort,system_type,official_resolution_state,"
        "source_authority_tier,mismatch_reason,extraction_blocker_reason,"
        "is_extraction_ready,readiness_state\n"
        "OR-PERS,FY2024,west,public,resolved,tier_1,,,true,ready\n"
        "NY-CTRS,FY2024,east,public,unresolved,tier_2,missing_acfr,"
        "annual_report_unavailable,false,blocked\n"
        "TX-ERS,FY2024,state,public,available_non_official_only,"
        "high-confidence-third-party,non_official_only,non_official_only,true,blocked_source\n",
        encoding="utf-8",
    )
    return contract_path, readiness_path


def test_findings_adapter_renders_generator_readiness_finding() -> None:
    """Converted extraction-quality findings must load in the browser VM harness."""
    if shutil.which("node") is None:
        pytest.skip("node is required for browser-script regression coverage")

    from pension_data.langchain.review_artifact import build_extraction_quality_dashboard_artifact

    with tempfile.TemporaryDirectory() as tmp_dir:
        contract_path, readiness_path = _write_readiness_sources(Path(tmp_dir))
        artifact = build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )
        workspace = findings_workspace_adapter.findings_envelope_to_workspace_bundle(
            artifact,
            data_origin="generated",
            path_label="generated-findings",
        )
    blocked = next(row for row in workspace["datasets"][0]["rows"] if row["entity"] == "NY-CTRS")
    tx_contradiction = next(
        row for row in workspace["datasets"][0]["rows"] if row["entity"] == "TX-ERS"
    )
    assert tx_contradiction["value"] == 0.0
    assert tx_contradiction["severity"] == "warning"
    assert any("non_official_only" in ref for ref in tx_contradiction["provenance_refs"])
    expected_detail = {
        "Finding ID": blocked["finding_id"],
        "Severity": blocked["severity"],
        "Citations": " · ".join(blocked["citations"]),
    }

    script = f"""
const fs = require("fs");
const vm = require("vm");
class Element {{
  constructor(id = "") {{ this.id = id; this.children = []; this.listeners = {{}}; this._text = ""; this.value = ""; this.dataset = {{}}; this.classList = {{ add() {{}} }}; }}
  get textContent() {{ return this._text; }}
  set textContent(value) {{ this._text = String(value); this.children = []; }}
  appendChild(child) {{ this.children.push(child); return child; }}
  append(...children) {{ children.forEach((child) => this.appendChild(child)); }}
  addEventListener(name, handler) {{ (this.listeners[name] ||= []).push(handler); }}
  trigger(name, event = {{}}) {{ for (const handler of this.listeners[name] || []) handler(event); }}
  setAttribute() {{}}
}}
const elements = new Map();
const byId = (id) => elements.get(id) || (elements.set(id, new Element(id)), elements.get(id));
const document = {{
  getElementById: byId,
  createElement: () => new Element(),
  createDocumentFragment: () => new Element(),
  createTextNode: (text) => {{ const node = new Element(); node.textContent = text; return node; }},
  querySelector: () => new Element(),
}};
const source = fs.readFileSync({json.dumps(str(WEB_DIR / "renderer-shell" / "app.js"))}, "utf8")
  .replace(/init\\(\\)\\.catch\\([\\s\\S]*$/, "")
  + "\\nglobalThis.__app = {{ state, normalizeWorkspaceBundle, renderTable, bindFilterHandlers, bindExportHandlers, flattenRows, filteredRows }};";
const context = {{ document, Node: Element, window: {{ setTimeout: () => 0, clearTimeout: () => {{}} }}, console, URLSearchParams, localStorage: {{ getItem: () => null, setItem: () => {{}} }} }};
vm.runInNewContext(source, context);
const workspace = {json.dumps(workspace)};
const {{ state, normalizeWorkspaceBundle, renderTable, bindFilterHandlers, bindExportHandlers, flattenRows, filteredRows }} = context.__app;
const payload = normalizeWorkspaceBundle(workspace);
[
  "table-head", "table-body", "result-count", "detail-content", "clear-filters",
  "filter-entity", "filter-period", "filter-family", "filter-source", "filter-severity",
  "filter-confidence", "filter-confidence-value", "export-json"
].forEach(byId);
state.datasets = payload.datasets;
state.selectedDatasetId = payload.datasets[0].id;
state.config = {{ artifactBaseUrl: "/artifacts" }};
state.filters = {{ entity: "", period: "", family: "", source: "", severity: "all", minConfidence: 0 }};
bindFilterHandlers();
bindExportHandlers();
renderTable();
const readiness = payload.datasets[0].rows.find((row) => row.entity === "OR-PERS");
if (!readiness || readiness.finding_id !== "finding:OR-PERS:FY2024:extraction-readiness") {{
  throw new Error("readiness finding was not rendered in workspace rows");
}}
byId("filter-entity").value = "NY-CTRS";
byId("filter-entity").trigger("input");
if (filteredRows().length !== 1 || filteredRows()[0].entity !== "NY-CTRS") {{
  throw new Error("entity filter did not isolate blocked finding");
}}
const applyFilter = (id, excluding, matching, label) => {{
  byId(id).value = excluding;
  byId(id).trigger("input");
  if (filteredRows().length !== 0) throw new Error(`${{label}} filter did not exclude the selected finding`);
  byId(id).value = matching;
  byId(id).trigger("input");
  if (filteredRows().length !== 1 || filteredRows()[0].entity !== "NY-CTRS") {{
    throw new Error(`${{label}} filter did not restore the selected finding`);
  }}
}};
applyFilter("filter-period", "FY2023", "FY2024", "period");
applyFilter("filter-family", "funded_status", "extraction_quality", "metric-family");
applyFilter("filter-confidence", "1.01", "0.5", "confidence");
const exported = flattenRows(filteredRows())[0];
for (const field of ["finding_id", "severity", "provenance_refs", "citations", "source_document", "evidence_refs"]) {{
  if (!(field in exported) || exported[field] === "") throw new Error(`export missing ${{field}}`);
}}
byId("table-body").children[0].trigger("click");
const detail = byId("detail-content").children[0];
const detailEntries = Object.fromEntries(detail.children.map((item) => [item.children[0].textContent, item.children[1].textContent]));
const expectedDetail = {json.dumps(expected_detail)};
for (const [label, expected] of Object.entries(expectedDetail)) {{
  if (detailEntries[label] !== expected) throw new Error(`${{label}}: expected ${{expected}}, got ${{detailEntries[label]}}`);
}}
"""
    subprocess.run(["node", "-e", script], check=True, cwd=ROOT)


def test_ui_severity_filter_aligns_table_json_and_csv_exports() -> None:
    """Severity filter must keep table rows and export payloads aligned on generated findings."""
    if shutil.which("node") is None:
        pytest.skip("node is required for browser-script regression coverage")

    from pension_data.langchain.review_artifact import build_extraction_quality_dashboard_artifact

    with tempfile.TemporaryDirectory() as tmp_dir:
        contract_path, readiness_path = _write_readiness_sources(Path(tmp_dir))
        artifact = build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )
        workspace = findings_workspace_adapter.findings_envelope_to_workspace_bundle(
            artifact,
            data_origin="generated",
            path_label="generated-findings",
        )
    rows = workspace["datasets"][0]["rows"]
    ny = next(row for row in rows if row["entity"] == "NY-CTRS")
    ny["severity"] = "blocker"
    pilot = {
        "entity": "LEGACY-PILOT",
        "plan_period": "FY2024",
        "metric_family": "funded_status",
        "metric": "funded_ratio",
        "value": 0.5,
        "confidence": 0.8,
        "provenance": {"source_document": "legacy.pdf", "evidence_refs": ["page=1"]},
    }
    rows.append(pilot)

    script = f"""
const fs = require("fs");
const vm = require("vm");
class Element {{
  constructor(id = "") {{ this.id = id; this.children = []; this.listeners = {{}}; this._text = ""; this.value = ""; this.dataset = {{}}; this.classList = {{ add() {{}} }}; }}
  get textContent() {{ return this._text; }}
  set textContent(value) {{ this._text = String(value); this.children = []; }}
  appendChild(child) {{ this.children.push(child); return child; }}
  append(...children) {{ children.forEach((child) => this.appendChild(child)); }}
  addEventListener(name, handler) {{ (this.listeners[name] ||= []).push(handler); }}
  trigger(name, event = {{}}) {{ for (const handler of this.listeners[name] || []) handler(event); }}
  setAttribute() {{}}
}}
const elements = new Map();
const byId = (id) => elements.get(id) || (elements.set(id, new Element(id)), elements.get(id));
const document = {{
  getElementById: byId,
  createElement: () => new Element(),
  createDocumentFragment: () => new Element(),
  createTextNode: (text) => {{ const node = new Element(); node.textContent = text; return node; }},
  querySelector: () => new Element(),
}};
const storage = new Map();
const localStorage = {{
  getItem: (key) => (storage.has(key) ? storage.get(key) : null),
  setItem: (key, value) => {{ storage.set(key, value); }},
}};
const source = fs.readFileSync({json.dumps(str(WEB_DIR / "renderer-shell" / "app.js"))}, "utf8")
  .replace(/init\\(\\)\\.catch\\([\\s\\S]*$/, "")
  + "\\nglobalThis.__app = {{ state, normalizeWorkspaceBundle, renderTable, bindFilterHandlers, bindSavedViewHandlers, flattenRows, filteredRows, buildCsv, SAVED_VIEWS_KEY, renderSavedViews }};";
const context = {{ document, Node: Element, window: {{ setTimeout: () => 0, clearTimeout: () => {{}}, prompt: () => "severity-warning-view" }}, console, URLSearchParams, localStorage }};
vm.runInNewContext(source, context);
const workspace = {json.dumps(workspace)};
const {{ state, normalizeWorkspaceBundle, renderTable, bindFilterHandlers, bindSavedViewHandlers, flattenRows, filteredRows, buildCsv, SAVED_VIEWS_KEY, persistSavedViews, renderSavedViews }} = context.__app;
state.savedViews = {{}};
const payload = normalizeWorkspaceBundle(workspace);
[
  "table-head", "table-body", "result-count", "clear-filters",
  "filter-entity", "filter-period", "filter-family", "filter-source", "filter-severity",
  "filter-confidence", "filter-confidence-value", "saved-view-select", "save-view", "load-view"
].forEach(byId);
state.datasets = payload.datasets;
state.selectedDatasetId = payload.datasets[0].id;
state.config = {{ artifactBaseUrl: "/artifacts" }};
state.filters = {{ entity: "", period: "", family: "", source: "", severity: "all", minConfidence: 0 }};
bindFilterHandlers();
bindSavedViewHandlers();
renderTable();
const tableEntityIds = () => filteredRows().map((row) => row.entity);
const exportFindingIds = () => flattenRows(filteredRows()).map((row) => row.finding_id).filter(Boolean).sort();
const assertSeverityExport = (severity, expectedEntities) => {{
  byId("filter-severity").value = severity;
  byId("filter-severity").trigger("change");
  const entities = tableEntityIds().sort();
  if (entities.join("|") !== expectedEntities.sort().join("|")) {{
    throw new Error(`severity=${{severity}} table entities expected ${{expectedEntities}} got ${{entities}}`);
  }}
  const ids = exportFindingIds();
  const csv = buildCsv(flattenRows(filteredRows()));
  for (const entity of expectedEntities) {{
    if (!csv.includes(entity)) throw new Error(`csv export missing ${{entity}} for severity=${{severity}}`);
  }}
  for (const id of ids) {{
    if (!csv.includes(id)) throw new Error(`csv export missing finding ${{id}}`);
  }}
  const json = JSON.stringify(flattenRows(filteredRows()));
  for (const id of ids) {{
    if (!json.includes(id)) throw new Error(`json export missing finding ${{id}} for severity=${{severity}}`);
  }}
  if (ids.length !== expectedEntities.filter((e) => e !== "LEGACY-PILOT").length) {{
    throw new Error(`export finding ids did not match severity=${{severity}}`);
  }}
}};
assertSeverityExport("warning", ["OR-PERS", "TX-ERS", "LEGACY-PILOT"]);
assertSeverityExport("blocker", ["NY-CTRS", "LEGACY-PILOT"]);
byId("filter-entity").value = "TX-ERS";
byId("filter-entity").trigger("input");
byId("filter-severity").value = "warning";
byId("filter-severity").trigger("change");
if (filteredRows().length !== 1 || filteredRows()[0].entity !== "TX-ERS") {{
  throw new Error("severity did not combine with entity filter");
}}
byId("save-view").trigger("click");
if (!state.savedViews["severity-warning-view"]) throw new Error("save view did not store filters");
const savedName = "severity-warning-view";
if (state.savedViews[savedName].filters.severity !== "warning") {{
  throw new Error("saved view did not persist severity");
}}
renderSavedViews();
byId("saved-view-select").value = savedName;
byId("filter-severity").value = "info";
byId("filter-severity").trigger("change");
byId("load-view").trigger("click");
if (byId("filter-severity").value !== "warning" || filteredRows()[0].entity !== "TX-ERS") {{
  throw new Error("load view did not restore severity");
}}
localStorage.setItem(SAVED_VIEWS_KEY, JSON.stringify({{ "legacy-view": {{ datasetId: state.selectedDatasetId, filters: {{ entity: "", period: "", family: "", source: "", minConfidence: 0 }} }} }}));
state.savedViews = JSON.parse(localStorage.getItem(SAVED_VIEWS_KEY));
byId("saved-view-select").value = "legacy-view";
byId("load-view").trigger("click");
if (byId("filter-severity").value !== "all" || filteredRows().length !== payload.datasets[0].rows.length) {{
  throw new Error("legacy saved view without severity did not default to all rows");
}}
byId("filter-severity").value = "blocker";
byId("filter-severity").trigger("change");
if (!filteredRows().some((row) => row.entity === "LEGACY-PILOT")) {{
  throw new Error("pilot row without severity was hidden by severity filter");
}}
byId("clear-filters").trigger("click");
if (byId("filter-severity").value !== "all" || filteredRows().length !== payload.datasets[0].rows.length) {{
  throw new Error("clear filters did not reset severity");
}}
"""
    subprocess.run(["node", "-e", script], check=True, cwd=ROOT)


def _sample_artifact(**overrides: object) -> dict[str, object]:
    sample = json.loads(
        (
            ROOT / "docs" / "data" / "reviewable-findings" / "extraction-quality-dashboard.json"
        ).read_text(encoding="utf-8")
    )
    sample["findings"][0].update(overrides)
    return sample


def test_findings_adapter_splits_locator_refs_into_document_and_fragment() -> None:
    row = findings_workspace_adapter.finding_to_workspace_row(
        {
            "finding_id": "finding:a",
            "provenance_refs": ["report.pdf#page=52"],
            "citations": ["Report p.52"],
        }
    )
    assert row["provenance"] == {"source_document": "report.pdf", "evidence_refs": ["page=52"]}
    assert row["citations"] == ["Report p.52"]


def test_findings_adapter_preserves_validated_finding_id_exactly() -> None:
    ids = [
        findings_workspace_adapter.finding_to_workspace_row(
            {"finding_id": finding_id, "provenance_refs": ["doc:x#page=1"]}
        )["finding_id"]
        for finding_id in ("finding:a", " finding:a")
    ]
    assert ids == ["finding:a", " finding:a"]


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf")])
def test_findings_adapter_rejects_non_finite_values(bad_value: float) -> None:
    finite = findings_workspace_adapter.findings_envelope_to_workspace_bundle(
        _sample_artifact(), data_origin="fixture"
    )
    assert finite["datasets"][0]["rows"][0]["value"] == 0.81
    with pytest.raises(ValueError, match="value must be a finite number"):
        findings_workspace_adapter.findings_envelope_to_workspace_bundle(
            _sample_artifact(value=bad_value), data_origin="fixture"
        )


def test_findings_origin_labels_whitespace_only_sample_copy_as_fixture(tmp_path: Path) -> None:
    sample_text = web_serve_local.CHECKED_IN_FINDINGS_SAMPLE.read_text(encoding="utf-8")
    copy = tmp_path / "copy.json"
    copy.write_text(sample_text + "\n\n", encoding="utf-8")
    assert web_serve_local.findings_data_origin(copy, None) == "fixture"

    different = tmp_path / "generated.json"
    different.write_text(json.dumps(_sample_artifact(value=0.5)), encoding="utf-8")
    assert web_serve_local.findings_data_origin(different, None) == "generated"


def test_findings_origin_raises_when_sample_cannot_be_compared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    candidate = tmp_path / "candidate.json"
    candidate.write_text(json.dumps(_sample_artifact()), encoding="utf-8")
    monkeypatch.setattr(
        web_serve_local, "CHECKED_IN_FINDINGS_SAMPLE", tmp_path / "missing-sample.json"
    )
    with pytest.raises(ValueError, match="cannot compare"):
        web_serve_local.findings_data_origin(candidate, None)


def test_fixture_guard_refuses_generated_bundle(tmp_path: Path) -> None:
    base_dir = _copy_web_fixture(tmp_path)
    workspace_path = base_dir / "data" / "workspace.json"
    workspace = json.loads(workspace_path.read_text(encoding="utf-8"))
    workspace["data_origin"] = "generated"
    workspace_path.write_text(json.dumps(workspace), encoding="utf-8")

    with pytest.raises(
        ValueError,
        match=r"Refusing to deploy non-synthetic bundle to external Cloudflare Pages: .*data/workspace\.json",
    ):
        web_smoke_test._smoke_local(base_dir, require_runtime=False, require_fixture=True)
