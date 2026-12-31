# Pension-Data

Pension-Data is a Python codebase for extracting, normalizing, and validating pension-report facts, with CI and agent workflows for high-throughput issue/PR execution.

## Current Scope

- Data extraction modules for funded status, actuarial, governance, and investment domains.
- One-PDF pilot (`one-pdf-pilot`) extracts funded/actuarial metrics and real portfolio manager positions (names, as-reported fair values/units, normalized base-currency amounts, and page-level evidence references via dynamic manager-table page discovery in `src/pension_data/interop/manager_table.py`); asset allocations, investment fees, and consultant disclosures remain on structured/prefixed orchestration inputs and are not yet extracted from real PDF tables by the pilot.
- Normalization and unit harmonization utilities.
- Registry/discovery/source-quality checks.
- Query services for saved views and metric history.
- Quality, replay, SLA, and contract-style test coverage.

## Quick Start

```bash
git clone https://github.com/stranske/Pension-Data.git
cd Pension-Data
pip install -e ".[dev]"
# Optional LangChain runtime support:
pip install -e ".[langchain]"
# Optional source collection/bootstrap tooling:
pip install -e ".[source_collection]"
# Optional shared PDF extraction and local OCR support:
pip install -e ".[doc_lineage]"
```

See [shared PDF extraction](docs/parser/doc-lineage.md) for backend selection and its test gate.

Run the internal/on-prem workspace server:

```bash
PENSION_DATA_API_KEY="$(openssl rand -hex 24)" \
PENSION_DATA_DATA_ZONE=proprietary \
PENSION_DATA_QUERY_ARTIFACT_ROOT="$PWD/outputs" \
pension-data-serve
curl http://127.0.0.1:8765/health
```

Set `PENSION_DATA_QUERY_ARTIFACT_ROOT` to the same directory passed as
`one-pdf-pilot --output-root` (the default is `outputs`). The server discovers
completed runs beneath `<output-root>/one_pdf_pilot/<run-id>/`; without this
setting, proprietary saved-view and metric-history requests fail closed with
HTTP 503 rather than serving fixture data.

The server binds to `127.0.0.1` by default and serves the checked-in browser
workspace plus deterministic API routes under `/api`. Three LLM-shaped HTTP
routes exist (`POST /api/nl/query`, `POST /api/findings/explain`, and
`POST /api/findings/compare`). In `PENSION_DATA_DATA_ZONE=proprietary`, they
fail closed with HTTP 503 when neither `OPENAI_BASE_URL` nor
`ANTHROPIC_BASE_URL` is set to a nonblank value consumed by the LangChain
runtime (missing and whitespace-only values count as unset). Setting a base URL
alone does not approve a provider endpoint for production use and does not
enable LangChain chains in the serving layer: after the proprietary-zone
precheck passes, those routes still respond with HTTP 501 because chain
injection is not wired in `pension-data-serve`. Use `PENSION_DATA_DATA_ZONE=fixture`
only for synthetic/demo data.

For a bundle-only, zero-install real-data browser review, build a generated
workspace bundle and serve it with the stdlib local host:

```bash
python scripts/web/build_workspace_bundle.py --pilot-run-dir outputs/one_pdf_pilot/<run-id> --out outputs/web/workspace.generated.json
python scripts/web/serve_local.py --bundle outputs/web/workspace.generated.json
```

This path serves `apps/web/` with `apiBaseUrl` intentionally empty, keeps
artifact links relative or loopback, and rejects fixture bundles unless
explicitly run as a demo dry run. See
[docs/deploy/IN_PERIMETER_REAL_DATA_REVIEW.md](docs/deploy/IN_PERIMETER_REAL_DATA_REVIEW.md).

Run local checks:

```bash
ruff check src tests
black --check src tests
mypy src
pytest -q
```

## Database Strategy

- Local development/tests default to SQLite (no DB server required).
- Production/shared workloads target PostgreSQL.
- The strategy/config helpers live in `src/pension_data/db/strategy.py`.
- `staging_consultant_engagements` stores consultant-role records that are extracted from governance sections and imported from orchestration artifacts for downstream query and review workflows.
- Schema bootstrap and migration checks create the table; emitted `consultant_engagement_rows.json` artifacts from document orchestration are JSON only until imported.
- Persist rows with `import-staging-consultant-engagements <document_orchestration_run_dir>`, which reads `consultant_engagement_rows.json`, uses each engagement's own `source_document_id`, `effective_date`, `ingestion_date`, and `benchmark_version` (written by document orchestration from its originating document), and writes through `persist_staging_consultant_engagements` using the configured database URL from `src/pension_data/db/strategy.py`. Older artifacts without per-row provenance fall back to `published_rows.json` matched on plan, period, and source URL; a missing or ambiguous match fails before any staging rows are written.

See [docs/DATABASE_SETUP.md](docs/DATABASE_SETUP.md) and
[docs/adr/ADR-0001-database-strategy.md](docs/adr/ADR-0001-database-strategy.md).

## Repository Layout

```text
.github/workflows/        CI and agent automation workflows
apps/mac-desktop/         Packaged macOS desktop app scaffold
src/pension_data/         Application modules
scripts/source_collection/ Source inventory/bootstrap tooling
tests/                    Unit/integration/contract tests
docs/                     Runbooks, guides, issue formatting, ops notes
scripts/                  Utility scripts and LangChain-assisted tooling
```

## Planning + Source Bootstrap

- Planning documents now live under `docs/Planning/`.
- Source inventory bootstrap script:
  - `scripts/source_collection/build_pension_sources.py`
  - This script generates local source artifacts under `doc/Sources/`.
  - `DDG` fallback lookup and PDF downloads are opt-in flags.

## Workflow Notes

- `Gate` is the primary PR validation workflow.
- `Autofix` is triggered from failed CI contexts (not from every push).
- `Agents Gate Followups` evaluates follow-up execution after gate runs.

## Roadmap Gaps

Two intentionally incomplete components are tracked:

- A higher-quality analyst-facing UI/GUI.
- A LangChain interaction layer for findings exploration from repo outputs
  (serving-layer routes remain HTTP 501 until chains are injected; configuring
  `OPENAI_BASE_URL` or `ANTHROPIC_BASE_URL` only clears the proprietary-zone
  503 precheck, not endpoint approval or chain availability).
- A packaged Mac desktop app path (scaffold now present under `apps/mac-desktop/`).

See [docs/UI_LANGCHAIN_OPTIONS.md](docs/UI_LANGCHAIN_OPTIONS.md) and
[docs/deploy/IN_PERIMETER_REAL_DATA_REVIEW.md](docs/deploy/IN_PERIMETER_REAL_DATA_REVIEW.md)
for deployment options and tradeoffs under your environment constraints.

## Additional Docs

- [docs/AGENT_ISSUE_FORMAT.md](docs/AGENT_ISSUE_FORMAT.md)
- [docs/CI_SYSTEM_GUIDE.md](docs/CI_SYSTEM_GUIDE.md)
- [docs/KEEPALIVE_TROUBLESHOOTING.md](docs/KEEPALIVE_TROUBLESHOOTING.md)
- [docs/LANGCHAIN_FOUNDATIONS.md](docs/LANGCHAIN_FOUNDATIONS.md)
- [docs/ops/QUALITY_LAYER_OPERATIONS.md](docs/ops/QUALITY_LAYER_OPERATIONS.md)
- [docs/contracts/DOCUMENT_ORCHESTRATION_JOB_CONTRACT.md](docs/contracts/DOCUMENT_ORCHESTRATION_JOB_CONTRACT.md)
- [docs/DATABASE_SETUP.md](docs/DATABASE_SETUP.md)
- [docs/adr/ADR-0001-database-strategy.md](docs/adr/ADR-0001-database-strategy.md)
- [docs/Planning/ISSUE_DEPENDENCY_RUN_ORDER.md](docs/Planning/ISSUE_DEPENDENCY_RUN_ORDER.md)
- [docs/Planning/PENSION_DATA_PLAN.md](docs/Planning/PENSION_DATA_PLAN.md)

## License

MIT (see `LICENSE`).
