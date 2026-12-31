# Reviewable Findings Artifact

The first static UI and LangChain artifact slice is `extraction_quality_dashboard`.

- Contract: `docs/data/reviewable-findings/findings.schema.json`
- Published artifact path: `docs/data/reviewable-findings/extraction-quality-dashboard.json`
- Python contract helper: `pension_data.langchain.review_artifact.reviewable_findings_schema()`
- Validator: `pension_data.langchain.review_artifact.validate_reviewable_findings_artifact(...)`
- Generator command: `uv run reviewable-findings-artifact`
- Installed CLI module: `pension_data.langchain.review_artifact_cli`
- Direct script fallback: `python scripts/langchain/build_reviewable_findings_artifact.py`

The generator reads two separate upstream inputs — an extraction persistence contract and a
source-authority readiness CSV — and derives finding rows from that data. The required source
artifact paths are passed as CLI arguments:

- `--persistence-contract` (default `extraction_persistence/persistence_contract.json`): the
  separate extraction persistence contract JSON written by
  `write_extraction_persistence_artifacts()` after an extraction run (for example, the
  `persistence_contract_json` emitted by `one-pdf-pilot` under
  `<pilot-output-root>/one_pdf_pilot/<run_id>/extraction_persistence/persistence_contract.json`).
  The foundation pipeline does **not** emit an extraction persistence contract; pass this path
  explicitly from the extraction run.
- `--readiness-csv` (default `artifacts/coverage/readiness_rows.csv`): the readiness CSV
  emitted by the foundation coverage stage via `write_coverage_artifacts()` (or an equivalent
  source-authority readiness export). Running:

  ```bash
  python tools/foundation/run_fixture_pipeline.py --output-root <root>
  ```

  emits the CSV at output-root-relative path `coverage/readiness_rows.csv`
  (`<root>/coverage/readiness_rows.csv`, recorded as `readiness_rows_csv` in the run's
  `artifacts` manifest; the default `--output-root artifacts` writes
  `artifacts/coverage/readiness_rows.csv`).

When either source artifact is missing, unreadable, or fails to parse the generator raises
`ReviewableFindingsArtifactError` and exits non-zero; it does not silently fall back to a
hand-authored fixture. The checked-in artifact at the published path remains a stable contract
sample for static UI hosting and reviewer workflows, but it is not the production data path.
In-process callers must also provide both source paths; calling the builder without source artifacts
is treated as a contract error.

The `.github/workflows/foundation-fixture-e2e.yml` `Foundation Fixture E2E` workflow runs
`python tools/foundation/run_fixture_pipeline.py --output-root artifacts` to emit
`artifacts/coverage/readiness_rows.csv`, separately runs `one-pdf-pilot` on the committed CalPERS
excerpt PDF fixture to obtain its `persistence_contract_json`, passes both paths explicitly to
`scripts/langchain/build_reviewable_findings_artifact.py`, validates the generated dashboard
artifact, and uploads `artifacts/reviewable-findings/` for review. Fixture runs prove the
producer-to-consumer contract on checked-in fixtures rather than live multi-plan ingestion or
production acceptance.

The persistence contract is used to validate that the source data describes required readiness
columns before findings are derived from the readiness CSV. For standalone readiness imports,
`is_extraction_ready=true` must agree with any present `readiness_state`,
`extraction_blocker_reason`, `mismatch_reason`, `official_resolution_state`, and
`source_authority_tier` fields (the same blocker vocabulary as
`pension_data.coverage.readiness`). A contradictory row does not vote ready; the derived finding
stays non-ready (`value` 0.0, severity `warning`) and provenance cites the plan, period, and
blocker. Legacy exports with only `plan_id`, `plan_period`, and `is_extraction_ready` are
unchanged. Real-data generation includes
`total_candidate_findings` and `truncated` metadata; if more than 25 usable findings are present,
the generator emits a runtime warning and marks the artifact as truncated. The `compare` LangChain
action is emitted only when at least two findings are available.

Required finding rows include `entity`, `period`, `metric_family`, `metric`, `value`, `confidence`,
`provenance_refs`, and `citations`. These are the minimum fields the static UI can filter/render and
the LangChain explain/compare chains can cite without repo-local execution.

LangChain actions are asynchronous. The artifact advertises `explain` and `compare` request shapes;
workflow or comment-driven runs write result artifacts back with request id, timestamp, summary,
citations, and an output artifact path.

## Static browser review

Convert a validated findings envelope into the workspace bundle the renderer accepts with
`scripts/web/findings_workspace_adapter.py`, then open it in the loopback-only UI:

```bash
# Generated artifact from real readiness inputs (label: generated)
python scripts/langchain/build_reviewable_findings_artifact.py \
  --persistence-contract <run>/extraction_persistence/persistence_contract.json \
  --readiness-csv <root>/coverage/readiness_rows.csv \
  --output /tmp/extraction-quality.generated.json
python scripts/web/serve_local.py --findings /tmp/extraction-quality.generated.json

# Checked-in contract sample (label: fixture demo; no network or provider calls)
python scripts/web/serve_local.py \
  --findings docs/data/reviewable-findings/extraction-quality-dashboard.json \
  --findings-data-origin fixture \
  --allow-fixture-demo
```

`serve_local.py` validates the findings envelope, maps `period` to `plan_period`, maps
`provenance_refs` and `citations` into workspace `provenance`, and keeps `finding_id`,
`severity`, provenance and citations visible in row detail and filtered export.
