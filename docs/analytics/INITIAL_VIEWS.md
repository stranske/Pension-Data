# Initial Saved Analytical Views (v1)

Issue: #39

This document defines the first three canonical saved analytical views and their semantics.

## Funding Trend (`funding_trend:v1`)

Purpose:
- Provide plan-level year-over-year funding trajectory with net external cash-flow context.

Output fields:
- `plan_id`
- `plan_period`
- `funded_ratio`
- `funded_ratio_change`
- `net_external_cash_flow_usd`

Pilot-backed queries resolve `financial_flow_rows_json` from each run manifest
and require matching plan, period, and source-document identities. Contributions
are inflows; benefits and refunds are separate outflows counted once, including
when extraction represents them as negative values. Missing disclosures remain
unknown (`null`). Replayed agreeing artifacts are not added together; conflicting
document/version values use the existing unresolved-period policy.

New one-PDF pilot manifests declare the orchestration flow artifact. Older
manifests without that declaration remain readable with unknown flow context.
This loader consumes disclosed parser rows; it does not extend the default PDF
parser's vocabulary to recognize additional monetary table labels.

Assumptions:
- `plan_period` values are fiscal-year sortable tokens (for example `FY2024`, `FY2025`).
- `benefit_payments_usd` is modeled as outflow and subtracted from net external flow.
- `funded_ratio_change` is year-over-year only: null when the prior fiscal year is missing from trend rows or listed under `unresolved_periods`.

Revision and conflict policy:
- Metric-history rows always retain every ingested version; funding-trend projection never drops history from `/api/metric-history`.
- When multiple values exist for the same plan-period metric, the API selects a single trend input only when they share one `source_document_id` and the latest timezone-normalized `ingestion_date` has exactly one distinct value (same-document revision). Equal latest ingestion instants with disagreeing values are unresolved.
- Otherwise the plan-period is listed under `unresolved_periods` on the funding-trend response with per-metric provenance, and that period is omitted from trend `rows`.
- Cross-document disagreements are never auto-picked; operators must adjudicate outside the trend builder.

## Allocation Peer Compare (`allocation_peer_compare:v1`)

Purpose:
- Compare a subject plan's asset-class allocations to its peer-group distribution for a selected period.

Output fields:
- `plan_id`
- `plan_period`
- `asset_class`
- `plan_allocation_pct`
- `peer_mean_pct`
- `peer_median_pct`
- `delta_vs_peer_mean_pct`

Assumptions:
- Allocation percentages are normalized ratios in `[0, 1]`.
- Peer summary excludes the subject plan.

## Holdings Overlap (`holdings_overlap:v1`)

Purpose:
- Show manager/fund overlap between a subject plan and peer plans with coverage-aware disclosure metadata.

Output fields:
- `subject_plan_id`
- `counterparty_plan_id`
- `plan_period`
- `manager_name`
- `fund_name`
- `overlap_status`
- `overlap_usd`
- `subject_disclosure_state`
- `counterparty_disclosure_state`

Disclosure semantics:
- `disclosed`: explicit position data is present.
- `known_not_invested`: explicit evidence indicates no position.
- `not_disclosed`: no reliable disclosure for the position.

Overlap interpretation:
- `overlap` is emitted only when both plans disclose values for the same manager/fund position.
- `known_not_invested` is emitted when neither side is unknown due to non-disclosure and at least one side is explicitly not invested.
- `unknown_due_to_non_disclosure` is emitted when overlap cannot be established due to missing disclosure.

## Config Artifacts

The JSON files under `config/saved_queries/` are reference contracts for these saved
views. `src/pension_data/query/saved_views/definitions.py` can load those definitions
when callers ask for them, while runtime execution is implemented in
`src/pension_data/query/saved_views/service.py` with typed input and output models in
`src/pension_data/query/saved_views/models.py`. Keep the JSON files aligned with the
Python definitions when a view changes, but do not treat the JSON SQL text as the
runtime execution source of truth.

`config/model_registry.json` and `config/llm_slots.json` are retained for the synced
tooling layer (`tools/` and workflow-provided LLM helpers). The `src/pension_data`
package does not read those files at runtime.
