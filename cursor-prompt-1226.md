## Keepalive Next Task

Your objective is to satisfy the **Acceptance Criteria** by completing each **Task** within the defined **Scope**.

**This round you MUST:**
1. Implement actual code or test changes that advance at least one incomplete task toward acceptance.
2. Commit meaningful source code (.py, .yml, .js, etc.)—not just status/docs updates.
3. Mark a task checkbox complete ONLY after verifying the implementation works.
4. Focus on the FIRST unchecked task unless blocked, then move to the next.

**Guidelines:**
- Do not create branches or pull requests; commit only to the checked-out PR branch.
- Keep edits scoped to the current task rather than reshaping the entire PR.
- Use repository instructions, conventions, and tests to validate work.
- Prefer small, reviewable commits; leave clear notes when follow-up is required.
- Do NOT work on unrelated improvements until all PR tasks are complete.

## Pre-Commit Formatting Gate (Black)

Before you commit or push any Python (`.py`) changes, you MUST:
1. Run Black to format the relevant files (line length 100).
2. Verify formatting passes CI by running:
   `black --check --line-length 100 --exclude '(\.workflows-lib|node_modules)' .`
3. If the check fails, do NOT commit/push; format again until it passes.

## Before Every Push: Run This Repo's Own Checks

1. Run the lint, format and type checks this repository's CI runs (read `.github/workflows/` or the
   Makefile for the exact commands, for example ruff, black or mypy) on the files you changed, and run
   the Acceptance Criteria's named test(s).
2. Fix what fails before you push. Do not push a commit you know is red. If a failure is outside your
   change, say so in the PR body instead of working around it.

## Keep The Delivery To Code And Tests

- Do NOT add verification, evidence or acceptance documents (`docs/evidence/`, `docs/verification/`,
  `docs/acceptance/`) or tests that assert on a source file's bytes, unless a Task names that file.
- Record the test commands you ran and the deliberate-break result in the PR body or a PR comment.

**COVERAGE TASKS - SPECIAL RULES:**
If a task mentions "coverage" or a percentage target (e.g., "≥95%", "to 95%"), you MUST:
1. After adding tests, run TARGETED coverage verification to avoid timeouts:
   - For a specific script like `scripts/foo.py`, run:
     `pytest tests/scripts/test_foo.py --cov=scripts/foo --cov-report=term-missing -m "not slow"`
   - If no matching test file exists, run:
     `pytest tests/ --cov=scripts/foo --cov-report=term-missing -m "not slow" -x`
2. Find the specific script in the coverage output table
3. Verify the `Cover` column shows the target percentage or higher
4. Only mark the task complete if the actual coverage meets the target
5. If coverage is below target, add more tests until it meets the target

IMPORTANT: Always use `-m "not slow"` to skip slow integration tests that may timeout.
IMPORTANT: Use targeted `--cov=scripts/specific_module` instead of `--cov=scripts` for faster feedback.

A coverage task is NOT complete just because you added tests. It is complete ONLY when the coverage command output confirms the target is met.

**The Tasks and Acceptance Criteria are provided in the appendix below.** Work through them in order.

## Run context
---
## PR Tasks and Acceptance Criteria

**Progress:** 16/16 tasks complete, 0 remaining

### Keepalive round facts

- Keepalive iteration completed: 5
- Rounds without ticking a task: 8
- Files changed in the last agent round: 1

### ⚠️ IMPORTANT: Task Reconciliation Required

The previous iteration changed **1 file(s)** but did not update task checkboxes.

**Before continuing, you MUST:**
1. Review the recent commits to understand what was changed
2. Determine which task checkboxes should be marked complete
3. Update the PR body to check off completed tasks
4. Then continue with remaining tasks

_Failure to update checkboxes means progress is not being tracked properly._

### Scope
`docs/Planning/PENSION_DATA_PLAN.md` sections 4 and 10 require AAL, AVA and discount rate with as-reported and normalized values and page evidence. This is a current break on the checked-in OKFPRS FY2024 ACFR. Zero-based page 95 prints a 2024, 2023, % Change table: AAL 4,694,324,677$, AVA 3,367,100,343, Unfunded AAL 1,327,224,334, funded ratio 71.7%. At d001613c a reviewer probe of the parser returned `ava_usd` 4,510,000 and `aal_usd` 10,130,000 (the percent-change cells of the AVA and Unfunded rows) at confidence 0.93, and `discount_rate` 5.35% (the LDROM rate) instead of the 7.50% funding rate.

### Tasks
Complete these in order. Mark checkbox done ONLY after implementation is verified:

- [x] Add a failing real-document test to `tests/parser/test_pdf_pipeline.py` that parses `tests/fixtures/public_corpus/okfprs/2024-Combined-ACFR-OKFF.pdf`.
- [x] Fix row tokenizing in `src/pension_data/parser/pdf_pipeline.py` (`_VALUE_TOKEN_PATTERN`, `_metric_like_row_from_line`) so a trailing `$` still yields a row and the current-year figure is not absorbed into the label.
- [x] Make `_select_table_row_value` in `src/pension_data/extract/actuarial/metrics.py:434` pick the current-period value when headers include a change column; add cases to `tests/parser/test_table_row_period_selection.py`.
- [x] In `_find_candidate_in_table_row` of `src/pension_data/extract/actuarial/metrics.py`, exclude labels containing unfunded from the AAL aliases, in the text path too.
- [x] Prefer the funding or GASB discount rate over an LDROM-labelled rate in `src/pension_data/extract/actuarial/metrics.py`.
- [x] Add the funded-ratio consistency finding, with a stated tolerance, to `validate_parser_outputs` in `src/pension_data/quality/parser_output_validation.py`.

### Additional PR tasks

- [x] A test in `tests/parser/test_pdf_pipeline.py` on the OKFPRS PDF asserts `aal_usd=4694324677`, `ava_usd=3367100343`, `funded_ratio=0.717` and `discount_rate=0.075`; it fails at d001613c and passes after.
- [x] A test asserts that no row labelled Unfunded ever populates `aal_usd`.
- [x] An AVA and AAL pair that disagrees with the reported funded ratio is in the review queue and is not auto-accepted.
- [x] `python -m pytest -q tests/parser` passes.
- [x] Deliberate break: remove the Unfunded exclusion; its test fails. Revert, and it passes.

### Acceptance Criteria
The PR is complete when ALL of these are satisfied:

- [x] A test in `tests/parser/test_pdf_pipeline.py` on the OKFPRS PDF asserts `aal_usd=4694324677`, `ava_usd=3367100343`, `funded_ratio=0.717` and `discount_rate=0.075`; it fails at d001613c and passes after.
- [x] A test asserts that no row labelled Unfunded ever populates `aal_usd`.
- [x] An AVA and AAL pair that disagrees with the reported funded ratio is in the review queue and is not auto-accepted.
- [x] `python -m pytest -q tests/parser` passes.
- [x] Deliberate break: remove the Unfunded exclusion; its test fails. Revert, and it passes.

deliberate-break: test=tests/parser/test_pdf_pipeline.py::test_unfunded_label_never_populates_aal_usd test-file=tests/parser/test_pdf_pipeline.py break-file=src/pension_data/extract/actuarial/metrics.py

### Recently Attempted Tasks
Avoid repeating these unless a task needs explicit follow-up:

- A test asserts that no row labelled Unfunded ever populates `aal_usd`.
- An AVA and AAL pair that disagrees with the reported funded ratio is in the review queue and is not auto-accepted.
- `python -m pytest -q tests/parser` passes.

### Suggested Next Task
- Deliberate break: remove the Unfunded exclusion; its test fails. Revert, and it passes.

### Source Context
_For additional background, check these linked issues/PRs:_

Base: main
Head: cursor/issue-1224

Source: https://github.com/stranske/Pension-Data/issues/1224

<!-- auto-status-summary:start -->

---

## Repository Guidance
# AGENTS.md - Consumer Repository Context

> Read this before changing workflows, prompts, or synced automation files.

## Working Stance — Critical Evaluator (read first)

Your job is correct judgment, not agreement. Evaluate claims, designs, and instructions on the merits before agreeing — including the orchestrator's and the user's. When something is wrong, weaker than an alternative, or missing, say so plainly and lead with the strongest objection. Separate "this is correct" from "I'll do as asked." State your confidence and what would change your mind; flag what you are unsure of. Do not soften a real problem to be agreeable, and do not manufacture disagreement to seem rigorous — calibrated dissent, not maximal.

## Target Work Environment

Before proposing a delivery shape, read `docs/TARGET_WORK_ENVIRONMENT.md`. It records the confirmed local Python, Office COM, and static-HTML capabilities, the unverified WebAssembly path, and the hosting forms that require redesign.

## Interoperability

Before changing data that another repository reads (run.json, manifest.json, facts.json, evidence files, any file named in a manifest), read docs/contracts/interoperability-standards.md. After changing a reference run, run python scripts/interop_self_check.py --producer interop/producer.json. The check reports the level and the first failing rule; it never blocks a merge. Issues that change exported data carry an Interoperability line (rule G6): none, changes product X, or new product with reader Y.

## This Is A Consumer Repo

Most workflow logic for this repository lives in `stranske/Workflows`. The consumer repo should only carry repo-specific configuration unless it has an explicitly documented exception.

## Source Of Truth

For infrastructure work, follow this order:

1. `stranske/Workflows` root docs: `README.md`, `docs/WORKFLOW_GUIDE.md`, `docs/ci/WORKFLOWS.md`
2. `stranske/Workflows/docs/INTEGRATION_GUIDE.md` and `docs/ops/CONSUMER_REPO_MAINTENANCE.md`
3. The consumer sync source in `stranske/Workflows/templates/consumer-repo/`
4. This repo's local repo-specific files

If a file is synced from Workflows, fix it in Workflows first.

## Current Consumer Defaults

- First-party consumers currently reference reusable workflows with `@main`. Match that unless you are intentionally pinning to an exact commit SHA for a controlled reason.
- `ci.yml`, `pr-00-gate.yml`, `pr-00-gate-fork-status.yml` and `cross-repo-smoke.yml` are create-only. The receiver owns existing copies subject to the manifest's explicit exceptions. Keep Gate aligned with the standard unless this repo has a documented reason to diverge.
- `.github/workflows/autofix-versions.env` is repo-specific. The shared `.github/workflows/ci-python-versions.env` is managed.
- Synced workflows, prompts, scripts, and consumer docs are managed through `.github/sync-manifest.yml` in Workflows.

## Pull Request Readiness Invariant

- Automation-created pull requests must be opened ready for review. Do not create drafts or convert ready pull requests back to draft.
- Draft state is not a staging, dependency, stack-order, or opener-cap control. Use explicit labels, PR-body lifecycle state, disabled auto-merge, required checks, and exact-head merge guards instead.
- Before handing off or ending work, verify every pull request created or changed by the run is open and has `isDraft=false`. Convert a pre-existing draft to ready as a recovery action.
- Do not close an otherwise valid pull request merely to free automation capacity; preserve its branch and route the real blocker or dependency explicitly.

## Commonly Managed Files

Usually edit locally only when the file is repo-specific:

| File | Default owner | Notes |
|------|---------------|-------|
| `ci.yml`, `pr-00-gate.yml`, `pr-00-gate-fork-status.yml`, `cross-repo-smoke.yml` | Consumer repo | Workflows seeds standard files under create-only delivery |
| `autofix-versions.env` | Consumer repo | Repo-specific dependency pins |
| Manifest-managed workflow files | Workflows | Update the canonical Workflows source |
| `autofix.yml` | Workflows | Fix in Workflows, not here |
| `.github/codex/` prompts | Workflows | Fix in Workflows, not here |
| synced scripts/docs | Workflows | Fix in Workflows, not here |

## Current Workflow Surfaces

The current consumer default automation surface is centered on:

- `agents-issue-intake.yml`
- `agents-80-pr-event-hub.yml`
- `agents-81-gate-followups.yml`
- `agents-verifier.yml`
- `autofix.yml`
- `ci.yml`
- `pr-00-gate.yml`

Use the [template workflow index](https://github.com/stranske/Workflows/blob/main/docs/ci/WORKFLOWS.md#template-workflow-index) to check Actions names, responsibilities and delivery mode. Check the manifest for the specific path before editing a local compatibility workflow.

## Cross-Repo Policy

Before editing local workflow infrastructure, ask:

**Does this work belong in `stranske/Workflows` instead?**

The answer is usually yes if the change affects any of these:

- reusable workflows
- agent prompts or routing
- keepalive/autofix/verifier behavior
- synced workflow files
- synced scripts or docs

If yes:

1. Make the source-of-truth change in `stranske/Workflows`
2. Update the sync manifest if a consumer-facing file changed
3. Sync or manually align this repo afterward

## Lanes On This Repository

Local automation lanes in the owner's workspace work this repository's issues and PRs. opener-core starts agents on
existing issues (it creates none). closer-core merges green agent PRs, and PRs a Claude Code session made, through
its exact-head merge guard, then verifies each issue and closes it or files a bounded follow-up. sync-core classifies
generated sync PRs; Maint 71 in `stranske/Workflows` is their only merger. `needs-human`, `do-not-merge` and
`agents:paused` hold both lanes. Design and full hold lists: `stranske/Workflows` `docs/ops/LOCAL_LANES.md`, and the
owner's lane design document (`Audits/closer-lane-2026-11/design/lane-design.html`).

## Optional GitNexus Context

- GitNexus may be available as a local MCP/indexing layer for cross-repo search and impact checks.
- Use it opportunistically for workflow/template drift, blast-radius checks, and Workflows-vs-consumer ownership questions when indexes are fresh.
- Treat `.gitnexus/` as local derived cache. Do not commit it, require it in CI, or make correctness depend on it.
- If GitNexus is unavailable or stale, continue with normal `rg`, git, and repository tests.

## Useful References

- `stranske/Workflows/README.md`
- `stranske/Workflows/docs/WORKFLOW_GUIDE.md`
- `stranske/Workflows/docs/ci/WORKFLOWS.md`
- `stranske/Workflows/docs/INTEGRATION_GUIDE.md`
- `stranske/Workflows/docs/ops/CONSUMER_REPO_MAINTENANCE.md`
- `stranske/Workflows/docs/keepalive/Agents.md`
- `stranske/Travel-Plan-Permission` as a reference consumer

## Agent-Specific Note

This file is the agent-generic contract. Keep it materially aligned with `CLAUDE.md`; differences between the two should only be agent-specific execution notes, not different repository rules.
