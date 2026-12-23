<!-- bootstrap for cursor on issue #1136 run:51269228327-1 -->

## Deliberate-break verification (#1136)

deliberate-break: test=tests/interop/test_resolve_report_toctou.py::test_output_hashes_match_bytes_used_for_resolution test-file=tests/interop/test_resolve_report_toctou.py break-file=src/pension_data/interop/resolve_report.py

### Commands

```bash
pytest tests/interop/test_resolve_report_toctou.py::test_output_hashes_match_bytes_used_for_resolution -m "not slow" -q
python3 scripts/check_deliberate_break.py --base origin/main --head HEAD --pr-body-file agents/cursor-1136.md
```

### Results (run 2026-12-23, re-verified keepalive r2)

**After fix (HEAD):** `1 passed` — regression test passes; `resolve_report` reads each input once and reported digests match parsed bytes (`identity_map_sha256` and `pdf_sha256`).

**Before fix (`origin/main` + candidate test):** `FAILED test_output_hashes_match_bytes_used_for_resolution` — `identity_map_sha256` was `4209d524…` (empty map read) while resolution used the parsed map digest `f4265a50…` (`resolved=True`).

**`check_deliberate_break.py`:** `PASS` / `head-passed-base-failed`.

### Task reconciliation (issue #1136)

All six PR checklist lines (primary + “Additional PR tasks” duplicates) are satisfied on HEAD:

- [x] Test `src/pension_data/interop/resolve_report.py` on current `main` for a mismatch between hashed and parsed inputs, or cite the code path that confirms or rules out the mismatch.
- [x] If the defect is confirmed, fix `src/pension_data/interop/resolve_report.py` and add a regression test that fails before the fix.
- [x] Verify one of two outcomes: fix on branch `cursor/issue-1136` with the same hash-and-parse regression test (`tests/interop/test_resolve_report_toctou.py::test_output_hashes_match_bytes_used_for_resolution`) recorded failing on `origin/main` and passing on HEAD (see Results above).

**Code path (confirmed on `origin/main`):** `identity_map_sha256 = _sha256_file(...)` then `load_identity_map(...)` re-reads the file (`resolve_report.py` + `identity_join.load_identity_map` → `read_text`), so digests can disagree with parsed content under TOCTOU.

### Acceptance Criteria

- [x] Verify one of two outcomes: a fix is merged and the same hash-and-parse regression test for `src/pension_data/interop/resolve_report.py` has a recorded failing result before the fix and a recorded passing result after it; or the issue is closed as not planned with a comment citing the code path or test result showing that the behavior does not reproduce or is intended.