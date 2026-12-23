<!-- bootstrap for cursor on issue #1136 run:51269228327-1 -->

## Deliberate-break verification (#1136)

deliberate-break: test=tests/interop/test_resolve_report_toctou.py::test_output_hashes_match_bytes_used_for_resolution test-file=tests/interop/test_resolve_report_toctou.py break-file=src/pension_data/interop/resolve_report.py

### Commands

```bash
pytest tests/interop/test_resolve_report_toctou.py::test_output_hashes_match_bytes_used_for_resolution -m "not slow" -q
python3 scripts/check_deliberate_break.py --base origin/main --head HEAD --pr-body-file agents/cursor-1136.md
```

### Results (run 2026-12-23)

**After fix (HEAD):** `1 passed` — regression test passes; `resolve_report` reads each input once and reported digests match parsed bytes.

**Before fix (`origin/main` + candidate test):** `FAILED test_output_hashes_match_bytes_used_for_resolution` — `identity_map_sha256` was `4209d524…` (empty map read) while resolution used the parsed map digest `f4265a50…` (`resolved=True`).

**`check_deliberate_break.py`:** `PASS` / `head-passed-base-failed`.