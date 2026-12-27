<!-- bootstrap for cursor on issue #1181 run:52064872177-1 -->

## Issue #1181 closing comment (Gemini advisory on #1178)

**Verdict:** The advisory’s primary scenario (blank row + trailing page number only) was already fixed in #1178. A related gap remained when **prose followed the page number** on the same page: `_is_split_footer_line` treated `first_value=""` only via `is_last_line`, so the footer was joined as `participant_count` 12 without escalation. Fixed by classifying empty `first_value` like a placeholder in `_is_split_footer_line`.

**Evidence**

1. **End-to-end:** `test_issue_1181_reported_cases_blank_participant_footer_escalates` (footer only and footer + trailing prose) parses split-actuarial PDFs with `Participant count -` and page footer `12`. `participant_count` stays in `missing_metrics`, `escalation_required` is true, and `escalation.reason == "parser_fallback_exhaustion"`.

2. **Regression guard:** `test_issue_1181_footer_rejoin_regression_avoids_silent_false_complete` patches `_is_split_footer_line` to simulate pre-#1178 rejoin behavior (footer absorbed as metric value `12` with `escalation_required` false). With the real implementation, the same PDF escalates.

3. **Parser path:** `_rejoin_split_label_value_lines` skips trailing integers when `_is_split_footer_line` applies, including for blank placeholder rows via `_split_label_line_has_blank_value` (`src/pension_data/parser/pdf_pipeline.py`). `test_issue_1181_split_footer_line_classifies_page_number` locks that classification.

4. **Prose-after-footer:** `test_issue_1181_blank_placeholder_footer_before_prose_not_absorbed` guards the case where a line like ``Annual report`` follows the page number so the footer is not mistaken for a participant count.

**Tests run**

```bash
pytest tests/parser/test_pdf_pipeline.py -k "issue_1181 or participant_count_footer" -m "not slow"
```

Deliberate break: patching `_is_split_footer_line` to always return `False` restores the silent false-complete path (see regression test above).