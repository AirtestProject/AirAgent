---
name: orchestration-demo
description: Run the end-to-end QA demo for a feature specification using the four bundled digital workers, from requirements analysis through mock execution and result analysis, then request human confirmation. Use for QA demo requests that call for the full workflow.
---

# QA Demo Workflow

## Set Up the Run

- Find the four demo workers below by ID or display name in the current
  `<available_agents>` list. Copy the exact listed `id` into each step's
  `candidate_agent_ids` because the registry ID can differ from the demo Agent ID.
- Verify that all four workers and `ask_user` are available before starting.
  If any are missing, report what needs to be enabled for the session. Request
  a missing feature specification or other essential input through
  `get_user_input` if available.
- Use `task_update_plan_tool` to create the plan with a goal and four `pending`
  steps. Assign exactly one demo worker to each step and set `depends_on` to
  the preceding step's ID for every step after the first. The main agent
  handles human review after the four worker steps.

## Execute and Hand Off Results

Call `task_execute_tool` for each step in order, passing its input in the
`instruction` string. Use `task_get_result_tool` when the execution summary
omits details needed for the next input. Continue after each step succeeds
and returns a usable result.

1. **Analyze requirements** (`analyze-requirements`, `requirements-analysis`).
   Send the original feature specification. The worker returns a two-part
   natural-language analysis: a requirement review with testable behaviors and
   its ambiguity, incompleteness and conflict findings, then edge and exception
   case guidance for test design. Resolve blocking questions with the user and
   retain other gaps for the report.
2. **Generate test cases** (`generate-test-cases`, `test-case-generation`).
   Send the complete analysis, including the requirement findings, the
   edge/exception guidance, and unresolved questions. Ask the worker to turn
   defined edge and exception cases into test cases and record undefined
   behavior in `coverage_notes`. Collect `test_cases` and `coverage_notes`.
   Check that case IDs are unique and point to known requirement IDs via
   `requirement_ids`.
3. **Execute test cases** (`execute-test-cases`, `test-execution`).
   Send the case IDs in a natural-language instruction, for example "Execute
   TC-001 and TC-002", keeping the generated order. The worker allocates its
   own simulated device and the execution tool looks it up, so do not send an
   IP address or wrap the request in JSON. Capture the mock `run_id` values it
   returns, grouped by test-case file.
4. **Analyze results** (`analyze-results`, `test-result-analysis`).
   Ask the worker to analyze the saved mock results. Do not send case or run
   IDs: the worker lists `workspace/test_cases/` and `workspace/test_results/`
   itself. Use its totals, pass rate, and failed-case evidence in the report.

If a worker fails or returns unusable output, stop at that stage and report
the missing evidence. A simulated failed case is a valid result when the run
and its log analysis complete. Report these failures as simulated outcomes.

## Request Human Confirmation

After all four steps complete with usable results, call `ask_user` with one
question and `multi_select: false`. Include the mock run ID, totals, pass rate,
key failed cases and any coverage gaps in the question. Ask whether the demo
run meets the user's expectations. Offer options equivalent to **Confirm**
and **Needs revision** in the user's language. Wait for the response before
finalizing.

On resume, report the simulated results and the user's review decision with
any feedback they provided. Preserve completed steps unless the user asks to
rerun them.
