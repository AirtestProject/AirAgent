# Examples

Minimal, runnable examples that show how to use QA Agent without deploying the full
web application.

- [Digital workers](digital_workers/README.md) — three standalone Agno agents
  and one test-execution workflow for requirements, cases, mock execution, and results.
- QA demo workflow skill — guides the orchestration service's main agent through
  those four workers and a final human review. Available in
  [English](skills/orchestration-demo/SKILL.md) and
  [Chinese](skills/orchestration-demo-zh/SKILL.md).

## Register the Demo Workers

After the [demo workers](digital_workers/README.md#run-locally) are running, add
all four to the `_demo` project with the registration script:

```sh
export QA_AGENT_BASE_URL=http://localhost
export QA_AGENT_TOKEN=<personal-token>
python examples/register_demo_workers.py
```

On PowerShell, set the same variables with `$env:QA_AGENT_BASE_URL` and
`$env:QA_AGENT_TOKEN`. Copy the token from the platform's user menu. Run with
`--dry-run` first to print the registration targets without changing the
platform.

The script is idempotent: it creates missing workers and updates the fields it
manages on later runs. Use the token of the user who first registered the
workers, or a system administrator token, so later runs are allowed to update
them. A worker with the same name in another project is reported as an error
because worker names are global.

The script registers `<worker-base-url>/agents/<agent-id>` for the three agents
and `<worker-base-url>/workflows/test-execution` for the workflow. The default
base URL is `http://127.0.0.1:7777`; pass `--workers-base-url` when the platform
must reach the workers through another host or port. That URL must be reachable
from the orchestration service, and the execution and result-analysis workers
must share one demo instance so they see the same mock logs. Worker IDs are used
as display names so the main agent can match them.

## Run the QA Demo Workflow

1. Start the [demo workers](digital_workers/README.md#run-locally) and
   [register them](#register-the-demo-workers) in the `_demo` project.
2. Publish `orchestration-demo` (English) or `orchestration-demo-zh` (Chinese)
   through your configured skills provider. If it takes a ZIP package, put
   `SKILL.md` at the archive root. Select the skill and all four demo workers
   for the same orchestration session, enter the request through the main
   agent, and keep human feedback enabled.
3. Try this request in that session. Use the name of the skill you selected.

   > Use `orchestration-demo` to test this requirement. A user can save a
   > display name of 1 to 40 characters and see it after reloading the profile.
   > Empty names and names longer than 40 characters are rejected without
   > replacing the saved name.

The main agent runs the four stages in order and pauses for your review of the
simulated results. Choose **Confirm** or **Needs revision** to resume the run.
