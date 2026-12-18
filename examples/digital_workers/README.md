# QA Digital Workers

Three independently callable Agno agents and one Agno workflow demonstrate how to define a role in
`prompts.py`, implement a typed tool in `tools.py`, and register both in
`agent.py`. Each `create_agent()` factory builds an `OpenAILike` model.
`app.py` exposes the workers through AgentOS.

| Agent ID | Input | Tool and output |
| --- | --- | --- |
| `requirements-analysis` | Requirement ID | Reads the matching document under `assets/design_docs/` and returns a two-part natural-language analysis: testable behaviors plus ambiguity/incompleteness/conflict findings, then edge/exception test guidance for case generation. |
| `test-case-generation` | Requirement ID | Reads the design document, saves grouped XML cases, and validates required fields. |
| `test-execution` workflow | Natural-language request naming test case IDs | Allocates a simulated device, runs the execution agent while streaming its tool calls and output, releases the device, and returns the execution agent's result. |
| `test-result-analysis` | No IDs required; saved artifacts in `workspace/` (optional case or run IDs to narrow scope) | Lists saved cases and result logs, reads them, then saves a Markdown report. |

## Run Locally

With Python 3.12 or later, run this from the repository root in a virtual environment.

```sh
python -m pip install -r examples/digital_workers/requirements.txt
```

Set `OPENAI_BASE_URL` to an OpenAI-compatible API base URL and `OPENAI_API_KEY`
to the corresponding credential. The provider must support Chat Completions
tool calling. Set `OPENAI_MODEL_ID` if your provider uses a model ID other than
`gpt-6-luna`.

```sh
python -m examples.digital_workers.app
```

Open the [API docs](http://127.0.0.1:7777/docs). Use
`POST /agents/{agent_id}/runs` for the three agents and
`POST /workflows/{workflow_id}/runs` for the test-execution workflow. Put the
input in the form field `message`. Keep `stream` at `true` to follow the run as
Server-Sent Events: the execution step is an agent step, so its tool calls and
content reach the caller while it runs. Set `stream` to `false` to wait for the
final result only. All four workers accept natural-language input.

## Register with AirAgent

See [Register the demo workers](../README.md#register-the-demo-workers) to add
all four workers to the `_demo` project with the registration script.

## Assets and Workspace

The workers read design documents from `assets/design_docs/` by requirement ID,
for example `D001.md`. All workers share `demo.db` alongside `app.py` for
session and run data. The `workspace/` directory contains generated artifacts:

- `workspace/test_cases/` stores generated XML cases.
- `workspace/test_results/` stores simulated `.log` files.
- `workspace/test_reports/` stores Markdown reports. Report paths returned by the tool are relative to `workspace/`.

The result-analysis agent lists `workspace/test_cases/` and
`workspace/test_results/` itself, so callers do not need to send case or run
IDs. It analyzes every saved artifact unless the request names specific cases or
runs to narrow the scope. Each result log is matched to its case by the recorded
test case ID or, for older logs, by the case ID in the action text.

Send a natural-language request as `message` to the `test-execution` workflow,
for example:

```text
Execute TC-001 and TC-002.
```

The workflow allocates a simulated device and records its address, `192.0.2.10`,
for the rest of the run. Agno replaces an agent step's message with the previous
step's output, so the allocation step returns the caller's request together with
the device address, and the execution agent receives the original request. The
execution agent can list every saved case with `list_test_cases`, reads each
requested XML case, turns its steps into an action, and calls `execute_test_case`
with the case ID and action. The tool looks up the allocated device itself and
records the test case ID and file in each simulated result log, so the model
never passes an IP address. The agent lists the run IDs under their test-case
file in its summary. The final step returns that summary as the workflow
response, and the device is released before the summary is returned.
