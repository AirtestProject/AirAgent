# QA Agent

[简体中文](README.zh-cn.md)

**QA-Agent was originally developed for game testing, but it can be used in any scenario that requires multiple agents to work together.**

QA Agent is an open-source platform for building and running multi-agent workflows.
A web frontend and backend manage sessions, tasks, and human-in-the-loop (HITL)
runs; an orchestration service plans work, calls agents and tools, and streams
progress over Server-Sent Events (SSE).

## Demo

The demo follows one requirement through a complete run in the web interface: the
orchestrator splits it into steps, delegates each step to a digital worker, and
streams progress in real time. The run ends with a human acceptance decision.

https://github.com/user-attachments/assets/75fe19ac-7624-4fe2-a4cd-aa879680c493

[Watch or download the demo video (4:14, MP4)](assets/videos/orchestration_demo.mp4)

The flow below covers the full orchestration, from requirements analysis to human
acceptance:

![Execution flow of the demo run: requirements analysis, test case generation, test execution, result analysis, and human acceptance](assets/images/execution_flow.png)

## Components

| Directory | Component | Stack | Runtime roles | Build and test |
| --- | --- | --- | --- | --- |
| `frontend/` | Web frontend | Angular 17, ng-zorro-antd, Tailwind CSS | web | see [`frontend/README.md`](frontend/README.md) |
| `backend/` | Web backend | Django 4.2, Django REST Framework, Celery, Channels | web, worker, beat | see [`backend/README.md`](backend/README.md) |
| `orchestration_service/` | Orchestration service | Python 3.12, Agno, FastAPI | execution, read-only | see [Deployment](docs/deployment.md) |

Each component is self-contained: it owns its dependency manifest, lock file,
Dockerfile, tests, and component documentation, and it does not import code from a
sibling component. `deploy/`, `docs/`, and `examples/` hold product-level resources.

## Quick start

The full-stack Compose setup in `deploy/docker` runs QA Agent on a single host.
It uses one application image and starts PostgreSQL, Redis, and Consul alongside
it. The first browser run uses GitHub OAuth and an OpenAI-compatible model
provider. [Getting started](docs/getting-started.md) ·
[简体中文](docs/getting-started.zh-cn.md)

## Key features

- **Orchestrate multiple digital workers in one run.** Submit a task in natural
  language. The orchestrator breaks it into steps, delegates them to workers
  based on their capabilities, and combines their outputs. Independent steps can
  run in parallel, and dependent steps use results from earlier steps.
- **Connect and reuse digital workers.** Register independently deployed Agno
  agents and workflows as digital workers. Combine workers with different
  specialties in one run and reuse them across tasks.
- **Reuse procedures with skills.** With a skills provider configured, attach
  skill packages to a run to give the orchestrator reusable instructions and
  reference material, such as a test review checklist.
- **Automate scheduled runs and follow-up work.** Schedule one-time or recurring
  tasks with selected digital workers and review their run history. You can also
  configure a designated worker to process a run's final output automatically
  after the run ends.
- **Track execution live.** Follow the plan, step status, and results in the web
  interface as execution events stream over Server-Sent Events (SSE). Runs can
  continue in the background, and API clients can replay missed events after
  reconnecting.
- **Pause for human input or review.** A run can pause when a step needs input
  or approval and resume after you respond.
- **Fork a session to try a different approach.** Copy a completed session's
  conversation history into an independent branch and continue from there.

In a QA workflow, a requirements worker identifies what to verify, a test design
worker turns those findings into test cases, an execution worker runs the cases,
and a results analysis worker uses the outcomes to prepare a test report for
review. QA Agent coordinates the handoffs within a single run.

## Documentation

- [Getting started](docs/getting-started.md)
- [Architecture](docs/architecture.md)
- [Configuration](docs/configuration.md)
- [Deployment](docs/deployment.md)
- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)

## Optional integrations

Some integrations with external or organization-specific systems are optional and
disabled by default. When disabled, the services do not construct clients, read
integration addresses, or open connections. Enabling an integration without its
required configuration fails fast at startup instead of silently falling back to a
default address. See [Configuration](docs/configuration.md).

## License

Apache License 2.0. See [LICENSE](LICENSE), [NOTICE](NOTICE), and
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES).
