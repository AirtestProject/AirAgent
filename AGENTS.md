# Repository Guidelines

This is the public AirAgent monorepo. Everything committed here may be published;
never add internal-only information.

## Layout

- `frontend/`, `backend/`, `orchestration_service/`: self-contained components.
  Each owns its dependencies, lock file, Dockerfile, tests, `README.md`, and
  `AGENTS.md`.
- `deploy/`: deployment combinations, environment templates, and Kubernetes
  manifests.
- `docs/`: product-level documentation (installation, deployment, architecture,
  configuration, contributing).
- `examples/`: minimal runnable examples.
- The repository root intentionally has no `pyproject.toml` or `package.json`.

## Working in a component

Read the component `AGENTS.md` and `README.md` before changing code. Run dependency
installation, builds, and tests inside the component directory. Components must not
import code from a sibling component; communicate through API contracts instead.

## Public-content rules

- Do not commit secrets, tokens, certificates, connection strings, real internal
  hostnames, IP addresses, or URLs, employee or customer data, production logs, or
  production samples.
- Do not reference private package registries or private container images.
- Optional integrations must be disabled by default. When disabled, do not construct
  clients, read integration addresses, or open network connections. When enabled
  without complete configuration, fail fast with a clear error.
- Commit messages use English Conventional Commits with ASCII characters and no
  internal ticket IDs, URLs, or personal information.
- Every commit requires a DCO sign-off (`git commit -s`).

## Checks before opening a pull request

- The affected component builds and its tests pass.
- Documentation and configuration references are updated.
- New dependencies are compatible with Apache-2.0 and recorded in
  `THIRD-PARTY-NOTICES`.
- The diff contains no sensitive information.

## Documentation

Product-level docs live in `docs/`; component implementation and operations docs
live in the component's `docs/` directory. Community files and READMEs are written
in English.
