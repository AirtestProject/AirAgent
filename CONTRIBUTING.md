# Contributing to AirAgent

Thank you for helping improve AirAgent. This guide describes the contribution
workflow and the rules that keep the public repository independent of any private
environment.

## Code of conduct

By participating, you agree to follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## Before you start

- Open an issue before a large change so maintainers can confirm scope and design.
- Do not report security vulnerabilities in a public issue; follow
  [SECURITY.md](SECURITY.md).
- Do not include secrets, tokens, certificates, real internal hostnames or IP
  addresses, employee or customer data, production logs, or links to private
  systems in code, tests, documentation, issues, or pull requests.

## Development workflow

1. Fork the repository and create a branch named `feat/<slug>`, `fix/<slug>`, or
   `docs/<slug>`.
2. Make a focused change. Keep one logical change per pull request.
3. Add or update tests and documentation.
4. Sign off every commit (see DCO below).
5. Open a pull request using the template, and link the related issue.

Component-specific setup and test commands are in each component README:

- [`frontend/README.md`](frontend/README.md)
- [`backend/README.md`](backend/README.md)
- [`orchestration_service/README.md`](orchestration_service/README.md)

Components are self-contained. Do not import code from a sibling component; use an
API contract instead. Product-level documentation belongs in `docs/`, while
implementation and operations documentation for a component belongs in that
component's `docs/` directory.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```text
<type>(<scope>): <subject>

<optional body>

<optional footer>
```

- `type`: `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`,
  or `revert`.
- `scope`: optional; use `frontend`, `backend`, `orchestration_service`, `deploy`,
  `docs`, `ci`, or `release`.
- `subject`: English, imperative mood, lower case except proper nouns, no trailing
  period, at most 72 characters.
- `body`: optional English text wrapped at 100 characters.
- `footer`: reference public issues or pull requests, for example `Refs: #42`.

Commit messages must contain only ASCII visible characters. Do not include internal
ticket numbers, internal URLs, internal branch names, or personal information.

Example:

```text
feat(orchestration_service): add session archiving

Allow users to archive completed sessions without deleting their history.

Refs: #42
```

## Developer Certificate of Origin (DCO)

Every commit must carry a `Signed-off-by` line that matches the commit author:

```sh
git commit -s
```

or, for an existing branch:

```sh
git rebase --signoff main
```

The sign-off certifies that you have the right to submit the contribution under the
project license. Do not sign on behalf of another person. Maintainers preserve the
sign-off when merging.

The project uses the
[Developer Certificate of Origin 1.1](https://developercertificate.org/) and does
not require a contributor license agreement. By contributing, you agree that your
contribution is licensed under the Apache License 2.0.

## Pull request checklist

- [ ] The change is focused and linked to an issue when applicable.
- [ ] Tests cover the change, and the affected component's checks pass.
- [ ] Documentation is updated when behavior or configuration changes.
- [ ] New dependencies are compatible with Apache-2.0 distribution and are recorded
      in `THIRD-PARTY-NOTICES`.
- [ ] Every commit has a DCO sign-off.
- [ ] The change contains no secrets, private addresses, or personal data.
- [ ] The change contains no code copied from a project with an incompatible license.

Maintainers review pull requests and may ask for changes. Ordinary pull requests are
merged with a squash merge; release pull requests preserve their prepared commits.
