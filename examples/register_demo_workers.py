#!/usr/bin/env python3
"""Register the four QA demo digital workers in the ``_demo`` project.

The demo app in ``examples/digital_workers`` exposes three agents and one
workflow through AgentOS. QA Agent reaches them through digital-worker records,
so start the demo app first and then run this script against the platform that
should orchestrate it.

Set the platform address and a personal access token, then run from the
repository root:

    QA_AGENT_BASE_URL=http://localhost \
    QA_AGENT_TOKEN=<personal-token> \
    python examples/register_demo_workers.py

Pass ``--workers-base-url`` when QA Agent reaches the workers through a host or
port other than ``http://127.0.0.1:7777``. The script is idempotent: it creates
missing workers and updates the fields it manages on existing ones. A worker
with the same name in another project is reported as an error because worker
names are global.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

PROJECT_NAME = "_demo"
DEFAULT_PLATFORM_URL = "http://localhost"
DEFAULT_WORKERS_URL = "http://127.0.0.1:7777"
DEFAULT_TIMEOUT_SECONDS = 30


@dataclass(frozen=True)
class DemoWorker:
    """One Agno agent or workflow exposed by the demo AgentOS app."""

    agent_id: str
    endpoint: str
    description: str
    sample_prompt: str


DEMO_WORKERS: tuple[DemoWorker, ...] = (
    DemoWorker(
        agent_id="requirements-analysis",
        endpoint="agents",
        description=(
            "Perform requirements analysis for a requirement ID (for example "
            "D001). The worker reads the matching document from its own assets, "
            "so pass only the requirement ID and do not search the workspace "
            "for requirement documents. Returns testable behaviors, "
            "ambiguities, and edge-case guidance for test design."
        ),
        sample_prompt="Analyze requirement D001.",
    ),
    DemoWorker(
        agent_id="test-case-generation",
        endpoint="agents",
        description=(
            "Generate grouped XML test cases for a requirement ID and optional "
            "requirements analysis. The worker reads the design document from "
            "its own assets, so pass the requirement ID instead of searching "
            "the workspace for documents. Saves the cases and validates their "
            "required fields."
        ),
        sample_prompt="Generate test cases for requirement D001.",
    ),
    DemoWorker(
        agent_id="test-execution",
        endpoint="workflows",
        description=(
            "Execute requested test cases by ID in a natural-language request. "
            "The workflow allocates its own simulated device and the worker "
            "reads the saved cases itself, so provide only the case IDs and do "
            "not search the workspace or pass a device address. Returns the run "
            "IDs and mock result logs."
        ),
        sample_prompt="Execute TC-001 and TC-002.",
    ),
    DemoWorker(
        agent_id="test-result-analysis",
        endpoint="agents",
        description=(
            "Analyze the saved test cases and mock execution logs and write a "
            "Markdown test report. The worker discovers and reads the saved "
            "artifacts itself, so callers need not search the workspace or pass "
            "case or run IDs."
        ),
        sample_prompt="Analyze the saved test results.",
    ),
)


class PlatformApiError(RuntimeError):
    """A failed request to the QA Agent platform."""

    def __init__(self, method: str, path: str, status: int, detail: str):
        super().__init__(f"{method} {path} failed: {detail}")
        self.method = method
        self.path = path
        self.status = status
        self.detail = detail


class RegistrationError(RuntimeError):
    """A worker cannot be registered under the demo project."""


class PlatformApi:
    """Minimal client for the digital-worker endpoints used by this script."""

    def __init__(self, base_url: str, token: str, timeout: int):
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._timeout = timeout

    def get_worker(self, name: str) -> dict[str, Any] | None:
        """Return the active worker called ``name``, or ``None`` when missing."""
        path = f"/agent/digital-worker/{quote(name, safe='')}"
        try:
            return self._request("GET", path)
        except PlatformApiError as exc:
            if exc.status == 404:
                return None
            raise

    def create_worker(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/agent/digital-worker", payload)

    def update_worker(self, worker_id: int, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("PATCH", f"/agent/digital-worker/{worker_id}", payload)

    @staticmethod
    def _project_scoped_path(path: str) -> str:
        """Add group_name so project members pass the view's group permission."""
        separator = "&" if "?" in path else "?"
        return f"{path}{separator}{urlencode({'group_name': PROJECT_NAME})}"

    def _request(
        self, method: str, path: str, payload: dict[str, Any] | None = None
    ) -> Any:
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {
            "Accept": "application/json",
            "Authorization": f"Token {self._token}",
        }
        if body is not None:
            headers["Content-Type"] = "application/json"

        request = Request(
            f"{self._base_url}{self._project_scoped_path(path)}",
            data=body,
            headers=headers,
            method=method,
        )
        try:
            with urlopen(request, timeout=self._timeout) as response:
                raw = response.read()
        except HTTPError as exc:
            raise PlatformApiError(
                method, path, exc.code, _read_error_detail(exc)
            ) from exc
        except OSError as exc:
            reason = getattr(exc, "reason", exc)
            raise PlatformApiError(
                method, path, 0, f"cannot reach the platform: {reason}"
            ) from exc

        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise PlatformApiError(
                method, path, 0, "the response is not valid JSON"
            ) from exc


def _read_error_detail(exc: HTTPError) -> str:
    """Turn an error response into one readable line."""
    raw = exc.read()
    if not raw:
        return str(exc.reason or "no response body")
    text = raw.decode("utf-8", errors="replace")
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return text
    if isinstance(payload, dict):
        detail = payload.get("detail") or payload.get("error")
        if detail is not None:
            return (
                detail
                if isinstance(detail, str)
                else json.dumps(detail, ensure_ascii=False)
            )
    return json.dumps(payload, ensure_ascii=False)


def build_worker_payload(worker: DemoWorker, workers_base_url: str) -> dict[str, Any]:
    """Build the registration fields shared by create and update."""
    return {
        "display_name": worker.agent_id,
        "description": worker.description,
        "agent_url": (
            f"{workers_base_url.rstrip('/')}/{worker.endpoint}/{worker.agent_id}"
        ),
        # "Project available" is expressed as a private worker scoped to the
        # demo project. Global visibility would require review and expose the
        # demo workers to every project.
        "visibility": "private",
        "scope_group_names": [PROJECT_NAME],
        "sample_prompt": worker.sample_prompt,
        "worker_type": "default",
    }


def register_worker(
    api: PlatformApi, worker: DemoWorker, workers_base_url: str
) -> tuple[str, int]:
    """Create or update one worker and return ``(action, worker_id)``."""
    payload = build_worker_payload(worker, workers_base_url)
    existing = api.get_worker(worker.agent_id)

    if existing is None:
        payload["name"] = worker.agent_id
        payload["group_name"] = PROJECT_NAME
        created = api.create_worker(payload)
        return "created", _response_id(created, worker.agent_id)

    existing_project = existing.get("group_name")
    if existing_project != PROJECT_NAME:
        raise RegistrationError(
            f"'{worker.agent_id}' is already registered in project "
            f"'{existing_project or 'unknown'}'. Worker names are global; "
            "delete or rename that worker before registering the demo copy."
        )

    updated = api.update_worker(_response_id(existing, worker.agent_id), payload)
    return "updated", _response_id(updated, worker.agent_id)


def _response_id(response: dict[str, Any], worker_name: str) -> int:
    """Extract the worker id or fail with a useful message."""
    try:
        return int(response["id"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RegistrationError(
            f"the platform did not return a valid id for '{worker_name}'"
        ) from exc


def explain_error(error: Exception) -> str:
    """Return a short, actionable explanation for a failed registration."""
    if isinstance(error, RegistrationError):
        return str(error)
    if isinstance(error, PlatformApiError):
        if error.status == 401:
            return "authentication failed; check QA_AGENT_TOKEN"
        if error.status == 403:
            return (
                f"the token user cannot manage digital workers in "
                f"'{PROJECT_NAME}'; use a token for a member of that project "
                "or for a system administrator"
            )
        if error.status == 0:
            return error.detail
        return f"HTTP {error.status}: {error.detail}"
    return str(error)


def _normalize_base_url(value: str, option: str) -> str:
    """Validate and normalize an absolute platform or worker base URL."""
    normalized = value.strip().rstrip("/")
    parsed = urlparse(normalized)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{option} must be an absolute http(s) URL")
    return normalized


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Register the four bundled QA demo workers in the '_demo' project."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  QA_AGENT_BASE_URL=http://localhost QA_AGENT_TOKEN=<token> \\\n"
            "    python examples/register_demo_workers.py\n"
            "  python examples/register_demo_workers.py --dry-run"
        ),
    )
    parser.add_argument(
        "--base-url",
        default=os.getenv("QA_AGENT_BASE_URL", DEFAULT_PLATFORM_URL),
        help=(
            "QA Agent platform base URL (default: QA_AGENT_BASE_URL or "
            f"{DEFAULT_PLATFORM_URL})"
        ),
    )
    parser.add_argument(
        "--token",
        default=os.getenv("QA_AGENT_TOKEN", ""),
        help="QA Agent personal access token (default: QA_AGENT_TOKEN)",
    )
    parser.add_argument(
        "--workers-base-url",
        default=os.getenv("DEMO_WORKERS_BASE_URL", DEFAULT_WORKERS_URL),
        help=(
            "Base URL that QA Agent uses to reach the demo app (default: "
            f"DEMO_WORKERS_BASE_URL or {DEFAULT_WORKERS_URL})"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=f"HTTP timeout in seconds (default: {DEFAULT_TIMEOUT_SECONDS})",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the registration targets without calling the platform",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        platform_url = _normalize_base_url(args.base_url, "--base-url")
        workers_base_url = _normalize_base_url(
            args.workers_base_url, "--workers-base-url"
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.timeout <= 0:
        print("error: --timeout must be positive", file=sys.stderr)
        return 2

    if args.dry_run:
        print(
            f"Would register {len(DEMO_WORKERS)} demo workers in project "
            f"'{PROJECT_NAME}' at {platform_url}:"
        )
        for worker in DEMO_WORKERS:
            payload = build_worker_payload(worker, workers_base_url)
            print(f"  {worker.agent_id:24} {payload['agent_url']}")
        return 0

    token = args.token.strip()
    if not token:
        print(
            "error: set QA_AGENT_TOKEN or pass --token with a personal access token",
            file=sys.stderr,
        )
        return 2

    api = PlatformApi(platform_url, token, args.timeout)
    print(
        f"Registering {len(DEMO_WORKERS)} demo workers in project "
        f"'{PROJECT_NAME}' at {platform_url}"
    )

    failures = 0
    for worker in DEMO_WORKERS:
        payload = build_worker_payload(worker, workers_base_url)
        try:
            action, worker_id = register_worker(api, worker, workers_base_url)
        except Exception as exc:  # one worker must not block the others
            failures += 1
            print(
                f"  FAIL  {worker.agent_id:24} {explain_error(exc)}",
                file=sys.stderr,
            )
        else:
            print(
                f"  OK    {worker.agent_id:24} {action} (id={worker_id}) "
                f"{payload['agent_url']}"
            )

    if failures:
        print(
            f"Registered {len(DEMO_WORKERS) - failures} of "
            f"{len(DEMO_WORKERS)} demo workers; {failures} failed.",
            file=sys.stderr,
        )
        return 1

    print(
        f"Registered all {len(DEMO_WORKERS)} demo workers in project '{PROJECT_NAME}'."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
