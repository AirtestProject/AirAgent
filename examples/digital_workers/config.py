from collections.abc import Callable
from os import getenv
from pathlib import Path
from typing import Any

from agno.agent import Agent
from agno.db.sqlite import SqliteDb
from agno.models.openai.like import OpenAILike
from agno.tools.function import Function

DATABASE_DIR = Path(__file__).resolve().parent


def create_worker_db(worker_id: str, data_dir: Path) -> SqliteDb:
    """Use separate session tables because a workflow and its agent share a session ID."""
    return SqliteDb(
        id=f"{worker_id}-db",
        db_file=str(data_dir / "demo.db"),
        session_table=f"agno_{worker_id.replace('-', '_')}_sessions",
    )


def create_worker(
    *,
    worker_id: str,
    name: str,
    instructions: str,
    worker_tool: Callable[..., Any] | Function | list[Callable[..., Any] | Function],
    data_dir: Path,
) -> Agent:
    base_url = getenv("OPENAI_BASE_URL", "").strip()
    api_key = getenv("OPENAI_API_KEY", "").strip()
    if not base_url or not api_key:
        raise ValueError(
            "Set OPENAI_BASE_URL and OPENAI_API_KEY before starting a worker."
        )

    return Agent(
        id=worker_id,
        name=name,
        model=OpenAILike(
            id=getenv("OPENAI_MODEL_ID", "gpt-6-luna").strip(),
            base_url=base_url,
            api_key=api_key,
        ),
        db=create_worker_db(worker_id, data_dir),
        instructions=instructions,
        tools=worker_tool if isinstance(worker_tool, list) else [worker_tool],
        telemetry=False,
    )
