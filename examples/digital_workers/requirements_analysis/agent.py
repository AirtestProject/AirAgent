from pathlib import Path

from agno.agent import Agent

from ..config import DATABASE_DIR, create_worker
from .prompts import INSTRUCTIONS
from .tools import read_design_document


def create_agent(data_dir: Path = DATABASE_DIR) -> Agent:
    return create_worker(
        worker_id="requirements-analysis",
        name="Requirements Analysis",
        instructions=INSTRUCTIONS,
        worker_tool=read_design_document,
        data_dir=data_dir,
    )
