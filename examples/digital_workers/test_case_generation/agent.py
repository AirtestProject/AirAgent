from pathlib import Path

from agno.agent import Agent

from ..config import DATABASE_DIR, create_worker
from .prompts import INSTRUCTIONS
from .tools import read_design_document, save_test_cases, validate_test_cases


def create_agent(data_dir: Path = DATABASE_DIR) -> Agent:
    return create_worker(
        worker_id="test-case-generation",
        name="Test Case Generation",
        instructions=INSTRUCTIONS,
        worker_tool=[read_design_document, save_test_cases, validate_test_cases],
        data_dir=data_dir,
    )
