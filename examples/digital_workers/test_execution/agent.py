from pathlib import Path

from agno.agent import Agent

from ..config import DATABASE_DIR, create_worker
from .prompts import INSTRUCTIONS
from .tools import execute_test_case, list_test_cases, read_test_case


def create_agent(data_dir: Path = DATABASE_DIR) -> Agent:
    """Create the agent that executes test cases inside the workflow."""
    return create_worker(
        worker_id="test-execution-agent",
        name="Test Case Executor",
        instructions=INSTRUCTIONS,
        worker_tool=[list_test_cases, read_test_case, execute_test_case],
        data_dir=data_dir,
    )
