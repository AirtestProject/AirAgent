from pathlib import Path

from agno.agent import Agent

from ..config import DATABASE_DIR, create_worker
from .prompts import INSTRUCTIONS
from .tools import (
    list_test_cases,
    list_test_results,
    read_test_case,
    read_test_result,
    save_test_report,
)


def create_agent(data_dir: Path = DATABASE_DIR) -> Agent:
    return create_worker(
        worker_id="test-result-analysis",
        name="Test Result Analysis",
        instructions=INSTRUCTIONS,
        worker_tool=[
            list_test_cases,
            list_test_results,
            read_test_case,
            read_test_result,
            save_test_report,
        ],
        data_dir=data_dir,
    )
