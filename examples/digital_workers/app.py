from pathlib import Path

from agno.os import AgentOS

from .config import DATABASE_DIR
from .requirements_analysis.agent import create_agent as create_requirements_analyst
from .test_case_generation.agent import create_agent as create_case_generator
from .test_execution.workflow import create_workflow as create_test_execution_workflow
from .test_result_analysis.agent import create_agent as create_result_analyst


def create_agent_os(data_dir: Path = DATABASE_DIR) -> AgentOS:
    return AgentOS(
        id="qa-digital-workers",
        name="QA Digital Workers",
        agents=[
            create_requirements_analyst(data_dir),
            create_case_generator(data_dir),
            create_result_analyst(data_dir),
        ],
        workflows=[create_test_execution_workflow(data_dir)],
        telemetry=False,
    )


if __name__ == "__main__":
    agent_os = create_agent_os()
    agent_os.serve(app=agent_os.get_app(), host="0.0.0.0")
