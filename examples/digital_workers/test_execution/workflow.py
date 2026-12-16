from pathlib import Path

from agno.workflow import Step, Workflow
from agno.workflow.types import StepInput

from ..config import DATABASE_DIR, create_worker_db
from .agent import create_agent
from .tools import acquire_test_device, release_test_device

EXECUTION_STEP_NAME = "执行测试用例"


def return_execution_result(step_input: StepInput) -> str:
    """Return the execution step's output as the workflow output."""
    execution = step_input.get_step_output(EXECUTION_STEP_NAME)
    if execution is None or execution.content is None:
        raise ValueError(f"Step {EXECUTION_STEP_NAME!r} produced no output.")
    return str(execution.content)


def create_workflow(data_dir: Path = DATABASE_DIR) -> Workflow:
    """Create the four-step test-device execution workflow."""
    execution_agent = create_agent(data_dir)

    return Workflow(
        id="test-execution",
        name="Test Execution Workflow",
        description=(
            "Allocate a simulated device, execute the requested cases, release the "
            "device, and return the execution result."
        ),
        db=create_worker_db("test-execution-workflow", data_dir),
        steps=[
            Step(
                name="申请测试设备",
                description=(
                    "Allocate a simulated test device and hand the execution request "
                    "to the execution agent."
                ),
                executor=acquire_test_device,
            ),
            # An agent step streams its own run: with stream=True the workflow
            # forwards the agent's content and tool-call events to the requester.
            # Agno replaces an agent step's message with the previous step's
            # output, so the device step forwards the natural-language request.
            Step(
                name=EXECUTION_STEP_NAME,
                description="Run the requested test cases with the execution agent.",
                agent=execution_agent,
            ),
            Step(
                name="释放测试设备",
                description="Release the simulated test device after execution.",
                executor=release_test_device,
            ),
            Step(
                name="返回执行结果",
                description="Return the execution result as the workflow output.",
                executor=return_execution_result,
            ),
        ],
        telemetry=False,
    )
