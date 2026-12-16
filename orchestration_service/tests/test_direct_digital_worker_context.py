"""数字员工直连上下文与结果格式化回归测试。"""

from types import SimpleNamespace

from agno.run.base import RunStatus

from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
from workflow.orchestration_workflow import OrchestrationWorkflow


def _step_input_with_previous_direct_run(
    *,
    agent_id: str = "worker-a",
    output: str = "上一员工的执行结果",
) -> SimpleNamespace:
    """构造包含上一轮直连结果的最小 StepInput 替身。"""
    previous_run = SimpleNamespace(
        status=RunStatus.completed,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={
                    "is_direct_routing": True,
                    "agent_id": agent_id,
                    "digital_workers": [],
                },
            ),
            SimpleNamespace(step_name="loop_execute", content=output),
        ],
    )
    return SimpleNamespace(
        workflow_session=SimpleNamespace(runs=[previous_run]),
    )


def test_reads_previous_direct_worker_and_output() -> None:
    """数字员工切换时仍能读取上一员工及其最终输出。"""
    step_input = _step_input_with_previous_direct_run()

    assert OrchestrationWorkflow._get_previous_direct_agent_id(step_input) == "worker-a"
    assert (
        OrchestrationWorkflow._get_last_direct_worker_output(step_input)
        == "上一员工的执行结果"
    )


def test_direct_result_formatting_keeps_existing_user_output() -> None:
    """内联格式化保持单值成功结果和失败提示的既有语义。"""
    assert (
        DigitalWorkerProxyAgent._format_direct_result(
            status="SUCCESS",
            payload={"answer": "执行完成"},
        )
        == "执行完成"
    )
    assert (
        DigitalWorkerProxyAgent._format_direct_result(
            status="FAILED",
            error_message="远程服务不可用",
        )
        == "任务执行失败：远程服务不可用"
    )
