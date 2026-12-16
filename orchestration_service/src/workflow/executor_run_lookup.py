"""工作流内嵌执行结果的查找逻辑。"""

from agno.run.agent import RunOutput
from agno.run.team import TeamRunOutput
from agno.run.workflow import WorkflowRunOutput


def find_latest_executor_run(
    workflow_run_response: WorkflowRunOutput,
    executor_run_id: str | None,
) -> RunOutput | TeamRunOutput:
    """按运行标识查找最新快照；标识缺失或没有匹配结果时抛出 ValueError。

    Agno 的 Step 每次暂停或完成都会追加执行结果，同一运行可能有多条快照。
    从末尾查找才能恢复最新消息和工具状态，不能沿用框架从头查找的行为。
    不按暂停状态过滤，避免最新结果已完成时误选更早的暂停快照。
    """
    if executor_run_id:
        for run in reversed(workflow_run_response.step_executor_runs or []):
            if run.run_id == executor_run_id:
                return run
    raise ValueError(f"No executor run found for run ID {executor_run_id}.")
