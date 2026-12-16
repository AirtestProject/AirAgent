# coding=utf-8
"""会话新一轮触发事件的产出辅助。

## 为什么单独成模块

``orchestration_workflow.py`` 已超过 5000 行，而"取触发信息、构建
``SessionRunTriggered`` 事件"是一段相对独立、可直接单测的逻辑。放在独立模块里可以让
workflow 层只保留少量调用代码。

本模块只依赖 ``schema.workflow_events`` / ``utils.session_run_trigger`` 与 agno 日志，
不 import workflow 层，避免与 ``orchestration_workflow`` 形成环。

## 触发信息从哪来

``agent_mailbox.wakeup._adrive`` 在驱动 run 前把触发信息登记到
``utils.session_run_trigger`` 的进程内注册表（``run_id`` 键控），workflow 在事件流
首部 **一次性 pop**。不走 ``run_context.metadata``：``/runs`` 的 metadata 来自
``request.state.metadata``，存在被普通请求注入同名键、伪造本事件的风险；注册表只有
同进程的 mailbox 唤醒驱动能写，HTTP 请求无法触达。

``run_input`` **不**走注册表：它直接取 ``workflow_run_response.input``，与 run 行落库
的 ``input`` 同源，避免两处口径漂移。

## 为什么本模块只构建、不写入（agno 3.x）

agno 3.1.2 删除了 ``Workflow.aemit_custom_event``：执行循环内的 ``_handle_event``
只负责落库（把事件追加到 ``workflow_run_response.events``），**不做传输**；事件流写入由
消费方对每个 yield 出来的事件调 ``_apublish_stream_event`` 完成。因此本模块只负责构建
事件，由 ``OrchestrationWorkflow._aexecute_stream`` 先调 ``self._handle_event`` 记入 run
事件列表，再把事件 yield 给消费方发布（详见 ``AGENTS.md`` 的"执行循环不做传输"）。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import log_info, log_warning

from schema.workflow_events import build_session_run_triggered_event
from utils.session_run_trigger import pop_session_run_trigger


def emit_session_run_triggered_event(
    workflow: Any,
    *,
    session_id: str | None,
    run_id: str | None,
    workflow_run_response: Any,
) -> Any | None:
    """构建一条 ``SessionRunTriggered`` 事件，供调用方置为事件流首条。

    调用方（``OrchestrationWorkflow._aexecute_stream``）必须在消费父事件流之前调用本函数：
    这样本事件是索引 0，``WorkflowStarted`` 必然是索引 1。调用方随后负责
    ``_handle_event``（记入 ``workflow_run_response.events``，落库）与 yield（交给消费方
    发布到事件流）。

    本函数是**尽力而为**的：注册表缺失、run 输入不是字符串、事件构建抛出普通异常时都
    只记告警并返回 None，绝不中断 run。

    Args:
        workflow: 承载事件的 workflow（提供 ``id`` / ``name``）。
        session_id: 当前 run 的 workflow session_id。
        run_id: 当前 run 的标识（也是注册表的键）。
        workflow_run_response: 当前 run 的输出对象；其 ``input`` 即事件里的 ``run_input``。

    Returns:
        构建好的事件对象；未产出（无触发登记、run 输入不是字符串、构建失败）时返回 None。
    """
    try:
        trigger = pop_session_run_trigger(run_id)
        if trigger is None or workflow_run_response is None:
            return None

        run_input = getattr(workflow_run_response, "input", None)
        if not isinstance(run_input, str) or not run_input:
            # mailbox 唤醒 run 的输入恒为非空渲染文本；非字符串/空串说明调用方用错了通道。
            # 不能用 str() 伪造：那会与落库的 run input 不一致，破坏事件契约。
            log_warning(
                "SessionRunTriggered 跳过：run input 不是非空字符串 "
                f"run_id={run_id} type={type(run_input).__name__}"
            )
            return None

        event = build_session_run_triggered_event(
            run_id=run_id or getattr(workflow_run_response, "run_id", None),
            session_id=session_id or getattr(workflow_run_response, "session_id", None),
            workflow_id=getattr(workflow, "id", None),
            workflow_name=getattr(workflow, "name", None),
            trigger_source=trigger["trigger_source"],
            run_input=run_input,
            origin=trigger["origin"],
        )
    except Exception as exc:  # noqa: BLE001 - 触发事件失败不得阻断 run
        log_warning(f"SessionRunTriggered 产出失败（不影响 run）run_id={run_id}: {exc}")
        return None

    log_info(
        "SessionRunTriggered 已构建 "
        f"run_id={run_id} trigger_source={trigger['trigger_source']} "
        f"input_chars={len(run_input)}"
    )
    return event


__all__ = ["emit_session_run_triggered_event"]
