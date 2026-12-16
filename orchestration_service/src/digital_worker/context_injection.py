# coding=utf-8
"""跨数字员工上下文投递的单一实现（in-band 文本 + out-of-band 载荷）。

本项目有三处"把上一轮/上游的完整产物投给本轮数字员工"的场景，它们对下游员工
MUST 完全同构（员工对投递形式无感知）：

- 直连换员工：下一轮投递上一轮直连员工的终稿（``orchestration_workflow.
  _build_direct_instruction``）；
- follow-up 后置串跑：前置员工终稿投给后置员工（``digital_worker.followup.
  build_followup_instruction``）；
- 会话 post-run：当前会话终稿投给后置员工（``post_run.hook``）。

**投递有两种形式，同一份历史只允许这两种形态**：

1. **in-band（默认）**：拼接进本轮 input 文本，格式为 ``[历史上下文]`` +
   ``[当前任务]``（``build_context_injection``）。无 ``input_schema`` 的员工走这条。
2. **out-of-band**：历史不进 input，而是随 ``session_state`` 的
   ``upstream_context`` 键带外交付（``build_upstream_context``），由数字员工自己
   决定是否使用。**声明了 ``input_schema`` 的员工必须走这条**——远端会先对输入做
   ``validate_input``（字符串必须先能 ``json.loads``），拼接前缀会让原本合法的
   JSON 载荷在模型看到输入之前就报错（``Failed to parse input. Is it a valid JSON
   string?``）。

段落省略规则（design D5）：段落内容为空（或纯空白）时**整段省略**，不留空标题。
post-run 的上游指令默认为空字符串，此时输入只含 ``[历史上下文]``，MUST NOT 出现
空的 ``[当前任务]`` 段。

与引入本能力前的字面量差异：既有调用方在**第二段非空**时输出逐字不变（直连换员工与
follow-up 的现有调用点均传入非空的历史上下文与当前任务）；仅当第二段为空（或纯空白）
时，旧实现会留下一个空的 ``[当前任务]`` 段，本实现改为整段省略——这是本能力刻意要求
的行为，不是格式漂移。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import log_warning

# 段落标题：与既有跨员工注入格式完全一致，MUST NOT 变更（历史证据、提示词与
# 数字员工侧的理解都以它为准）。
HISTORY_HEADER = "[历史上下文]"
TASK_HEADER = "[当前任务]"

# 带外上游上下文的会话状态键。**改名等于契约破坏**：远端按此键读历史。
#
# 键名刻意不以 ``_`` 开头：它必须随 ``digital_worker.request_context.remote_session_state``
# 的默认规则（非下划线键透传）下发。远端读取面是 ``session_state["upstream_context"]``。
UPSTREAM_CONTEXT_SESSION_KEY = "upstream_context"


def build_context_injection(history: str = "", task: str = "") -> str:
    """按既有跨员工注入格式拼接输入文本（空段落整段省略）。

    Args:
        history: ``[历史上下文]`` 段内容（上游员工/上一轮的完整产物）。
        task: ``[当前任务]`` 段内容（本轮指令）。

    Returns:
        str: 拼接后的指令文本；两段都为空时返回空字符串。
    """
    sections: list[str] = []
    if isinstance(history, str) and history.strip():
        sections.append(f"{HISTORY_HEADER}\n{history}")
    if isinstance(task, str) and task.strip():
        sections.append(f"{TASK_HEADER}\n{task}")
    return "\n\n".join(sections)


def build_upstream_context(content: Any = None) -> dict[str, str]:
    """构造带外上游上下文载荷（单键 ``content``）。

    载荷**整份覆盖**下发：远端对 ``session_state`` 的合并语义是"dict 递归合并、
    非 dict（含 str）整份替换"，因此每次远程调用都必须带上 ``content`` 键——省略键
    只会让上一轮的内容残留在远端会话里，被本届无关员工读到。无历史时写空串（而不是
    省略键），读侧据"空串"判定没有可用的上游历史。

    Args:
        content: 上游（上一轮直连数字员工）的终稿正文；非字符串或 None 一律按空串处理。

    Returns:
        dict[str, str]: ``{"content": <终稿正文>}``；无历史时为 ``{"content": ""}``。
    """
    return {"content": content if isinstance(content, str) else ""}


def resolve_consumer_input_schema(agent_info: Any) -> dict[str, Any] | None:
    """读取消费方数字员工声明的输入契约（``AgentInfo.input_schema``）。

    契约决定跨员工历史的投递形式（见模块 docstring）：声明了契约时必须走带外，
    未声明时保持 in-band 拼接的既有行为。

    **fail-open**：信息拿不到（属性读取异常、取值形态漂移）时按"未声明契约"处理，
    并记一条线索日志——宁可退回旧的拼接行为，也不因为一份读不到的契约改变投递方式
    （改错方向的代价是"输入合法但丢历史"，而 fail-closed 会让无契约员工的输入凭空
    变成 JSON 要求）。

    Args:
        agent_info: 消费方员工的 ``AgentInfo``（或测试替身）。

    Returns:
        dict[str, Any] | None: 非空契约字典；未声明、空字典或拿不到时返回 None。
    """
    try:
        schema = getattr(agent_info, "input_schema", None)
    except Exception as exc:  # noqa: BLE001 - 契约只服务投递方式选择，绝不外抛
        log_warning(
            f"input_schema 读取失败，按未声明契约处理（fail-open）: "
            f"{type(exc).__name__}: {exc}"
        )
        return None
    if schema is None:
        return None
    if not isinstance(schema, dict) or not schema:
        log_warning(
            f"input_schema 取值形态异常，按未声明契约处理（fail-open）: "
            f"{type(schema).__name__}"
        )
        return None
    return schema
