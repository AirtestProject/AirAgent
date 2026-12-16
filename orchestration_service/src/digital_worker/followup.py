# coding=utf-8
"""数字员工后置串跑（follow-up）共享辅助模块。

职责（编排与直连两条途径共用，保证语义只有一份实现）：

- 后置员工解析与可用性判定（未注册 / 非 ENABLED / proto 非数字员工 /
  visible_scope 越界 → 统一视为"后置不可用"，产出用户可见提示信息）。
- **单跳展开**：仅对"本次被直接启动/编排到的员工"读取 ``follow_up_worker_id``；
  由展开引入的合成步骤不再递归展开（A→B、B→C 只跑 B，不存在多级链与执行环）。
- 编排计划的确定性展开（``expand_plan_follow_ups``）：写入计划后按稳定
  step_id ``followup::{前置step_id}`` 幂等合成步骤、清理孤儿、下游依赖改挂串行。
- follow-up 输入物化：复用既有跨员工 ``[历史上下文]`` 注入模式（见
  ``workflow/orchestration_workflow._build_loopagent_session_state`` 中员工切换
  的同款拼接），由系统物化、不经 LLM 撰写。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Literal, Optional, Union

from agno.utils.log import log_warning

from schema.agent_info import AgentInfo
from digital_worker.availability import (
    WorkerAvailability,
    WorkerUnavailableReason,
    check_worker_availability,
    normalize_worker_agent,
)
from digital_worker.context_injection import build_context_injection

# 合成步骤的 step_id 前缀与 synthetic 标记值：展开幂等、孤儿清理、校验特判
# 都以这两个常量为判据，MUST NOT 变更格式（持久化在计划快照中）。
FOLLOWUP_STEP_ID_PREFIX = "followup::"
SYNTHETIC_FIELD = "synthetic"
SYNTHETIC_FOLLOW_UP = "follow_up"

# 后置员工 agent_id 的异步解析器：由调用方提供注册表/会话白名单回源实现。
AgentLookup = Callable[[str], Awaitable[Optional[Union[AgentInfo, dict[str, Any]]]]]


def followup_step_id(predecessor_step_id: str) -> str:
    """按稳定格式生成分隔的合成步骤 ID：``followup::{前置step_id}``。"""
    return f"{FOLLOWUP_STEP_ID_PREFIX}{predecessor_step_id}"


def is_followup_step(step: dict[str, Any]) -> bool:
    """判断计划步骤是否为系统合成的 follow-up 步骤。

    双判据（任一命中即是）：``synthetic`` 标记等于 ``follow_up``，或 step_id 带
    ``followup::`` 前缀——后者兜住 LLM 在计划快照中回传时丢失标记的情形。
    """
    if str(step.get(SYNTHETIC_FIELD, "")) == SYNTHETIC_FOLLOW_UP:
        return True
    return str(step.get("step_id", "")).startswith(FOLLOWUP_STEP_ID_PREFIX)


def build_followup_instruction(predecessor_output: str, task_text: str) -> str:
    """按既有跨员工 ``[历史上下文]`` 注入模式物化 follow-up 步骤的执行输入。

    与用户手动切换数字员工时下一轮注入的上员工终稿完全同构
    （``orchestration_workflow._build_loopagent_session_state``），保证后置员工
    对输入格式无感知。格式的单一实现见 ``digital_worker.context_injection``
    （直连换员工、follow-up、会话 post-run 三处共用，杜绝格式漂移）。

    Args:
        predecessor_output: 前置员工的完整终稿文本。
        task_text: 本步骤的当前任务描述（编排=合成步骤 description；直连=用户原始输入）。

    Returns:
        str: ``[历史上下文]`` + ``[当前任务]`` 拼接后的指令文本。
    """
    return build_context_injection(predecessor_output, task_text)


@dataclass
class FollowUpResolution:
    """一次 follow_up 解析的结果。

    Attributes:
        status: ``none``（无 follow_up 配置/按无处理）、``available``（可串跑）、
            ``unavailable``（配置了指向但后置不可用，附用户可见提示）。
        worker: 可用的后置员工完整 ``AgentInfo``（仅 available 时非 None）。
        notice: 不可用时面向用户的提示信息；available/none 时为空串。
    """

    status: Literal["none", "available", "unavailable"]
    worker: Optional[AgentInfo] = None
    notice: str = ""


async def resolve_follow_up_worker(
    predecessor: AgentInfo,
    lookup: AgentLookup,
    *,
    project: str | None = None,
    user_identifier: str | None = None,
) -> FollowUpResolution:
    """解析前置员工的 follow_up 配置，判定后置员工对当前用户是否可串跑。

    不可用判定（对齐 spec"后置员工不可用降级"与 design D9）：
    未在注册表、状态非 ENABLED、``proto`` 非数字员工（AGNO）、或对当前用户
    越出 ``visible_scope``（复用 ``filter_agents_by_visibility`` 规则，
    follow-up 不豁免可见性约束）。任一命中 → unavailable + 用户可见提示。
    判定本身委托 ``digital_worker.availability``（与会话 post-run 共用一份实现），
    本模块只负责 follow-up 场景的提示文案。

    自引用配置（后置 == 前置自身）语义无意义：记录告警并按"无 follow_up"
    处理（spec 单跳语义要求，无用户可见提示）。

    ``follow_up_trigger=always`` 首期按 ``completed`` 处理并告警（design D4
    的裁剪决定），调用方按 completed 准入实现即可，无需区分。

    Args:
        predecessor: 前置（本次直接启动/编排到的）员工。
        lookup: 后置员工 agent_id 的异步解析器。
        project: 当前用户项目名（可见性判定用；None 时不做项目匹配）。
        user_identifier: 当前用户邮箱标识（可见性判定用）。

    Returns:
        FollowUpResolution: 解析结果。
    """
    follow_id = (predecessor.follow_up_worker_id or "").strip()
    if not follow_id:
        return FollowUpResolution(status="none")
    if follow_id == (predecessor.agent_id or "").strip():
        # agno 日志助手第 2 位置参是 center 标志而非 printf 参数，统一预格式化。
        log_warning(
            f"follow_up 自引用配置，按无后置处理：agent_id={predecessor.agent_id}"
            "（follow_up_worker_id 指向自身）"
        )
        return FollowUpResolution(status="none")

    worker = normalize_worker_agent(await lookup(follow_id))
    availability = check_worker_availability(
        worker,
        project=project,
        user_identifier=user_identifier,
    )
    if not availability.available:
        return FollowUpResolution(
            status="unavailable",
            notice=_unavailable_notice(follow_id, _followup_reason_text(availability)),
        )

    if predecessor.follow_up_trigger == "always":
        # design D4/Risks：always 的准入放宽二期落地，首期按 completed 处理并告警。
        log_warning(
            "follow_up_trigger=always 首期按 completed 处理："
            f"agent_id={predecessor.agent_id}"
        )
    return FollowUpResolution(status="available", worker=worker)


def _followup_reason_text(availability: WorkerAvailability) -> str:
    """把统一判定的原因描述映射为 follow-up 场景的既有提示文案。

    仅"非数字员工类型"一句是 follow-up 特有措辞（历史上写的是"可串跑"），
    为保证既有提示文案逐字不变，在此做一次场景化覆盖；其余原因直接复用统一
    判定给出的描述。
    """
    if availability.reason == WorkerUnavailableReason.NOT_DIGITAL_WORKER:
        return "不是可串跑的数字员工类型"
    return availability.detail


def _unavailable_notice(follow_id: str, reason: str) -> str:
    """统一的后置不可用用户可见提示文案（编排/直连两条途径共用）。"""
    return (
        f"[提示] 数字员工 {follow_id} 不可用（{reason}），"
        f"已跳过后置串跑，本次任务不受影响。"
    )


def build_followup_plan_step(
    predecessor_step: dict[str, Any],
    worker: AgentInfo,
    *,
    previous: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """构造合成计划步骤（一等公民普通步骤，供 task_execute_tool 常规执行）。

    字段全部由系统物化：step_id 稳定格式保证重展开幂等；``synthetic`` 标记供
    校验特判与 prompt 语义说明识别；不递归展开由"仅扫描非合成步骤"保证（单跳）。

    Args:
        predecessor_step: 前置计划步骤（已解析 agent_id 的服务端态）。
        worker: 后置员工完整 AgentInfo。
        previous: 上一版计划中同 step_id 的合成步骤（存在且指向同一员工时继承其
            状态与已物化 instruction，保证多次计划更新与重入不重置执行进度）。

    Returns:
        dict[str, Any]: 合成步骤字典（纯 JSON 可序列化，满足 session_state 约束）。
    """
    pred_agent_id = str(predecessor_step.get("agent_id", ""))
    step: dict[str, Any] = {
        "step_id": followup_step_id(str(predecessor_step.get("step_id", ""))),
        "description": (
            f"[系统追加] 数字员工 {pred_agent_id} 的 follow_up 配置要求其后自动串跑 "
            f"{worker.agent_id}；本步骤无需规划、不得改写或删除"
        ),
        "candidate_agent_ids": [worker.agent_id],
        "agent_id": worker.agent_id,
        "status": "pending",
        "depends_on": [str(predecessor_step.get("step_id", ""))],
        SYNTHETIC_FIELD: SYNTHETIC_FOLLOW_UP,
    }
    # 继承旧合成步骤：仅当指向同一后置员工时保留状态与已物化 instruction；
    # LLM 篡改过 agent_id 的旧步骤视为无效，重建为全新 pending 步骤（自愈恢复）。
    if previous is not None and str(previous.get("agent_id", "")) == worker.agent_id:
        step["status"] = str(previous.get("status", "pending"))
        instruction = previous.get("instruction")
        if isinstance(instruction, str) and instruction:
            step["instruction"] = instruction
    return step


async def expand_plan_follow_ups(
    plan_steps: list[dict[str, Any]],
    lookup: AgentLookup,
    *,
    project: str | None = None,
    user_identifier: str | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """编排计划的确定性 follow-up 展开（写入计划后的幂等钩子）。

    语义（design D2）：
    - 只扫描**非合成**步骤（LLM/用户直接编排到的员工步骤），单跳展开；
    - 合成步骤整体重建：旧合成步骤携带状态（同员工），指向已删前置的孤儿合成
      步骤被丢弃，LLM 删除/篡改合成步骤由重建自愈——这使"任意次数、任意顺序
      的重展开收敛到同一形状"（幂等）；
    - 展开成功时把原 ``depends_on`` 含前置 A 的下游步骤改挂到 ``followup::{A}``
      上（A→B→下游串行）；A 本轮未展开（无配置/不可用）时，已改挂的下游引用
      还原回 A 本身，未展开的引用保持原样；
    - 后置不可用不阻断主流程：丢弃合成、记录用户可见提示。

    Args:
        plan_steps: 本次写入的规范化计划步骤（已解析 agent_id，不含本轮合成步骤
            也可以——内部会先剔除旧合成步骤再重建）。
        lookup: agent_id → AgentInfo 的异步解析器。
        project: 当前用户项目名（可见性判定）。
        user_identifier: 当前用户邮箱标识（可见性判定）。

    Returns:
        tuple[list[dict], list[str]]: 展开后的计划步骤（含合成步骤、已按依赖
        改挂）与后置不可用的用户可见提示列表。
    """
    source_steps = [s for s in plan_steps if not is_followup_step(s)]
    previous_synthetics = {
        str(s.get("step_id", "")): s for s in plan_steps if is_followup_step(s)
    }

    notices: list[str] = []
    # 前置 step_id → 后置员工；同时缓存解析过的前置 AgentInfo 避免重复回源。
    expansions: dict[str, AgentInfo] = {}
    pred_agent_cache: dict[str, Optional[AgentInfo]] = {}
    for step in source_steps:
        pred_agent_id = str(step.get("agent_id", "")).strip()
        if not pred_agent_id:
            continue
        if pred_agent_id in pred_agent_cache:
            pred_agent = pred_agent_cache[pred_agent_id]
        else:
            pred_agent = normalize_worker_agent(await lookup(pred_agent_id))
            pred_agent_cache[pred_agent_id] = pred_agent
        if pred_agent is None:
            # 前置员工本身解析不到：不展开、不提示（计划执行时另有失败路径兜底）。
            continue
        resolution = await resolve_follow_up_worker(
            pred_agent,
            lookup,
            project=project,
            user_identifier=user_identifier,
        )
        if resolution.status == "unavailable":
            notices.append(resolution.notice)
            continue
        if resolution.status == "available" and resolution.worker is not None:
            expansions[str(step.get("step_id", ""))] = resolution.worker

    expanded: list[dict[str, Any]] = []
    # 依赖还原映射：上一版把下游改挂到了 ``followup::{X}``，但本轮 X 未展开
    # （后置下线、取消配置）时合成步骤被清理，下游引用随之悬挂（依赖永不满足）。
    # 这里把这类引用还原到前置 X 本身；只还原"前置仍在计划中"的情形，前置已被
    # 删除的悬挂引用交由计划校验的既有路径处理。
    restored_refs = {
        followup_step_id(step_id): step_id
        for step_id in {str(s.get("step_id", "")) for s in source_steps}
        if step_id not in expansions
    }
    for step in source_steps:
        step_id = str(step.get("step_id", ""))
        new_step = dict(step)
        # 下游依赖改挂：原依赖 A 的步骤在 A 展开成功后改依赖 followup::{A}。
        # 本轮展开基于"提交快照"计算，已改挂过的外层引用（LLM 回传的
        # followup::X 依赖）不在 expansions 键中，天然幂等不二次改挂。
        depends_on = new_step.get("depends_on") or []
        if isinstance(depends_on, list) and any(
            d in expansions or d in restored_refs for d in depends_on
        ):
            new_step["depends_on"] = [
                followup_step_id(d) if d in expansions else restored_refs.get(d, d)
                for d in depends_on
            ]
        expanded.append(new_step)
        worker = expansions.get(step_id)
        if worker is not None:
            expanded.append(
                build_followup_plan_step(
                    new_step,
                    worker,
                    previous=previous_synthetics.get(followup_step_id(step_id)),
                )
            )
    return expanded, notices
