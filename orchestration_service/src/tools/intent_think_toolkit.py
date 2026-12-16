"""主 Agent 的意图规范化工具：内部调用子 Agent 改写，并把本轮判定写回会话态。

主 Agent 只判断"要不要重新理解本轮输入"，改写本身交给
``agents.intent_sub_agent`` 的子 Agent 完成，避免主 Agent 在工具调用里自由发挥。
服务端只做读料与留痕：

- 输入不信任模型：渠道语义由会话态原始字段推导，本轮原话（权威载体
  ``_session_extra_data["user_input"]``，由工作流每轮覆盖）与扩展意图标签
  全部从会话态读取；
- 结果写回会话态 ``_intent``（带 workflow run 标识），同一 run 重复调用直接复用；
- 子 Agent 超时 / 失败 / 输出不可解析时降级为 ``accepted=False``，主 Agent 用原话继续。

事实保真与目录命中不做服务端校验，由子 Agent prompt 约束与主 Agent 判断承担。
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from textwrap import dedent
from typing import Sequence

from agno.run import RunContext
from agno.tools.toolkit import Toolkit
from agno.utils.log import log_error, log_info, log_warning

from agents.intent_sub_agent import build_intent_sub_agent
from channel import (
    INTENT_STATE_KEY,
    IntentDefinition,
    IntentResolution,
    normalize_resolution,
    parse_resolution,
    render_channel_context_block,
    render_intent_catalog,
    resolve_channel_adapter,
    resolve_intent_catalog,
)
from utils.session_state import resolve_user_email

# 子 Agent 超时：改写只服务本轮理解，超时即降级为"未改写"，不阻塞主循环。
SUB_AGENT_TIMEOUT_SECONDS = 20

# 命中扩展意图时随结果返回的执行指令：description 是调用方级加工要求，主 Agent
# 只按本工具返回介入思考，故"须遵循 description"的指令也内嵌在返回值里，
# 不占用任何静态 prompt，下游工具对 intent_think 零感知。
_MATCHED_INTENT_DIRECTIVE = (
    "本轮命中了调用方配置的扩展意图，matched_intents 中各项的 description 是该意图的"
    "加工要求：rewritten_intent 已按此加工，后续调用工具完成该任务时必须按这些规则"
    "构造参数（包括其中给出的任务内容口径），不要从用户原话重新拼接；多个意图的规则"
    "按各自适用范围分别遵循，规则未涉及的方面按默认方式处理。"
)


class IntentThinkTools(Toolkit):
    """把本轮用户原话交给意图子 Agent 规范化，返回结构化意图供编排参考。"""

    DEFAULT_INSTRUCTIONS = dedent(
        """\
        ## 意图识别

        - 创建定时任务前，无论用户表达是否清楚，都必须先用 `intent_think` 获取本轮识别结果并核对，再创建。
        - 若用户目标不明确、省略或指代难以理解、多件事主次不清、触达对象、渠道或时间有歧义，
          或对上一轮的修正含义不明确，且这些问题可能影响执行，先调用 `intent_think`。意图清楚时无需调用。
        - 用 `focus_points` 一次列清初步判断与待核对疑点。这些只是待验证的假设，不得要求工具默认认可。
        - 工具只理解、核对和规范化意图，不执行操作。将其结果与完整对话结合，先尝试从上下文消解 `uncertainties`。
          仍有影响执行的疑点时，按本轮可用的交互工具说明澄清；确认前不得创建相关任务或直接触达。
        - 每轮最多调用一次，已有本轮结果时复用。用户澄清后直接继续，无需再次调用。
        """
    )

    def __init__(self) -> None:
        """注册意图识别工具及其说明。"""
        super().__init__(
            name="intent_think_tools",
            async_tools=[(self.intent_think, "intent_think")],
            instructions=self.DEFAULT_INSTRUCTIONS,
            add_instructions=True,
        )

    async def intent_think(
        self,
        run_context: RunContext,
        focus_points: str | None = None,
    ) -> dict:
        """对本轮用户请求做一次性意图识别与谨慎改写，返回改写后的意图与疑点。

        每个 run 最多调用一次；识别后仍有疑点时按本轮交互工具说明处理，不得
        重复调用本工具。只读取会话态：本轮原话（``_session_extra_data["user_input"]``）
        与扩展意图目录全部从会话态读取。
        通过后写入会话态 ``_intent``；同一 run 重复调用直接返回上次结论
        （``reused=True``），不重复调用子 Agent。

        Args:
            run_context: agno 注入的当前运行上下文。
            focus_points: 调用前一次性总结的待澄清疑点与待核对初步判断；无具体
                疑点时可省略。识别方可接受、纠正或表示证据不足，不会默认认可其中
                猜测。

        Returns:
            dict: 规范化结果；无法判定时 ``accepted`` 为 False 并给出原因。
            命中扩展意图标签（可多个）时附带 ``matched_intents``（各标签 id 与调用方
            配置的加工要求）与 ``matched_intent_directive``（要求主 Agent 遵循这些
            规则的指令），主 Agent 据返回值构造下游工具参数。
        """
        state = getattr(run_context, "session_state", None)
        if not isinstance(state, dict):
            return {"accepted": False, "reason": "missing_session_state"}
        adapter = resolve_channel_adapter(state)
        if adapter is None:
            return {"accepted": False, "reason": "channel_unavailable"}

        raw_run_id = state.get("_workflow_run_id")
        workflow_run_id = raw_run_id if isinstance(raw_run_id, str) else None
        extra = state.get("_session_extra_data")
        current_text = extra.get("user_input") if isinstance(extra, Mapping) else None
        if not isinstance(current_text, str) or not current_text.strip():
            return {"accepted": False, "reason": "missing_user_input"}

        if workflow_run_id is not None:
            cached = _read_cached_resolution(state, workflow_run_id)
            if cached is not None:
                return {"accepted": True, "reused": True, **cached}

        catalog = resolve_intent_catalog(state.get("_intent_catalog"))
        # 渠道事实块随输入交给子 Agent：触达语义（单聊/群聊、发送者）是理解
        # 本轮原话的必要上下文，与主 Agent 用户 prompt 中的块同一来源。
        trigger_source = state.get("trigger_source")
        channel_facts = render_channel_context_block(
            adapter,
            trigger_source=trigger_source,
            sender_email=resolve_user_email(state),
        )
        prompt = _render_intent_input(
            current_text,
            catalog,
            focus_points=focus_points,
            channel_facts=channel_facts,
        )

        resolution, failure = await _resolve_intent(prompt, adapter.label)
        if resolution is None:
            return {"accepted": False, "reason": failure}
        resolution = normalize_resolution(resolution)

        payload = resolution.model_dump()
        # 命中目录标签时把调用方配置的 description 与执行指令一并回传：
        # description 承载调用方级加工要求（如定时任务的任务文本清洗规则），
        # 主 Agent 据返回值即可遵循，无需静态 prompt 或下游工具配合；
        # 标签查不到（模型幻觉 id）时静默剔除，全部查不到则不回传。
        guides = _resolve_matched_guides(catalog, resolution.matched_intent_ids)
        if guides:
            payload["matched_intents"] = [item.model_dump() for item in guides]
            payload["matched_intent_directive"] = _MATCHED_INTENT_DIRECTIVE
        state[INTENT_STATE_KEY] = {
            "workflow_run_id": workflow_run_id,
            "resolution": payload,
        }
        # 只记判定结果与条数，不记用户原话、澄清重点与改写文本。
        log_info(
            f"intent resolved: run_id={workflow_run_id} "
            f"type={resolution.input_type} "
            f"uncertainties_count={len(resolution.uncertainties)}"
        )
        return {"accepted": True, "reused": False, **payload}


def _read_cached_resolution(
    state: dict,
    workflow_run_id: str,
) -> dict | None:
    """读取同一 run 已确认的判定结果。

    Args:
        state: 当前会话态。
        workflow_run_id: 当前顶层工作流 run 标识。

    Returns:
        dict | None: 已确认的结果；未确认或来自其它 run 时返回 None。
    """
    cached = state.get(INTENT_STATE_KEY)
    if not isinstance(cached, dict) or cached.get("workflow_run_id") != workflow_run_id:
        return None
    resolution = cached.get("resolution")
    return resolution if isinstance(resolution, dict) else None


def _resolve_matched_guides(
    catalog: Sequence[IntentDefinition] | None,
    matched_intent_ids: Sequence[str],
) -> list[IntentDefinition]:
    """按命中标签列表查回调用方配置的目录项。

    Args:
        catalog: 本轮已校验的扩展意图目录；未配置为 None。
        matched_intent_ids: 子 Agent 命中的标签 id 列表（可多个）。

    Returns:
        list[IntentDefinition]: 命中且在目录中查得到的项，保持传入顺序；
        查不到的 id 静默剔除。
    """
    if not matched_intent_ids or not catalog:
        return []
    by_id = {item.id: item for item in catalog}
    return [by_id[item_id] for item_id in matched_intent_ids if item_id in by_id]


def _render_intent_input(
    current_text: str,
    catalog: Sequence[IntentDefinition] | None,
    *,
    focus_points: str | None = None,
    channel_facts: str | None = None,
) -> str:
    """拼装子 Agent 的输入文本。

    Args:
        current_text: 本轮用户原话。
        catalog: 扩展意图标签；未配置时不注入标签段。
        focus_points: 主 Agent 一次性总结的疑点与待核对判断；为空时输出与
            未提供该参数一致。
        channel_facts: ``<channel_context>`` 渠道事实块；位于 ``<user_input>`` 之前。

    Returns:
        str: 带 ``<channel_context>``/``<user_input>``/``<focus_points>``/``<intent_catalog>`` 段的输入。
    """
    parts: list[str] = []
    if channel_facts:
        parts.append(channel_facts)
    parts.extend(["<user_input>", current_text, "</user_input>"])
    if focus_points and focus_points.strip():
        parts.extend(["<focus_points>", focus_points.strip(), "</focus_points>"])
    rendered_catalog = render_intent_catalog(catalog)
    if rendered_catalog:
        parts.extend(["<intent_catalog>", rendered_catalog, "</intent_catalog>"])
    return "\n".join(parts)


async def _resolve_intent(
    prompt: str, channel_label: str,
) -> tuple[IntentResolution | None, str | None]:
    """调用意图子 Agent 规范化输入。

    Args:
        prompt: 拼装好的子 Agent 输入。
        channel_label: 本轮渠道名，作为子 Agent 的默认触达渠道。

    Returns:
        tuple[IntentResolution | None, str | None]: 成功时为结果与 None；
        失败时为 None 与给模型看的失败原因。
    """
    try:
        run_output = await asyncio.wait_for(
            build_intent_sub_agent(channel_label).arun(prompt, stream=False),
            timeout=SUB_AGENT_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        log_warning("intent_think 子 Agent 超时，本轮不做改写")
        return None, "sub_agent_timeout"
    except Exception as exc:  # noqa: BLE001
        log_error(f"intent_think 子 Agent 执行失败: {exc}")
        return None, "sub_agent_failed"
    resolution = parse_resolution(getattr(run_output, "content", None))
    if resolution is None:
        log_warning("intent_think 子 Agent 输出无法解析为结构化意图")
        return None, "sub_agent_output_invalid"
    return resolution, None
