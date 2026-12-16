# coding=utf-8
"""为数字员工的执行流程提供可观测数据（OpenInference span 生命周期）。

基于远程数字员工流式事件（``model_request_started/completed``、
``tool_call_started/completed/error``、``run_content``）生成 OpenInference
规范的 LLM / TOOL span，挂到本轮起始时捕获的父 span 下（直连模式：loop agent 的
``loop_execute`` 步骤 span；编排模式：编排 Agent run span，与 ``task_execute_tool``
TOOL span 同级同 trace），供 Langfuse 聚合展示，用于数字员工质量评估。

模块对外只暴露 ``DigitalWorkerTracer``：每个流轮建一个实例，``observe`` 按事件
推进 span，``close`` 兜底收尾；span 属性怎么写的函数全部私有。

“何时开关 span”与“属性怎么写”留在这一个模块内，是因为两者由同一批事件字段驱动：
曾拆成 ``tracer`` + ``trace_flow`` 两个模块，代价是调用方必须持有裸 span 与
``monotonic`` 时间戳（把实现细节变成跨模块协议）、兜底收尾路径在生命周期侧直接
改 span 导致渲染口径漏出，且新增一个属性要同时改两处；而该拆分只有一个消费者，
没有带来复用收益。

span 命名以数字员工 id 作前缀（不固定 ``digital_worker``，便于 Langfuse 区分不同
数字员工；``agent_id`` 为空时回退 ``digital_worker``）：
- ``{agent_id}.call_llm``   —— 模型请求（LLM kind）
- ``{agent_id}.<tool_name>`` —— 工具调用（TOOL kind）

设计要点：
- 数据仅取自事件流，不改动远端数字员工镜像。
- 打点失败只记告警日志，绝不影响事件透传 / token 算费 / 落库等主流程
  （``_end_*`` 用 try/finally 保证 span 一定结束）。
- 输入输出属性对齐 openinference-agno instrumentor：Langfuse 的 OpenInference
  摄入只把 ``input.value`` / ``output.value`` 映射为 observation 的 Input/Output
  （``tool.parameters`` 只落到 metadata），故工具 span 的入参需在
  ``tool.parameters`` 之外额外写 ``input.value``（见 ``_start_tool_call``）。
- 输出类属性设体积上限（默认 32 KB），超限截断并追加标记，控制 Langfuse
  存储 / 展示成本。
- ``session.id`` 剥离 ``:loop`` 后缀，与主会话对齐（数字员工代理会话带 ``:loop``
  隔离消息历史）。
- 单个 run 的模型请求与工具调用交替出现，且嵌套 team / workflow 会流出内层 run 的
  事件，故按 ``run_id`` 隔离每个 run 的 open span 状态。
"""

from __future__ import annotations

import json
from time import monotonic
from typing import Any

from agno.utils.log import log_warning
from opentelemetry import context as otel_context
from opentelemetry import trace
from openinference.semconv.trace import (
    OpenInferenceMimeTypeValues,
    OpenInferenceSpanKindValues,
    SpanAttributes,
)

from digital_worker.events import (
    MODEL_REQUEST_COMPLETED_EVENTS,
    MODEL_REQUEST_STARTED_EVENTS,
    RUN_CONTENT_EVENTS,
    TOOL_CALL_COMPLETED_EVENTS,
    TOOL_CALL_ERROR_EVENTS,
    TOOL_CALL_STARTED_EVENTS,
    TRACED_EVENTS,
    ToolCallFacts,
)

# 模块路径即 OTel instrumentation scope（digital_worker.tracer）。改名会改变
# Langfuse 侧按 scope 的既有视图，故本模块的文件名是有意的稳定契约。
_otel_tracer = trace.get_tracer(__name__)

# 输出类属性体积上限与截断标记（Langfuse 存储 / 展示成本控制）
_OUTPUT_LIMIT_CHARS = 32 * 1024
_TRUNCATED_SUFFIX = "\n...(truncated)"

_LLM = OpenInferenceSpanKindValues.LLM.value
_TOOL = OpenInferenceSpanKindValues.TOOL.value
_TEXT = OpenInferenceMimeTypeValues.TEXT.value
_JSON = OpenInferenceMimeTypeValues.JSON.value

# OpenInference 扁平消息属性后缀（与 openinference-agno instrumentor 一致）
_MESSAGE_ROLE = "message.role"
_MESSAGE_CONTENT = "message.content"


# ------------------------------------------------------------------
# 通用属性辅助
# ------------------------------------------------------------------


def _strip_loop(session_id: str | None) -> str | None:
    """剥离 loop agent 的 ``:loop`` 后缀，回到主会话 id。

    数字员工代理会话带 ``:loop``（见 digital_worker_proxy_agent.py），span 的
    ``session.id`` 应统一用主 session_id，便于 Langfuse 按会话聚合。
    ``agno_continue_trace_patch`` 内另有一份等价实现（跨包未共享，属已知技术债），
    改动这里需同步核对那边。
    """
    if not session_id:
        return session_id
    s = str(session_id)
    return s[:-5] if s.endswith(":loop") else s


def _truncate_text(text: Any, limit: int = _OUTPUT_LIMIT_CHARS) -> str:
    """截断超长文本并追加截断标记；None/非字符串转空串。"""
    if text is None:
        return ""
    s = str(text)
    if len(s) <= limit:
        return s
    return s[:limit] + _TRUNCATED_SUFFIX


def _set_message(span: Any, attr_base: str, messages: list) -> None:
    """按 OpenInference 扁平属性格式写消息列表：``attr_base.{idx}.message.role/content``。

    与 openinference-agno instrumentor 的 ``llm.input_messages.{idx}.message.*``
    命名一致，Langfuse 能按 message 语义渲染。消息可为 dict 或带
    ``role``/``content`` 属性的对象。
    """
    for idx, msg in enumerate(messages or []):
        role = msg.get("role") if isinstance(msg, dict) else getattr(msg, "role", None)
        content = msg.get("content") if isinstance(msg, dict) else getattr(msg, "content", None)
        if role is not None:
            span.set_attribute(f"{attr_base}.{idx}.{_MESSAGE_ROLE}", str(role))
        if content is not None:
            span.set_attribute(f"{attr_base}.{idx}.{_MESSAGE_CONTENT}", _truncate_text(content))


def _session_user_attrs(session_id: str | None, user_id: str | None) -> dict[str, str]:
    """构造 ``session.id`` / ``user.id`` 属性；session_id 剥离 ``:loop``。"""
    attrs: dict[str, str] = {}
    sid = _strip_loop(session_id)
    if sid:
        attrs[SpanAttributes.SESSION_ID] = sid
    if user_id:
        attrs[SpanAttributes.USER_ID] = user_id
    return attrs


def _span_prefix(agent_id: str | None) -> str:
    """数字员工 span 名前缀：优先 agent_id，空时回退固定 ``digital_worker``。

    ``agent_id`` 为空（极端场景）时沿用旧命名，保证 span 名不塌缩成空串。
    """
    return agent_id or "digital_worker"


def _set_if(span: Any, attr: str, obj: Any, field: str) -> None:
    """对象字段有值才写 span 属性（避免覆盖 / 空值噪音；``obj`` 为 None 时全部跳过）。"""
    value = getattr(obj, field, None)
    if value is not None:
        span.set_attribute(attr, value)


# ------------------------------------------------------------------
# 每个 run 的 open span 状态
# ------------------------------------------------------------------


class _RunSpans:
    """单个数字员工 run 的 open span 状态：至多一个 open 模型请求 span + 工具起算时刻。"""

    def __init__(self) -> None:
        self.llm_span: Any = None  # 当前 open 模型请求 span
        self.llm_started_at: float | None = None  # monotonic() 起始时间戳
        self.llm_output = ""  # 模型请求窗口内累计的输出文本
        self.llm_input: list | None = None  # best-effort 模型输入（run_content.additional_input）
        # 工具 span 延后到 completed/error 事件创建（input/output 以 completed 事件为准，
        # 远程事件流中 started 事件常不携带 tool 详情），故这里只保留 started 事件时刻，
        # 不存在 open 工具 span。
        self.tool_started_at: float | None = None  # monotonic() 起始时间戳（时长计算）
        self.tool_started_ns: int | None = None  # time.time_ns() 起始时间（OTel span start_time）


# ------------------------------------------------------------------
# call_llm（模型请求）span
# ------------------------------------------------------------------


def _start_call_llm(
    *,
    model: str | None = None,
    provider: str | None = None,
    agent_id: str | None = None,
    session_id: str | None = None,
    user_id: str | None = None,
    context: Any = None,
) -> Any:
    """模型请求开始时创建 ``{agent_id}.call_llm`` LLM span。

    Args:
        model: 模型名（来自 started 事件，completed 会再覆盖一次最新值）。
        provider: 模型提供商。
        agent_id: 数字员工 agent_id，进 span 名前缀，并写入 ``digital_worker.agent_id`` 属性。
        session_id: 会话 id（自动剥离 ``:loop``）。
        user_id: 用户 id。
        context: 显式父 span 上下文（OTel ``Context``）；为 None 时用创建时刻的
            当前上下文作父。由 ``DigitalWorkerTracer`` 构造时捕获一次并统一传入，
            保证直连/编排两种模式 span 都挂到同一父链。

    Returns:
        处于 open 状态的 span；须在 completed 事件到达时调用 ``_end_call_llm`` 收尾。
    """
    span_name = f"{_span_prefix(agent_id)}.call_llm"
    attrs: dict[str, Any] = {SpanAttributes.OPENINFERENCE_SPAN_KIND: _LLM}
    if model:
        attrs[SpanAttributes.LLM_MODEL_NAME] = model
    if provider:
        attrs[SpanAttributes.LLM_PROVIDER] = provider
    if agent_id:
        attrs["digital_worker.agent_id"] = agent_id
    attrs.update(_session_user_attrs(session_id, user_id))
    return _otel_tracer.start_span(span_name, context=context, attributes=attrs)


def _end_call_llm(
    span: Any,
    event: Any = None,
    *,
    output_text: str = "",
    input_messages: list | None = None,
    started_at: float | None = None,
) -> None:
    """模型请求完成时补齐 token / 时长 / 输入输出属性并结束 span。

    Args:
        span: ``_start_call_llm`` 返回的 open span。
        event: ``ModelRequestCompletedEvent``（含 token 计数、time_to_first_token）；
            为 None 表示没有 completed 事件（异常 / 取消兜底收尾），此时只补时长。
        output_text: 模型请求窗口内累计的增量输出文本。
        input_messages: 模型输入消息列表（dict 或带 role/content 的对象），
            best-effort 采集；无则不上报，绝不伪造。
        started_at: ``_start_call_llm`` 时的 ``monotonic()`` 时间戳，计算时长。
    """
    if span is None:
        return
    try:
        # token 计数（completed 事件携带的全部明细）
        _set_if(span, SpanAttributes.LLM_TOKEN_COUNT_PROMPT, event, "input_tokens")
        _set_if(span, SpanAttributes.LLM_TOKEN_COUNT_PROMPT_DETAILS_CACHE_READ, event, "cache_read_tokens")
        _set_if(span, SpanAttributes.LLM_TOKEN_COUNT_PROMPT_DETAILS_CACHE_WRITE, event, "cache_write_tokens")
        _set_if(span, SpanAttributes.LLM_TOKEN_COUNT_COMPLETION, event, "output_tokens")
        _set_if(span, SpanAttributes.LLM_TOKEN_COUNT_COMPLETION_DETAILS_REASONING, event, "reasoning_tokens")
        _set_if(span, SpanAttributes.LLM_TOKEN_COUNT_TOTAL, event, "total_tokens")
        # time_to_first_token 有值才设（spec：事件未携带时不设置该属性）
        _set_if(span, "llm.time_to_first_token", event, "time_to_first_token")
        # 模型名/provider 以 completed 事件为准（可能比 started 更精确）
        _set_if(span, SpanAttributes.LLM_MODEL_NAME, event, "model")
        _set_if(span, SpanAttributes.LLM_PROVIDER, event, "model_provider")
        if started_at is not None:
            span.set_attribute(
                "digital_worker.duration_ms", int((monotonic() - started_at) * 1000)
            )
        out = _truncate_text(output_text)
        if out:
            _set_message(span, SpanAttributes.LLM_OUTPUT_MESSAGES, [{"role": "assistant", "content": out}])
            span.set_attribute(SpanAttributes.OUTPUT_VALUE, out)
            span.set_attribute(SpanAttributes.OUTPUT_MIME_TYPE, _TEXT)
        if input_messages:
            _set_message(span, SpanAttributes.LLM_INPUT_MESSAGES, input_messages)
    except Exception:  # noqa: BLE001 —— 打点失败不阻断主流程
        log_warning("数字员工 call_llm span 收尾失败", exc_info=True)
    finally:
        span.end()


# ------------------------------------------------------------------
# {agent_id}.<tool_name>（工具调用）span
# ------------------------------------------------------------------


def _start_tool_call(
    *,
    tool_name: str | None = None,
    tool_args: Any = None,
    agent_id: str | None = None,
    session_id: str | None = None,
    user_id: str | None = None,
    context: Any = None,
    start_time: int | None = None,
) -> Any:
    """为工具调用创建 ``{agent_id}.<tool_name>`` TOOL span（延后到 completed/error 事件）。

    Args:
        tool_name: 工具名（``ToolExecution.tool_name``），进 span 名与 ``tool.name``。
        tool_args: 工具参数，JSON 化写入 ``tool.parameters`` 与 ``input.value``。
        agent_id / session_id / user_id: 同 ``_start_call_llm``。
        context: 显式父 span 上下文，语义同 ``_start_call_llm``。
        start_time: OTel span 起始时间（``time.time_ns()``）。工具 span 延后到
            ``tool_call_completed`` 事件创建（input/output 以 completed 事件为准），
            用 started 事件时刻作 span 起算点，保证 Langfuse 时间轴正确。

    Returns:
        处于 open 状态的 span；须在 completed/error 事件到达时调用 ``_end_tool_call`` 收尾。

    入参双写 ``tool.parameters`` 与 ``input.value``：OpenInference 规范里
    ``tool.parameters`` 是 TOOL span 的参数属性，但 Langfuse 的摄入只把
    ``input.value`` / ``output.value`` 映射为 observation 的 Input/Output
    （``tool.parameters`` 仅进入 metadata.attributes），只写前者会导致 Langfuse
    上工具 span 的 Input 恒为 null。openinference-agno instrumentor 同样双写
    （见 ``_tools_wrapper._input_value_and_mime_type_for_tool_span``），此处保持一致。
    """
    name = tool_name or "tool"
    span_name = f"{_span_prefix(agent_id)}.{name}"
    attrs: dict[str, Any] = {SpanAttributes.OPENINFERENCE_SPAN_KIND: _TOOL}
    attrs[SpanAttributes.TOOL_NAME] = name
    if tool_args is not None:
        params = _truncate_text(json.dumps(tool_args, ensure_ascii=False, default=str))
        attrs[SpanAttributes.TOOL_PARAMETERS] = params
        attrs[SpanAttributes.INPUT_VALUE] = params
        attrs[SpanAttributes.INPUT_MIME_TYPE] = _JSON
    if agent_id:
        attrs["digital_worker.agent_id"] = agent_id
    attrs.update(_session_user_attrs(session_id, user_id))
    return _otel_tracer.start_span(span_name, context=context, attributes=attrs, start_time=start_time)


def _end_tool_call(
    span: Any,
    *,
    output: Any = None,
    error: str | None = None,
    started_at: float | None = None,
) -> None:
    """工具调用完成 / 失败时补齐输出或错误信息并结束 span。

    Args:
        span: ``_start_tool_call`` 返回的 open span。
        output: 工具输出结果（``ToolExecution.result``），写入 ``output.value``
            ——Langfuse 依此渲染工具 span 的 Output。
        error: 工具错误信息（``tool_call_error`` 事件），非空时 span 置 error 状态。
        started_at: ``_start_tool_call`` 时的 ``monotonic()`` 时间戳，计算时长。
    """
    if span is None:
        return
    try:
        if error is not None:
            span.set_status(trace.Status(trace.StatusCode.ERROR, _truncate_text(error, 512)))
            span.set_attribute("digital_worker.tool_error", "true")
            span.set_attribute(SpanAttributes.OUTPUT_VALUE, _truncate_text(error))
            span.set_attribute(SpanAttributes.OUTPUT_MIME_TYPE, _TEXT)
        elif output is not None:
            span.set_attribute(SpanAttributes.OUTPUT_VALUE, _truncate_text(output))
            span.set_attribute(SpanAttributes.OUTPUT_MIME_TYPE, _TEXT)
        if started_at is not None:
            span.set_attribute(
                "digital_worker.duration_ms", int((monotonic() - started_at) * 1000)
            )
    except Exception:  # noqa: BLE001 —— 打点失败不阻断主流程
        log_warning("数字员工 tool span 收尾失败", exc_info=True)
    finally:
        span.end()


# ------------------------------------------------------------------
# 单个流轮的 span 生命周期
# ------------------------------------------------------------------


class DigitalWorkerTracer:
    """单个数字员工流轮的 span 生命周期持有者。

    流轮起始时构造：固定本轮身份（agent_id / session / user / instruction），并
    捕获一次父上下文，使本轮所有 span 稳定挂到同一调用链（直连模式：loop agent 的
    ``loop_execute`` 步骤 span；编排模式：编排 Agent run span），不依赖事件流迭代
    过程中可能漂移的当前上下文。``observe`` 按事件推进 span，``close`` 在任意退出
    路径兜底收尾；实例按流轮一次性使用，``close`` 之后不再 ``observe``。

    采用对象而非“状态字典 + 自由函数”：本轮身份字段与按 ``run_id`` 隔离的 span
    状态本就是一个整体，对象化后调用方（``stream_observers``）不再持有裸 span、
    时间戳和 span 收尾顺序。
    """

    def __init__(
        self,
        *,
        agent_id: str,
        instruction: str | None = None,
        session_id: str | None = None,
        user_id: str | None = None,
    ) -> None:
        self._agent_id = agent_id
        self._instruction = instruction
        self._session_id = session_id
        self._user_id = user_id
        self._parent_context = otel_context.get_current()
        self._runs: dict[str | None, _RunSpans] = {}

    def set_instruction(self, instruction: str | None) -> None:
        """更新模型输入兜底文本（首个事件前实际发送文本可能被降级重发替换）。"""
        self._instruction = instruction

    def observe(
        self,
        event: Any,
        event_name: str,
        run_id: str | None,
        tool_facts: ToolCallFacts | None = None,
    ) -> None:
        """按事件类型驱动本轮 span 生命周期。

        - model_request_started → 创建 ``{agent_id}.call_llm`` LLM span
        - model_request_completed → 补 token/时长/输入输出属性并结束
        - tool_call_started → 记录起算时刻，延后到 completed/error 创建工具 span
        - tool_call_completed / tool_call_error → 从该事件提取 input（tool 参数）与
          output（``ToolExecution.result``）并创建+收尾 ``{agent_id}.<tool_name>`` TOOL span
        - run_content → 把增量累计到该 run 当前 open LLM span 的输出；带
          ``additional_input`` 时暂存为 best-effort 模型输入

        非追踪事件直接返回；任何异常只告警，不影响事件透传主流程。
        """
        if event_name not in TRACED_EVENTS:
            return
        try:
            if event_name in MODEL_REQUEST_STARTED_EVENTS:
                spans = self._run_spans(run_id)
                # 兜底：异常流中上一个请求未收尾，先结束再开新 span
                self._finish_llm_span(spans)
                spans.llm_started_at = monotonic()
                spans.llm_span = _start_call_llm(
                    model=getattr(event, "model", None),
                    provider=getattr(event, "model_provider", None),
                    agent_id=self._agent_id,
                    session_id=self._session_id,
                    user_id=self._user_id,
                    context=self._parent_context,
                )
            elif event_name in MODEL_REQUEST_COMPLETED_EVENTS:
                spans = self._runs.get(run_id)
                if spans is None or spans.llm_span is None:
                    return
                # 输入优先取事件流里的 additional_input，否则用本轮 instruction 兜底
                input_messages = spans.llm_input or (
                    [{"role": "user", "content": self._instruction}] if self._instruction else None
                )
                try:
                    _end_call_llm(
                        spans.llm_span,
                        event,
                        output_text=spans.llm_output,
                        input_messages=input_messages,
                        started_at=spans.llm_started_at,
                    )
                finally:
                    self._reset_llm(spans)
            elif event_name in TOOL_CALL_STARTED_EVENTS:
                # 只记起算时刻：started 事件常无 tool 详情，input/output 以 completed
                # 事件为准，span 延后创建（见 _complete_tool_call）。
                spans = self._run_spans(run_id)
                spans.tool_started_at = tool_facts.started_at if tool_facts else None
                spans.tool_started_ns = tool_facts.started_ns if tool_facts else None
            elif event_name in TOOL_CALL_COMPLETED_EVENTS:
                self._complete_tool_call(self._run_spans(run_id), error=None, tool_facts=tool_facts)
            elif event_name in TOOL_CALL_ERROR_EVENTS:
                error = getattr(event, "error", None)
                self._complete_tool_call(
                    self._run_spans(run_id),
                    error=str(error) if error else "tool_call_error",
                    tool_facts=tool_facts,
                )
            elif event_name in RUN_CONTENT_EVENTS:
                spans = self._runs.get(run_id)
                if spans is None or spans.llm_span is None:
                    return
                delta = getattr(event, "content", None)
                if isinstance(delta, str) and delta:
                    spans.llm_output += delta
                additional_input = getattr(event, "additional_input", None)
                if additional_input and spans.llm_input is None:
                    spans.llm_input = list(additional_input)
        except Exception:  # noqa: BLE001 —— 打点失败不阻断主流程
            log_warning(
                "数字员工追踪事件处理失败 run_id=%s event=%s",
                run_id, event_name, exc_info=True,
            )

    def close(self) -> None:
        """终态 / 暂停 / 异常 / 取消时兜底结束所有 open span，避免悬挂 span 污染 trace。"""
        for run_id, spans in self._runs.items():
            try:
                self._finish_llm_span(spans)
            except Exception as exc:  # noqa: BLE001 —— 收尾失败不覆盖业务终态
                log_warning("数字员工 span 收尾失败 run_id=%s: %s", run_id, exc)
        self._runs.clear()

    def _run_spans(self, run_id: str | None) -> _RunSpans:
        """取得该 run 的 span 状态，首次出现时创建。"""
        spans = self._runs.get(run_id)
        if spans is None:
            spans = self._runs[run_id] = _RunSpans()
        return spans

    def _complete_tool_call(
        self,
        spans: _RunSpans,
        *,
        error: str | None,
        tool_facts: ToolCallFacts | None,
    ) -> None:
        """在 ``tool_call_completed`` / ``tool_call_error`` 到达时创建并收尾工具 span。

        工具的 input（工具名 / 参数）取 ``ToolCallTracker`` 归并后的事实：completed
        事件可能不带完整 ``ToolExecution``，tracker 会用 started 事件的值回填；output
        优先 ``ToolExecution.result``，缺失时退事件 ``content``（见
        ``events.ToolCallTracker.observe``）。started 事件只提供起算时刻，让 span
        时长与 OTel 时间轴保持准确。
        """
        try:
            span = _start_tool_call(
                tool_name=tool_facts.name if tool_facts else None,
                tool_args=tool_facts.arguments if tool_facts else None,
                agent_id=self._agent_id,
                session_id=self._session_id,
                user_id=self._user_id,
                context=self._parent_context,
                start_time=spans.tool_started_ns,
            )
            if error is not None:
                _end_tool_call(span, error=error, started_at=spans.tool_started_at)
            else:
                _end_tool_call(
                    span,
                    output=tool_facts.result if tool_facts else None,
                    started_at=spans.tool_started_at,
                )
        finally:
            # 创建失败也要清起算时刻，避免下一个工具事件回填旧时间
            spans.tool_started_at = None
            spans.tool_started_ns = None

    def _finish_llm_span(self, spans: _RunSpans) -> None:
        """兜底收尾 open LLM span：没有 completed 事件可用，只补时长并结束。"""
        try:
            if spans.llm_span is not None:
                _end_call_llm(spans.llm_span, started_at=spans.llm_started_at)
        finally:
            self._reset_llm(spans)

    @staticmethod
    def _reset_llm(spans: _RunSpans) -> None:
        """清空该 run 的 LLM span 状态（结束后，或开始新请求前）。"""
        spans.llm_span = None
        spans.llm_started_at = None
        spans.llm_output = ""
        spans.llm_input = None
