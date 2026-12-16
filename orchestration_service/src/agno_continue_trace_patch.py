# coding=utf-8
"""补 openinference-agno 漏掉的 HITL continue 路径 trace（agno issue #6939）。

openinference-instrumentation-agno 自 1.0.8 起已原生包装 agent 级 continue
（``_acontinue_run`` / ``_acontinue_run_stream``），但仍不包装 workflow 级
``_acontinue_execute`` / ``_acontinue_execute_stream``。缺这段包装时 HITL resume
阶段：无 workflow CHAIN 根 span、无 session.id、落入新 trace、input/output 缺失。

本补丁只处理 workflow 级，让一次完整对话的多次请求（run + 多次 continue，可能
跨 pod）隶属同一条 trace，并补齐 session.id / user.id / input / output：

1. 首轮：包 ``_aexecute``/``_aexecute_stream``，在 instrumentor span 仍 active 时
   （stream 路径于 ``async for`` 事件循环内，暂停 yield 之后、agno
   ``asave_paused_session`` 之前）把 SpanContext 序列化成 W3C ``traceparent``
   字符串，双通道存到 ``session_state["__lf_trace_ctx"]``（首选，agno 用户区
   不做类型收敛）和 ``metadata["__lf_trace_ctx"]``（兜底 + 向后兼容）。agno
   紧接着的暂停落库会把两者一并持久化到 DB，跨 pod continue 可读。
2. continue：按 ``session_state`` → ``metadata`` 顺序读回 ``traceparent``
   字符串，用 OTel 官方 ``TraceContextTextMapPropagator`` 解回 SpanContext，
   用 ``NonRecordingSpan`` 包装后经 ``context=`` 传给 ``start_as_current_span``
   作 parent → continue 段并回首轮同一条 trace。
3. continue span 写 input（用户回答）/ output（content）；agent 级 span 的
   session.id 通过替换 instrumentor 的 ``_run_arguments`` 源头剥离 ``:loop``
   后缀（不依赖 wrap 顺序，仅影响 langfuse 属性生成，不动 agno 内部对象——
   ``AgentSession.session_id``、checkpoint、消息历史隔离、HITL 路由等所有依赖
   ``:loop`` 的通路完全不经过这里）。

⚠️ 安装顺序：``patch()`` 必须在 ``AgnoInstrumentor().instrument()`` **之前**调用。
首轮 trace ctx 的写入依赖本补丁的包装位于 instrumentor **内层**——instrumentor 的
``aexecute_stream`` 每次 ``anext`` 之后先 detach 再 yield，装在外层时 ``async for``
拿到事件时已取不到 span（实测 metadata 写不进去，continue 另起 trace）。continue
侧的包装与 instrumentor 无交集，顺序无关。

⚠️ 关键时序：agno workflow.py 暂停时先 yield 暂停事件、后 ``asave_paused_session``
落库（见 ``_wrap_wf_aexecute_stream``）。必须在该 save 发生前、instrumentor span 仍
active 时写 metadata，否则落库的 dict 为空、continue 报 ``no parent``。
"""
from __future__ import annotations

import json
import logging
from typing import Any, Dict, Optional

import wrapt
from opentelemetry import context as context_api, trace as trace_api
from opentelemetry.trace import NonRecordingSpan, SpanContext
from openinference.instrumentation import using_attributes
from openinference.semconv.trace import SpanAttributes, OpenInferenceSpanKindValues

logger = logging.getLogger(__name__)
_tracer = trace_api.get_tracer("agno.continue_trace.patch")

_LF_CTX_KEY = "__lf_trace_ctx"  # run_response 的 session_state / metadata 里存 trace context 的键

# ------------------------------------------------------------------
# trace context 序列化 / 读取
#
# 用 W3C traceparent 字符串编码（OTel 官方标准），双通道存储：
#   session_state（agno 用户区，承诺不做类型收敛，首选）
#   metadata（兜底 & 向后兼容旧版补丁写入的位置）
# 值一律是纯字符串 —— 存储层无论怎么 sanitize / 类型推断都不会误识别成
# int/dict/None，规避了历史上 metadata dict 里 hex str 被识别成 int 的坑。
# ------------------------------------------------------------------

_LF_CTX_ATTRS = ("session_state", "metadata")  # 读写都按此顺序尝试


def _sc_to_traceparent(sc: SpanContext) -> str:
    """SpanContext → W3C traceparent（"00-<trace_id>-<span_id>-<flags>"）。"""
    flags = int(getattr(sc.trace_flags, "sampled", False) or sc.trace_flags or 1) & 0xFF
    tp = f"00-{sc.trace_id:032x}-{sc.span_id:016x}-{flags:02x}"
    return tp


def _traceparent_to_sc(v: Any) -> Optional[SpanContext]:
    """traceparent 字符串 → SpanContext。用 OTel 官方 propagator，
    自动兼容格式细节；解不出返回 None。"""
    if not isinstance(v, str) or not v:
        return None
    try:
        from opentelemetry.trace.propagation.tracecontext import (
            TraceContextTextMapPropagator,
        )
        ctx = TraceContextTextMapPropagator().extract({"traceparent": v})
        sc = trace_api.get_current_span(ctx).get_span_context()
        if sc.is_valid:
            return sc
        logger.warning(
            "continue_trace ctx: propagator returned invalid sc, tp=%.120s", v,
        )
        return None
    except Exception as e:  # noqa: BLE001
        logger.warning(
            "continue_trace ctx: traceparent decode failed err=%s tp=%.120s",
            e, v,
        )
        return None


def _write_ctx_to_metadata(run_response, sc: SpanContext) -> None:
    """把 SpanContext 写成 traceparent，落到 session_state + metadata 双通道。"""
    if run_response is None or not sc.is_valid:
        return
    tp = _sc_to_traceparent(sc)
    for attr in _LF_CTX_ATTRS:
        try:
            container = getattr(run_response, attr, None)
            if container is None:
                container = {}
                try:
                    setattr(run_response, attr, container)  # type: ignore[misc]
                except Exception:  # noqa: BLE001
                    continue  # dataclass 只读字段则跳过，试下一个通道
            if isinstance(container, dict):
                container[_LF_CTX_KEY] = tp
        except Exception:  # noqa: BLE001
            logger.warning("write trace ctx to %s failed", attr, exc_info=True)


def _read_ctx_from_metadata(run_response) -> Optional[SpanContext]:
    """按 session_state → metadata 顺序读回 SpanContext。"""
    if run_response is None:
        return None
    for attr in _LF_CTX_ATTRS:
        try:
            container = getattr(run_response, attr, None)
        except Exception:  # noqa: BLE001
            continue
        if not isinstance(container, dict):
            continue
        v = container.get(_LF_CTX_KEY)
        if v is None:
            continue
        sc = _traceparent_to_sc(v)
        if sc is not None:
            return sc
    return None


def _build_parent_ctx(session_id, user_id, run_response=None):
    """构造一个含 parent span + session/user 属性的 context，直接传给
    start_as_current_span(context=...)。比 attach + 依赖 contextvar 传播可靠，
    规避 async generator 的 context 快照问题。

    Returns:
        ctx：构造好的 context；读不到首轮 SpanContext 时只带 session/user 属性，
        此时 continue span 会按当前上下文新建。
    """
    sc = _read_ctx_from_metadata(run_response)
    ctx = context_api.get_current()
    if sc is not None and sc.is_valid:
        ctx = trace_api.set_span_in_context(NonRecordingSpan(sc), context=ctx)
    sid = _strip_loop(session_id)
    if sid:
        ctx = context_api.set_value(SpanAttributes.SESSION_ID, sid, ctx)
    if user_id:
        ctx = context_api.set_value(SpanAttributes.USER_ID, user_id, ctx)
    return ctx


def _strip_loop(session_id: Optional[str]) -> Optional[str]:
    """剥离 loop agent 的 ``:loop`` 后缀，回到 workflow 主 session_id。

    ``:loop`` 用于隔离 loop agent 消息历史（见 digital_worker_proxy_agent.py），
    但 trace 的 session.id 应统一用主 session_id，便于 Langfuse 按会话聚合。
    """
    if not session_id:
        return session_id
    s = str(session_id)
    return s[:-5] if s.endswith(":loop") else s


def _safe_name(obj, default: str) -> str:
    n = getattr(obj, "name", None) or getattr(obj, "agent_name", None) or default
    return n.replace(" ", "_").replace("-", "_")


def _common_attrs(*, session_id, user_id, run_id, kind: str) -> dict:
    attrs = {SpanAttributes.OPENINFERENCE_SPAN_KIND: kind}
    sid = _strip_loop(session_id)
    if sid:
        attrs[SpanAttributes.SESSION_ID] = sid
    if user_id:
        attrs[SpanAttributes.USER_ID] = user_id
    if run_id:
        attrs["agno.run.id"] = run_id
    return attrs


def _get(obj, key):
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def _set_io(span, result, input_str: Optional[str] = None) -> None:
    if input_str:
        span.set_attribute(SpanAttributes.INPUT_VALUE, input_str)
        span.set_attribute(SpanAttributes.INPUT_MIME_TYPE, "application/json")
    content = getattr(result, "content", None)
    if isinstance(content, str):
        span.set_attribute(SpanAttributes.OUTPUT_VALUE, content)
        span.set_attribute(SpanAttributes.OUTPUT_MIME_TYPE, "text/plain")
    rid = getattr(result, "run_id", None)
    if rid:
        span.set_attribute("agno.run.id", rid)


def _extract_wf_continue_input(workflow_run_response) -> Optional[str]:
    """workflow 级：从 step_requirements 提取用户填值。

    step_requirements: list[StepRequirement]
        .executor_requirements: list[RunRequirement]
            .user_input_schema: list[UserInputField]（name+value，get_user_input）
            .user_feedback_schema: list[UserFeedbackQuestion]（ask_user 选项）
    """
    if workflow_run_response is None:
        return None
    parts: Dict[str, Any] = {}
    for sr in (_get(workflow_run_response, "step_requirements") or []):
        for req in (_get(sr, "executor_requirements") or []):
            tool_exec = _get(req, "tool_execution")
            for f in (_get(req, "user_input_schema") or _get(tool_exec, "user_input_schema") or []):
                v = _get(f, "value")
                if v is not None:
                    parts[_get(f, "name") or "?"] = v
            for q in (_get(req, "user_feedback_schema") or _get(tool_exec, "user_feedback_schema") or []):
                sel = _get(q, "selected_options")
                if sel:
                    parts[_get(q, "question") or "?"] = sel
    return json.dumps(parts, ensure_ascii=False) if parts else None


# ------------------------------------------------------------------
# workflow 级（本项目 orchestrator.acontinue_run 走这条）
# ------------------------------------------------------------------

_CHAIN = OpenInferenceSpanKindValues.CHAIN.value


def _wf_extract(instance, args, kwargs):
    wf = instance if instance is not None else (args[0] if args else None)
    session = args[0] if args else kwargs.get("session")
    run_response = (args[2] if len(args) > 2 else None) or kwargs.get("workflow_run_response")
    session_id = _get(session, "session_id") or kwargs.get("session_id")
    user_id = _get(run_response, "user_id") or kwargs.get("user_id")
    run_id = _get(run_response, "run_id") or kwargs.get("run_id")
    return wf, session_id, user_id, run_id, run_response


async def _wrap_wf_aexecute(wrapped, instance, args, kwargs):
    """首轮 workflow ``_aexecute``：把当前 instrumentor span 的 SpanContext 写入
    run_response 的 session_state / metadata，供跨 pod continue 读回。

    与流式版本同理，依赖本补丁位于 instrumentor 内层：``await wrapped(...)``
    期间 instrumentor 的 span 处于 attach 状态，取到的就是本次 run 的 CHAIN span。
    """
    _, session_id, user_id, _, wrr = _wf_extract(instance, args, kwargs)
    sid = _strip_loop(session_id) or ""
    with using_attributes(session_id=sid, user_id=user_id or ""):
        if wrr is not None:  # current span 可能是更外层，无效则跳过
            cur = trace_api.get_current_span().get_span_context()
            if cur.is_valid:
                _write_ctx_to_metadata(wrr, cur)
        return await wrapped(*args, **kwargs)


async def _wrap_wf_aexecute_stream(wrapped, instance, args, kwargs):
    """首轮 workflow ``_aexecute_stream``：在事件循环内（instrumentor span active、
    agno 暂停 save 尚未发生）写 trace ctx 到 metadata，确保暂停落库时一并持久化。

    关键时序（agno workflow.py:3641-3644）：暂停时先 ``yield`` 暂停事件、后
    ``asave_paused_session`` 落库。wrapper 在 ``async for`` 拿到事件时 save 尚未发生、
    instrumentor 的 workflow span 仍 active（generator 停在 yield，``with span`` 未退出），
    此时写 metadata 紧接着的 save 会把它落库 → continue 跨 pod 可读。
    （等 ``async for`` 结束再写则 span 已 end、save 已发生，metadata 进不了 DB。）
    """
    _, session_id, user_id, _, wrr = _wf_extract(instance, args, kwargs)
    sid = _strip_loop(session_id) or ""
    wrote = False
    iterator = wrapped(*args, **kwargs).__aiter__()
    try:
        while True:
            # 预读和后续消费可能位于不同任务，恢复凭证不能跨越对外 yield。
            with using_attributes(session_id=sid, user_id=user_id or ""):
                try:
                    event = await anext(iterator)
                except StopAsyncIteration:
                    return
                if not wrote and wrr is not None:
                    cur = trace_api.get_current_span().get_span_context()
                    if cur.is_valid:
                        _write_ctx_to_metadata(wrr, cur)
                        wrote = True
            yield event
    finally:
        with using_attributes(session_id=sid, user_id=user_id or ""):
            await iterator.aclose()


async def _wrap_wf_acontinue(wrapped, instance, args, kwargs):
    wf, session_id, user_id, run_id, run_response = _wf_extract(instance, args, kwargs)
    name = _safe_name(wf, "Workflow")
    attrs = _common_attrs(session_id=session_id, user_id=user_id, run_id=run_id, kind=_CHAIN)
    ctx = _build_parent_ctx(session_id, user_id, run_response)
    with _tracer.start_as_current_span(f"{name}.acontinue_run", context=ctx, attributes=attrs) as span:
        inp = _extract_wf_continue_input(run_response)
        result = await wrapped(*args, **kwargs)
        _set_io(span, result, inp)
        return result


async def _wrap_wf_acontinue_stream(wrapped, instance, args, kwargs):
    wf, session_id, user_id, run_id, run_response = _wf_extract(instance, args, kwargs)
    name = _safe_name(wf, "Workflow")
    attrs = _common_attrs(session_id=session_id, user_id=user_id, run_id=run_id, kind=_CHAIN)
    ctx = _build_parent_ctx(session_id, user_id, run_response)
    last = None
    iterator = wrapped(*args, **kwargs).__aiter__()
    span = _tracer.start_span(
        f"{name}.acontinue_run_stream", context=ctx, attributes=attrs,
    )
    try:
        inp = _extract_wf_continue_input(run_response)
        if inp:
            span.set_attribute(SpanAttributes.INPUT_VALUE, inp)
            span.set_attribute(SpanAttributes.INPUT_MIME_TYPE, "application/json")
        while True:
            # 整轮共用一个 span，但每次读取都在当前任务内完成上下文恢复。
            with trace_api.use_span(span):
                try:
                    event = await anext(iterator)
                except StopAsyncIteration:
                    break
            last = getattr(event, "content", last) if hasattr(event, "content") else last
            yield event
        if isinstance(last, str):
            span.set_attribute(SpanAttributes.OUTPUT_VALUE, last)
            span.set_attribute(SpanAttributes.OUTPUT_MIME_TYPE, "text/plain")
    finally:
        try:
            with trace_api.use_span(span):
                await iterator.aclose()
        finally:
            span.end()


# ------------------------------------------------------------------
# 安装
# ------------------------------------------------------------------

def _try_wrap(mod, attr, wrapper) -> None:
    if mod is None or not hasattr(mod, attr):
        return
    if getattr(mod, f"__continue_patched_{attr}__", False):
        return
    try:
        wrapt.wrap_function_wrapper(mod, attr, wrapper)
        setattr(mod, f"__continue_patched_{attr}__", True)
    except Exception:  # noqa: BLE001
        logger.warning("failed to wrap %s.%s", getattr(mod, "__name__", mod), attr, exc_info=True)


def _patch_instrumentor_run_arguments() -> None:
    """让 instrumentor 的 ``_run_arguments`` 在 yield session_id 时自动剥 ``:loop``。

    独立于 wrap 顺序：直接替换 ``_runs_wrapper._run_arguments`` 本体，run/arun/
    run_stream/arun_stream 建 span 时都调这个函数取属性，源头改一次全覆盖。
    仅影响 langfuse span 属性生成，不改动 agno 内部对象——``AgentSession.session_id``、
    checkpoint、消息历史隔离、HITL 路由等所有依赖 ``:loop`` 的通路完全不经过这里。
    """
    try:
        from openinference.instrumentation.agno import _runs_wrapper
    except Exception:  # noqa: BLE001
        return
    if getattr(_runs_wrapper, "__loop_strip_patched__", False):
        return
    _orig = _runs_wrapper._run_arguments

    def _patched(arguments):
        for k, v in _orig(arguments):
            if k == SpanAttributes.SESSION_ID and isinstance(v, str) and v.endswith(":loop"):
                v = v[:-5]
            yield k, v

    _runs_wrapper._run_arguments = _patched
    _runs_wrapper.__loop_strip_patched__ = True


def patch() -> None:
    """安装补丁。

    必须在 ``set_tracer_provider`` 之后、``AgnoInstrumentor().instrument()`` **之前**
    调用一次（首轮 trace ctx 的写入依赖本补丁位于 instrumentor 内层，见模块说明），
    且只应在 tracing 启用时调用。幂等：重复调用不会叠加包装器。
    """
    # instrumentor _run_arguments 源头改造：剥 :loop（不依赖 wrap 顺序）
    _patch_instrumentor_run_arguments()

    # workflow 级（本项目路径）。首轮两个方法必须在 instrumentor 内层，
    # 由调用方保证安装顺序（见模块说明），这里不再做层次探测。
    try:
        from agno.workflow.workflow import Workflow
    except Exception:  # noqa: BLE001
        Workflow = None  # noqa: N806
    if Workflow is not None:
        _try_wrap(Workflow, "_aexecute", _wrap_wf_aexecute)  # 首轮：写 metadata
        _try_wrap(Workflow, "_aexecute_stream", _wrap_wf_aexecute_stream)
        _try_wrap(Workflow, "_acontinue_execute", _wrap_wf_acontinue)
        _try_wrap(Workflow, "_acontinue_execute_stream", _wrap_wf_acontinue_stream)
