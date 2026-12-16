# coding=utf-8
"""SSE 直出帧（跳过事件对象反序列化）的回归测试。

覆盖：

- 直出帧与对象路径（``_deserialize_event`` + ``_format_sse``）输出逐字段一致；
- 形状守卫：白名单事件出现安全字段集之外的键 → 回退对象路径；
- 非白名单事件始终走对象路径；
- 直出帧抛错时回退对象路径，不丢事件；
- ``_StreamQueue._consume_entries`` 的分流、上下文还原与解码失败跳过；
- 固定的高频内容事件白名单。
"""

import json
import os
import sys

import pytest
from agno.run.agent import (
    IntermediateRunContentEvent,
    RunContentEvent,
    ToolCallStartedEvent,
)
from agno.run.team import RunContentEvent as TeamRunContentEvent
from agno.run.workflow import WorkflowStartedEvent
from agno.models.response import ToolExecution
from agno.utils.serialize import json_serializer

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import redis_event_buffer as reb  # noqa: E402
from utils.event_payload import event_to_dict  # noqa: E402
from utils.json_codec import event_json_bytes  # noqa: E402

RUN_ID = "run-1"
SESSION_ID = "sess-1"


def _stored(event):
    """复现 ``add_event`` 的写入侧预处理，返回 (kind, data JSON, ctx)。"""
    event_dict = event_to_dict(event)
    event_dict.pop("model_provider_data", None)
    event_dict.pop("additional_input", None)
    event_dict = reb._drop_session_state(event_dict)
    ctx = reb._extract_context(event_dict)
    if ctx:
        reb._cached_context_serialization(tuple(sorted(ctx.items())))
        event_dict = reb._strip_context(event_dict, ctx)
    event_dict = reb._truncate_event_payload(
        event_dict, reb.DEFAULT_MAX_EVENT_BYTES
    )
    event_dict = reb._alias_keys(event_dict)
    return (
        reb._event_kind(event),
        event_json_bytes(event_dict, default=json_serializer).decode("utf-8"),
        ctx,
    )


def _merged(raw: str, ctx: dict) -> dict:
    """复现消费侧的还原：去别名 + 合并上下文。"""
    event_dict = reb._unalias_keys(json.loads(raw))
    return reb._merge_context(event_dict, ctx) if ctx else event_dict


def _parse(frame: str):
    """解析 SSE 帧为 (事件名, data 字典)。"""
    head, _, rest = frame.partition("\n")
    return head[len("event: "):], json.loads(rest[len("data: "):].strip())


@pytest.fixture(autouse=True)
def _pin_direct_frame_whitelist(monkeypatch):
    """固定白名单，隔离其他用例的临时修改。"""
    monkeypatch.setattr(
        reb, "_DIRECT_FRAME_EVENT_TYPES", reb._MERGEABLE_CONTENT_EVENT_TYPES
    )


def _content_events():
    return [
        RunContentEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            agent_name="编排智能体",
            session_id=SESSION_ID,
            content="流式内容 🙂",
            created_at=1760900000,
        ),
        RunContentEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            session_id=SESSION_ID,
            content="答案",
            reasoning_content="先分析",
            created_at=1760900001,
        ),
        RunContentEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            session_id=SESSION_ID,
            content={"a": 1, "b": ["中文", 2]},
            content_type="dict",
            created_at=1760900002,
        ),
        RunContentEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            agent_name="编排智能体",
            session_id=SESSION_ID,
            workflow_id="wf-1",
            workflow_run_id="wf-run-1",
            step_id="step-1",
            step_name="步骤一",
            step_index=2,
            content="步骤内流式内容",
            created_at=1760900006,
        ),
        TeamRunContentEvent(
            run_id=RUN_ID,
            team_id="team-1",
            team_name="数字员工组",
            session_id=SESSION_ID,
            content="团队输出",
            created_at=1760900003,
        ),
        IntermediateRunContentEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            session_id=SESSION_ID,
            content="中间输出",
            created_at=1760900004,
        ),
    ]


@pytest.mark.parametrize("event", _content_events(), ids=lambda e: type(e).__name__)
def test_direct_frame_matches_object_path(event) -> None:
    """内容事件直出帧与对象路径输出一致（事件名 + data 逐字段相等）。"""
    kind, raw, ctx = _stored(event)
    merged = _merged(raw, ctx)

    assert reb._can_format_from_dict(merged, kind) is True
    direct = _parse(reb._format_stored_event(merged, 7, RUN_ID))
    object_path = _parse(reb._format_sse(reb._deserialize_event(kind, merged), 7, RUN_ID))

    assert direct == object_path
    assert direct[1]["event_index"] == 7


def test_format_stored_event_does_not_mutate_input() -> None:
    """``_format_stored_event`` 不修改入参，保证回退路径拿到原始字典。"""
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)
    before = dict(merged)

    reb._format_stored_event(merged, 1, RUN_ID)

    assert merged == before


def test_format_stored_event_fills_missing_run_id() -> None:
    """载荷缺 ``run_id`` 时用入参兜底，语义与 ``_format_sse`` 一致。"""
    _name, payload = _parse(
        reb._format_stored_event({"event": "RunContent", "content": "x"}, 2, "fallback-run")
    )

    assert payload["run_id"] == "fallback-run"
    assert payload["event_index"] == 2


def test_shape_guard_rejects_extra_keys() -> None:
    """白名单事件出现安全字段集之外的键时回退对象路径。"""
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)
    merged["citations"] = [{"title": "文档 A"}]

    assert reb._can_format_from_dict(merged, "agent") is False


def test_shape_guard_warns_once_per_event_name(monkeypatch) -> None:
    """同一个事件名只告警一次（不逐事件构造签名）；告警记录有上限。"""
    warnings = []
    monkeypatch.setattr(reb, "log_warning", lambda *args, **kwargs: warnings.append(args))
    monkeypatch.setattr(reb, "_UNSAFE_DIRECT_FRAME_EVENTS", set())

    _kind, raw, ctx = _stored(_content_events()[0])
    first = _merged(raw, ctx)
    first["citations"] = []
    second = dict(first)

    assert reb._can_format_from_dict(first, "agent") is False
    assert reb._can_format_from_dict(second, "agent") is False
    assert len(warnings) == 1


def test_default_whitelist_covers_content_deltas() -> None:
    """默认白名单就是 3 类内容增量（与合并集口径一致）。"""
    assert reb._DIRECT_FRAME_EVENT_TYPES == frozenset(
        {"RunContent", "TeamRunContent", "RunIntermediateContent"}
    )


def test_non_whitelisted_event_uses_object_path(monkeypatch) -> None:
    """非白名单事件（含嵌套 tool 载荷）始终走对象路径。"""
    event = ToolCallStartedEvent(
        run_id=RUN_ID,
        agent_id="agent-1",
        session_id=SESSION_ID,
        tool=ToolExecution(tool_call_id="c1", tool_name="search"),
        created_at=1760900005,
    )
    kind, raw, ctx = _stored(event)
    merged = _merged(raw, ctx)

    calls = []
    original = reb._deserialize_event

    def _spy(event_kind, payload):
        calls.append(payload.get("event"))
        return original(event_kind, payload)

    monkeypatch.setattr(reb, "_deserialize_event", _spy)

    assert reb._can_format_from_dict(merged, kind) is False
    frame = _parse(reb._frame_event(merged, kind, 2, RUN_ID))

    assert calls == ["ToolCallStarted"]
    assert frame[0] == "ToolCallStarted"
    assert frame[1]["event_index"] == 2


def test_whitelist_can_be_disabled(monkeypatch) -> None:
    """白名单被清空时全部走对象路径。"""
    monkeypatch.setattr(reb, "_DIRECT_FRAME_EVENT_TYPES", frozenset())
    _kind, raw, ctx = _stored(_content_events()[0])

    assert reb._can_format_from_dict(_merged(raw, ctx), "agent") is False


def test_guard_requires_default_fields() -> None:
    """缺旧路径会用构造默认值补出的字段时回退（否则帧会少字段）。"""
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)
    merged.pop("agent_name")
    merged.pop("nested_depth")

    assert reb._can_format_from_dict(merged, "agent") is False


def test_guard_rejects_foreign_field() -> None:
    """载荷出现该事件类未声明的字段时回退（旧路径会把它过滤掉）。"""
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)
    merged["team_id"] = "team-x"

    assert reb._can_format_from_dict(merged, "agent") is False


def test_guard_rejects_missing_event_field() -> None:
    """缺 ``event`` 或为空时回退，行为与旧路径一致（该条最终会被跳过）。"""
    assert reb._can_format_from_dict({"content": "x"}, "agent") is False
    assert reb._can_format_from_dict({"event": "", "content": "x"}, "agent") is False


def test_guard_requires_matching_kind() -> None:
    """同一条内容事件换成不匹配的 kind 时不命中规则，回退对象路径。"""
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)

    assert reb._can_format_from_dict(merged, "agent") is True
    assert reb._can_format_from_dict(merged, "workflow") is False


def test_frame_event_falls_back_when_direct_format_raises(monkeypatch) -> None:
    """直出帧抛错时回退对象路径，帧仍然产出。"""

    def _boom(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(reb, "_format_stored_event", _boom)
    _kind, raw, ctx = _stored(_content_events()[0])

    name, payload = _parse(reb._frame_event(_merged(raw, ctx), "agent", 5, RUN_ID))

    assert name == "RunContent"
    assert payload["event_index"] == 5
    assert payload["content"] == "流式内容 🙂"


def test_frame_event_uses_direct_path(monkeypatch) -> None:
    """形状安全时不得调用反序列化（证明走的是直出帧）。"""

    def _boom(*args, **kwargs):
        raise AssertionError("直出帧路径不应调用 _deserialize_event")

    monkeypatch.setattr(reb, "_deserialize_event", _boom)
    _kind, raw, ctx = _stored(_content_events()[0])

    name, payload = _parse(reb._frame_event(_merged(raw, ctx), "agent", 6, RUN_ID))

    assert name == "RunContent"
    assert payload["event_index"] == 6


def test_direct_frame_stats_count_hits_and_fallbacks(monkeypatch) -> None:
    """观测计数：直出帧命中与回退分别累加。"""
    monkeypatch.setattr(reb, "_DIRECT_FRAME_STATS", {"direct": 0, "fallback": 0})

    _kind, raw, ctx = _stored(_content_events()[0])
    reb._frame_event(_merged(raw, ctx), "agent", 1, RUN_ID)

    tool_kind, tool_raw, tool_ctx = _stored(
        ToolCallStartedEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            session_id=SESSION_ID,
            tool=ToolExecution(tool_call_id="c1", tool_name="search"),
        )
    )
    reb._frame_event(_merged(tool_raw, tool_ctx), tool_kind, 2, RUN_ID)

    assert reb._DIRECT_FRAME_STATS == {"direct": 1, "fallback": 1}


def test_direct_frame_error_logs_are_limited(monkeypatch) -> None:
    """直出帧系统性失败时日志限流，事件仍通过对象路径产出。"""
    warnings = []
    monkeypatch.setattr(reb, "log_warning", lambda *args, **kwargs: warnings.append(args))
    monkeypatch.setattr(reb, "_DIRECT_FRAME_ERRORS", 0)

    def _raise(*args, **kwargs):
        raise RuntimeError("encode boom")

    monkeypatch.setattr(reb, "_format_stored_event", _raise)
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)

    frames = [
        reb._frame_event(merged, "agent", i, RUN_ID)
        for i in range(reb._DIRECT_FRAME_ERROR_LOG_LIMIT + 3)
    ]

    assert all(name == "RunContent" for name, _ in map(_parse, frames))
    assert len(warnings) == reb._DIRECT_FRAME_ERROR_LOG_LIMIT


def test_whitelist_switch_can_only_narrow(monkeypatch) -> None:
    """开关列出未登记规则的事件名也不会开启直出帧。"""
    monkeypatch.setattr(reb, "_DIRECT_FRAME_EVENT_TYPES", frozenset({"WorkflowStarted"}))
    kind, raw, ctx = _stored(WorkflowStartedEvent(
        run_id=RUN_ID, workflow_id="wf-1", workflow_name="编排流程", session_id=SESSION_ID
    ))

    assert reb._can_format_from_dict(_merged(raw, ctx), kind) is False


class _FakeBuffer:
    """``RedisEventsBuffer._adecode_stream_entries`` 所需的最小 buffer 替身。

    真实实现在上下文快照缺失时回源 Redis；用例里只用本地字典替身，避免依赖 Redis。
    """

    def __init__(self, contexts: dict) -> None:
        self._contexts = contexts

    async def _aprefetch_contexts(self, run_id, ctx_keys, contexts):
        for key in ctx_keys:
            if key in self._contexts:
                contexts[key] = self._contexts[key]

    async def _aget_context(self, run_id, ctx_key, contexts):
        if ctx_key in contexts:
            return contexts[ctx_key]
        return self._contexts.get(ctx_key)


def _stream_entry(*, idx: int, data: str, ctx_key: str | None, kind: str = "agent"):
    fields = {"idx": str(idx), "kind": kind, "data": data}
    if ctx_key:
        fields["ctx"] = ctx_key
    return (f"1-{idx}", fields)


async def _decode_entries(contexts: dict, entries: list, *, run_id: str = RUN_ID):
    """驱动实时读取路径的解码/出帧。

    3.x 下前台消费方是 ``RedisBufferEventStream.tail``，它消费
    ``RedisEventsBuffer.aread_event_batch``；两个方法的解码与出帧都在
    ``_adecode_stream_entries`` 里，故用例直接驱动该方法。
    """
    result = [("agno:events:run-1", entries)]
    return await reb.RedisEventsBuffer._adecode_stream_entries(
        _FakeBuffer(contexts), run_id, result, None
    )


@pytest.mark.asyncio
async def test_consume_entries_routes_by_whitelist(monkeypatch) -> None:
    """内容事件走直出帧、工具事件走对象路径；上下文快照被正确合并。"""
    _content_kind, content_raw, content_ctx = _stored(_content_events()[0])
    tool_kind, tool_raw, _tool_ctx = _stored(
        ToolCallStartedEvent(
            run_id=RUN_ID,
            agent_id="agent-1",
            session_id=SESSION_ID,
            tool=ToolExecution(tool_call_id="c1", tool_name="search"),
            created_at=1760900006,
        )
    )
    ctx_key = "ctx:test"

    seen_events = []
    original = reb._deserialize_event

    def _spy(kind, payload):
        seen_events.append(payload.get("event"))
        return original(kind, payload)

    monkeypatch.setattr(reb, "_deserialize_event", _spy)

    batch = await _decode_entries(
        {ctx_key: content_ctx},
        [
            _stream_entry(idx=0, data=content_raw, ctx_key=ctx_key),
            _stream_entry(idx=1, data=tool_raw, ctx_key=None, kind=tool_kind),
        ],
    )

    assert [idx for idx, _ in batch.events] == [0, 1]
    # 只有工具事件走了反序列化（内容事件走直出帧）。
    assert seen_events == ["ToolCallStarted"]

    content_name, content_payload = _parse(batch.events[0][1])
    assert content_name == "RunContent"
    assert content_payload["event_index"] == 0
    assert content_payload["run_id"] == RUN_ID
    assert content_payload["session_id"] == SESSION_ID
    assert content_payload["agent_id"] == "agent-1"

    tool_name, tool_payload = _parse(batch.events[1][1])
    assert tool_name == "ToolCallStarted"
    assert tool_payload["event_index"] == 1
    assert tool_payload["tool"]["tool_name"] == "search"


@pytest.mark.asyncio
async def test_consume_entries_skips_undecodable_entry() -> None:
    """无法解码的条目仍按既有语义跳过，不影响同批其它条目。"""
    _kind, raw, _ctx = _stored(_content_events()[1])

    batch = await _decode_entries(
        {},
        [
            ("1-0", {"idx": "0", "kind": "agent", "data": "not-json"}),
            _stream_entry(idx=1, data=raw, ctx_key=None),
        ],
    )

    assert [idx for idx, _ in batch.events] == [1]


@pytest.mark.asyncio
async def test_consume_entries_keeps_batch_alive_for_unknown_event_type() -> None:
    """未知事件类型不打断本批其它条目。

    ``agno_monkey_patch`` 在启动时安装"未知事件类型降级为 CustomEvent"的兜底，因此
    生产行为是**降级**而非跳过；用例显式安装同一补丁，避免结果依赖进程内补丁的安装
    顺序（整套件里其它用例可能已安装）。
    """
    from agno_monkey_patch import _patch_agno_run_output_event_from_dict

    _patch_agno_run_output_event_from_dict()

    _kind, raw, _ctx = _stored(_content_events()[0])
    unknown = json.dumps({"event": "FutureEvent", "content": "x", "run_id": RUN_ID})

    batch = await _decode_entries(
        {},
        [
            _stream_entry(idx=0, data=unknown, ctx_key=None),
            _stream_entry(idx=1, data=raw, ctx_key=None),
        ],
    )

    assert [idx for idx, _ in batch.events] == [0, 1]
    assert _parse(batch.events[0][1])[0] == "CustomEvent"
    name, payload = _parse(batch.events[1][1])
    assert name == "RunContent"
    assert payload["event_index"] == 1


@pytest.mark.asyncio
async def test_consume_entries_falls_back_when_context_missing(monkeypatch) -> None:
    """上下文快照缺失导致身份字段缺失时回退，由构造默认值补齐（与旧路径一致）。"""
    _kind, raw, _ctx = _stored(_content_events()[0])

    calls = []
    original = reb._deserialize_event

    def _spy(kind, payload):
        calls.append(payload.get("event"))
        return original(kind, payload)

    monkeypatch.setattr(reb, "_deserialize_event", _spy)

    batch = await _decode_entries(
        {}, [_stream_entry(idx=0, data=raw, ctx_key=None)]
    )

    assert calls == ["RunContent"]
    name, payload = _parse(batch.events[0][1])
    assert name == "RunContent"
    assert payload["agent_name"] == ""
    assert payload["nested_depth"] == 0


@pytest.mark.asyncio
async def test_consume_entries_falls_back_for_unsafe_shape(monkeypatch) -> None:
    """白名单事件带 citations 时，消费路径回退对象反序列化且帧内容完整。"""
    _kind, raw, ctx = _stored(_content_events()[0])
    merged = _merged(raw, ctx)
    merged["citations"] = [{"title": "文档 A"}]
    data = event_json_bytes(merged, default=json_serializer).decode("utf-8")

    calls = []
    original = reb._deserialize_event

    def _spy(kind, payload):
        calls.append(payload.get("event"))
        return original(kind, payload)

    monkeypatch.setattr(reb, "_deserialize_event", _spy)

    batch = await _decode_entries(
        {}, [_stream_entry(idx=0, data=data, ctx_key=None)]
    )

    assert calls == ["RunContent"]
    name, payload = _parse(batch.events[0][1])
    assert name == "RunContent"
    assert payload["citations"] == [{"title": "文档 A"}]


@pytest.mark.asyncio
async def test_consume_entries_ignores_sentinel() -> None:
    """哨兵条目不产出 SSE 帧。"""
    batch = await _decode_entries(
        {}, [("1-0", {"kind": reb._SENTINEL_KIND})]
    )

    assert batch.events == []
    assert batch.saw_sentinel is True
