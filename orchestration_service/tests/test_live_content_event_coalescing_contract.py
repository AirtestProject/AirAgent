# coding=utf-8
"""实时内容合并的对外契约（agno 3.x）。

- 落库形态不变：开启合并后当前 run 的事件列表与落库过滤结果与关闭时逐条一致；
- 事件出口只有一处：静态检查 ``/runs`` 与 ``/continue`` 都经合并出口，且没有
  绕过合并直接消费适配器的调用点；
- 开关与参数：默认开启、显式启用、非法值回退；
- 关闭时未送达事件的恢复只在 run 未进入终态时补写。
"""

from __future__ import annotations

import ast
import asyncio
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from agno.os import event_streams
from agno.os.utils import format_sse_event_with_index
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.workflow import Workflow

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from configuration import Configuration  # noqa: E402
from settings import get_settings  # noqa: E402
from live_coalescing_testkit import (  # noqa: E402
    Harness,
    agent_content,
    make_coalescer,
    tool_call_event,
)
from redis_event_buffer import RedisEventsBuffer  # noqa: E402
from redis_event_stream import RedisBufferEventStream  # noqa: E402
from workflow.content_event_coalescer import (  # noqa: E402
    acoalesce_content_events,
    create_live_content_coalescer,
)
from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402

WORKFLOW_SOURCE = Path(_SRC_DIR) / "workflow" / "orchestration_workflow.py"


@pytest.mark.asyncio
@pytest.mark.parametrize("during_redis_write", [False, True], ids=["before-write", "during-write"])
async def test_storage_merge_does_not_repeat_live_content(during_redis_write):
    """实际落库合并提前读到后续片段时，Redis 和 SSE 仍按原顺序各发送一次。"""
    class StorageWorkflow(EventStorageFilterMixin, Workflow):
        """使用实际工作流处理及发布入口。"""

    run = WorkflowRunOutput(run_id="test-coalesce")
    workflow = StorageWorkflow(store_events=True)
    redis_started = asyncio.Event()
    second_processed = asyncio.Event()
    redis_payloads = []

    async def lua_write(keys, args):
        """捕获 Redis 已编码的数据，并精确安排第二个片段到达的时机。"""
        redis_payloads.append(json.loads(args[8])["content"])
        if during_redis_write and len(redis_payloads) == 1:
            redis_started.set()
            await second_processed.wait()
        return len(redis_payloads)

    client = Mock()
    client.register_script.return_value = lua_write
    event_streams.set_event_stream(RedisBufferEventStream(RedisEventsBuffer(client, client)))

    first = agent_content("你", reasoning="思", content_type="str")
    second = agent_content("好", reasoning="考", content_type="str")

    async def source():
        """从真实的 `_handle_event` 产生两个连续增量。"""
        yield workflow._handle_event(first, run)
        if during_redis_write:
            await redis_started.wait()
        outgoing = workflow._handle_event(second, run)
        second_processed.set()
        yield outgoing

    sse_payloads = []
    coalescer = make_coalescer(window_ms=1 if during_redis_write else 30)
    async with asyncio.timeout(3):
        async for event in acoalesce_content_events(source(), coalescer):
            index = await workflow._apublish_stream_event(event, run.run_id)
            frame = format_sse_event_with_index(event, event_index=index, run_id=run.run_id)
            payload = json.loads(frame.splitlines()[1].removeprefix("data: "))
            sse_payloads.append((payload["event_index"], payload["content"], payload["reasoning_content"]))

    if during_redis_write:
        assert sse_payloads == [(1, "你", "思"), (2, "好", "考")]
        assert redis_payloads == ["你", "好"]
    else:
        assert sse_payloads == [(1, "你好", "思考")]
        assert redis_payloads == ["你好"]
    [stored] = workflow._prepare_events_for_storage(run.events, set())
    assert stored.content == "你好"
    assert stored.reasoning_content == "思考"
    if during_redis_write:
        assert stored.event_index == 1


def _calls_in(source_tree: ast.AST, function_name: str) -> set[str]:
    """返回某函数体内直接出现的 ``obj.method(...)`` 方法名集合。"""
    for node in ast.walk(source_tree):
        if isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)) and node.name == function_name:
            return {
                call.func.attr
                for call in ast.walk(node)
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
            }
    raise AssertionError(f"未找到函数 {function_name}")


def _storage_shape(events: list) -> list[tuple]:
    """按落库入口处理事件，返回可比较的形态快照。"""
    prepared = EventStorageFilterMixin._prepare_events_for_storage(list(events), set())
    return [
        (
            getattr(event, "event", None),
            getattr(event, "content", None),
            getattr(event, "reasoning_content", None),
        )
        for event in prepared
    ]


# ----------------------------------------------------------------------
# 配置
# ----------------------------------------------------------------------
def test_coalescing_config_defaults_to_enabled() -> None:
    """默认开启，窗口参数为 5 条 / 30 毫秒。

    字段默认值在模块导入时由环境变量求值：进程环境显式设置了开关时，默认值本就
    等于环境值，本用例无从校验代码默认值（例如按关闭模式跑回归），直接跳过。
    """
    if os.environ.get("LIVE_CONTENT_COALESCE_ENABLED") is not None:
        pytest.skip("进程环境显式设置了 LIVE_CONTENT_COALESCE_ENABLED")

    fields = Configuration.model_fields

    assert fields["live_content_coalesce_enabled"].default is True
    assert fields["live_content_coalesce_max_events"].default == 5
    assert fields["live_content_coalesce_window_ms"].default == 30


@pytest.mark.parametrize(("raw", "expected"), [
    ("abc", 5), ("0", 5), ("8", 8), (None, 5),
])
def test_positive_int_env_falls_back_on_invalid_value(
    monkeypatch: pytest.MonkeyPatch, raw: str | None, expected: int,
) -> None:
    """非法取值回退默认值（纯性能优化，配置写错不应让进程启动失败）。"""
    if raw is None:
        monkeypatch.delenv("LIVE_CONTENT_COALESCE_MAX_EVENTS", raising=False)
    else:
        monkeypatch.setenv("LIVE_CONTENT_COALESCE_MAX_EVENTS", raw)
    assert get_settings().live_content_coalesce.max_events == expected


def test_factory_returns_none_when_disabled() -> None:
    """开关关闭时不创建任何合并状态。"""
    disabled = SimpleNamespace(
        live_content_coalesce_enabled=False,
        live_content_coalesce_max_events=5,
        live_content_coalesce_window_ms=30,
    )
    enabled = SimpleNamespace(
        live_content_coalesce_enabled=True,
        live_content_coalesce_max_events=3,
        live_content_coalesce_window_ms=15,
    )

    assert create_live_content_coalescer(disabled) is None

    coalescer = create_live_content_coalescer(enabled)
    assert coalescer is not None
    assert coalescer.max_events == 3
    assert coalescer.window_seconds == pytest.approx(0.015)


# ----------------------------------------------------------------------
# 事件出口
# ----------------------------------------------------------------------
def test_both_event_exits_go_through_coalescing() -> None:
    """``/runs`` 与 ``/continue`` 两个出口都经合并出口，且不再直接消费适配器。"""
    tree = ast.parse(WORKFLOW_SOURCE.read_text(encoding="utf-8"))

    for function_name in ("_aexecute_stream", "_aiter_continue_events"):
        calls = _calls_in(tree, function_name)
        assert "_aiter_coalesced_loop_events" in calls, f"{function_name} 未接入合并出口"
        assert "_adapt_loop_workflow_events" not in calls, f"{function_name} 绕过了合并出口"


def test_adapter_is_only_consumed_by_the_coalescing_exit() -> None:
    """``_adapt_loop_workflow_events`` 只允许被合并出口消费（防止新增入口遗漏合并）。"""
    tree = ast.parse(WORKFLOW_SOURCE.read_text(encoding="utf-8"))

    callers = [
        node.name
        for node in ast.walk(tree)
        if isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef))
        and "_adapt_loop_workflow_events" in _calls_in(tree, node.name)
    ]

    assert callers == ["_aiter_coalesced_loop_events"]


# ----------------------------------------------------------------------
# 落库形态
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_storage_shape_unchanged_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """开启合并后，落库过滤结果与关闭时逐条一致（合并只作用于实时出口）。"""
    enabled_harness = Harness(monkeypatch, coalescer=make_coalescer())
    await enabled_harness.adrive_runs(
        [agent_content("你"), agent_content("好"), tool_call_event()]
    )

    disabled_harness = Harness(monkeypatch, coalescer=None)
    await disabled_harness.adrive_runs(
        [agent_content("你"), agent_content("好"), tool_call_event()]
    )

    enabled_raw = enabled_harness.run_response.events
    disabled_raw = disabled_harness.run_response.events
    # 当前 run 的事件列表由框架执行循环写入，合并不得就地改写它。
    # 适配器会额外落库一条合成的 PlanExecutorStarted（DB 回放序号需要），
    # 它不属于内容事件，比较内容形态前先排除。
    enabled_content = [
        event
        for event in enabled_raw
        if getattr(event, "custom_event", None) != "PlanExecutorStarted"
    ]
    assert [getattr(event, "content", None) for event in enabled_content] == ["你", "好", None]
    assert _storage_shape(enabled_raw) == _storage_shape(disabled_raw)


# ----------------------------------------------------------------------
# 关闭时的未送达事件恢复
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_recovery_skipped_once_run_is_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    """run 已写终态后不再补写，避免回放出现"终态之后还有内容"。"""
    from utils.event_stream import acomplete_run

    harness = Harness(monkeypatch, coalescer=make_coalescer())
    await harness.adrive_runs([agent_content("完整")])

    await harness.workflow._arecover_unpublished_event(
        agent_content("补写"), harness.run_id
    )
    assert harness.buffer_contents()[-1] == "补写"

    await acomplete_run(harness.run_id, RunStatus.completed)
    before = len(harness.buffer_events())

    await harness.workflow._arecover_unpublished_event(
        agent_content("迟到"), harness.run_id
    )
    assert len(harness.buffer_events()) == before
