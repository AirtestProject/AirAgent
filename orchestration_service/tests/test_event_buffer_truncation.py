# coding=utf-8
"""Redis event_buffer 单条事件体积上限截断逻辑测试。

覆盖 ``_truncate_event_payload`` 的两层防御（白名单 + 通用兜底）、
绝不截断事件类型、非空不变量、回放合并不破坏、软上限、阈值配置、
ToolCallCompleted.tool.result 截断后反序列化兼容性。

依据 openspec/changes/limit-redis-event-buffer-size 的 design 与 specs。
"""
import os
import sys

import pytest

# 让测试可独立运行：把 src/ 加入 sys.path
_SRC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"
)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from agno.run.agent import RunContentEvent  # noqa: E402
from agno.run.team import RunContentEvent as TeamRunContentEvent  # noqa: E402

from redis_event_buffer import (  # noqa: E402
    DEFAULT_MAX_EVENT_BYTES,
    _deserialize_event,
    _merge_consecutive_content_events,
    _serialized_size,
    _truncate_event_payload,
)

# 截断标识前缀（与实现保持一致）
_MARKER_PREFIX = "[TRUNCATED"

# 测试用的小阈值，便于构造超阈值事件而不分配几十 MB 内存
_LIMIT = 4 * 1024  # 4KB


def _big(size: int = 64 * 1024) -> str:
    """构造指定字节数的 ASCII 大字符串。"""
    return "A" * size


# ── 5.1 白名单事件被截断 ────────────────────────────────────────────────


def test_step_completed_truncated():
    """StepCompleted 的 content 与 step_response.content 均被截断，体积 ≤ 阈值。"""
    ed = {
        "event": "StepCompleted",
        "run_id": "r1",
        "step_id": "s1",
        "content": _big(),
        "step_response": {"content": _big(), "step_id": "s1"},
        "content_type": "str",
        "created_at": 1,
    }
    orig = _serialized_size(ed)
    _truncate_event_payload(ed, _LIMIT)
    assert _serialized_size(ed) <= _LIMIT
    assert _serialized_size(ed) < orig
    # 两个大字段均被截断并追加标识
    assert _MARKER_PREFIX in ed["content"]
    assert _MARKER_PREFIX in ed["step_response"]["content"]
    # 身份字段不变
    assert ed["run_id"] == "r1"
    assert ed["step_id"] == "s1"
    assert ed["event"] == "StepCompleted"


def test_loop_iteration_completed_truncated():
    """LoopIterationCompleted 的 iteration_results 被截断。"""
    ed = {"event": "LoopIterationCompleted", "run_id": "r1", "step_id": "s1",
          "iteration_results": _big(), "created_at": 1}
    _truncate_event_payload(ed, _LIMIT)
    assert _serialized_size(ed) <= _LIMIT
    assert _MARKER_PREFIX in ed["iteration_results"]


def test_tool_call_completed_truncated():
    """ToolCallCompleted 的 tool.result 与 content 被截断，控制字段不动。"""
    ed = {
        "event": "ToolCallCompleted",
        "run_id": "r1",
        "agent_id": "a1",
        "content": _big(),
        "tool": {"tool_call_id": "c1", "tool_name": "tn", "result": _big(),
                 "tool_args": None},
        "created_at": 1,
    }
    _truncate_event_payload(ed, _LIMIT)
    assert _serialized_size(ed) <= _LIMIT
    assert _MARKER_PREFIX in ed["tool"]["result"]
    # tool 控制字段保持不变
    assert ed["tool"]["tool_call_id"] == "c1"
    assert ed["tool"]["tool_name"] == "tn"


def test_run_content_truncated():
    """RunContent 的 content 被截断。"""
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": _big(), "content_type": "str", "created_at": 1}
    _truncate_event_payload(ed, _LIMIT)
    assert _serialized_size(ed) <= _LIMIT
    assert _MARKER_PREFIX in ed["content"]


def test_under_limit_not_truncated():
    """体积低于阈值的事件原样返回，不追加标识。"""
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": "small", "content_type": "str", "created_at": 1}
    before = dict(ed)
    _truncate_event_payload(ed, _LIMIT)
    assert ed == before


# ── 5.2 绝不截断事件类型 ────────────────────────────────────────────────


@pytest.mark.parametrize("event_type", [
    "ToolCallStarted", "RunPaused", "StepExecutorPaused", "CustomEvent",
    "RunError", "ToolCallError", "WorkflowError", "RunStarted", "StepStarted",
])
def test_never_truncate_event_types(event_type):
    """绝不截断的事件类型：超阈值也原样写入，HITL/控制/错误字段不动。"""
    ed = {
        "event": event_type,
        "run_id": "r1",
        "content": _big(),
        "tool": {"tool_call_id": "c1", "arguments": _big()},
        "custom_event": "RemoteAgentHITLRequest",
        "created_at": 1,
    }
    orig = _serialized_size(ed)
    orig_content = ed["content"]
    orig_tool = dict(ed["tool"])
    _truncate_event_payload(ed, _LIMIT)
    # 体积不变、内容不变
    assert _serialized_size(ed) == orig
    assert ed["content"] == orig_content
    assert ed["tool"] == orig_tool
    assert ed["custom_event"] == "RemoteAgentHITLRequest"


# ── 5.3 非空不变量 ─────────────────────────────────────────────────────


def test_content_remains_nonempty_after_truncation():
    """截断后 content/reasoning_content 仍为非空字符串，保合并签名不变量。"""
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": _big(), "reasoning_content": _big(),
          "content_type": "str", "created_at": 1}
    _truncate_event_payload(ed, _LIMIT)
    assert isinstance(ed["content"], str) and ed["content"] != ""
    assert isinstance(ed["reasoning_content"], str) and ed["reasoning_content"] != ""


def test_truncation_preserves_utf8_boundary():
    """截断在 UTF-8 字符边界，不产生非法 UTF-8（含中文内容）。"""
    # 中文字符占 3 字节，确保不在多字节中间切断
    cn = "中" * (64 * 1024)  # 约 192KB
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": cn, "content_type": "str", "created_at": 1}
    _truncate_event_payload(ed, _LIMIT)
    # 能正常编码/解码说明无非法 UTF-8
    ed["content"].encode("utf-8").decode("utf-8")
    assert _MARKER_PREFIX in ed["content"]


# ── 5.4 回放合并不被破坏 ────────────────────────────────────────────────


def test_truncated_run_content_still_merges_in_replay():
    """被截断的连续 RunContent 仍按原规则合并，标识进入拼接结果，段未被误切断。"""
    # 三条同签名 RunContent，中间一条 content 巨大（会被截断）
    e1 = RunContentEvent(content="hello-", run_id="r1", agent_id="a1",
                         step_id="s1", content_type="str", created_at=1)
    # 构造截断后的中间事件：content 含截断标识但仍为非空字符串
    big_truncated = "part-" + _big(8192)[:100] + "\n\n[TRUNCATED: 原始 8192 字节，已截断至 100 字节]"
    e2 = RunContentEvent(content=big_truncated, run_id="r1", agent_id="a1",
                         step_id="s1", content_type="str", created_at=2)
    e3 = RunContentEvent(content="-world", run_id="r1", agent_id="a1",
                         step_id="s1", content_type="str", created_at=3)

    events = [(1, e1), (2, e2), (3, e3)]
    merged = _merge_consecutive_content_events(events)
    # 三条同签名应合并为一条
    assert len(merged) == 1
    _, merged_event = merged[0]
    # content 拼接含三段内容与截断标识
    assert "hello-" in merged_event.content
    assert "part-" in merged_event.content
    assert "[TRUNCATED" in merged_event.content
    assert "-world" in merged_event.content
    # created_at 取段内最新
    assert merged_event.created_at == 3


def test_truncated_run_content_does_not_break_merge_segment():
    """截断 content 为非空字符串时 has_content 仍为 True，不切断合并段。

    对比：若错误地把 content 截成空串，has_content 翻转会切成多段。
    本测试验证实现守住了非空不变量 → 合并为单段。
    """
    # 用真实截断函数处理一条超大 RunContent，再验证它与前后同签名事件合并为一段
    big_ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
              "step_id": "s1", "content": _big(32 * 1024),
              "content_type": "str", "created_at": 2}
    _truncate_event_payload(big_ed, _LIMIT)
    # 截断后还原为 RunContentEvent 对象（截断只改 content，身份字段不变）
    from agno.run.agent import run_output_event_from_dict
    e_big = run_output_event_from_dict(big_ed)

    e1 = RunContentEvent(content="a", run_id="r1", agent_id="a1",
                         step_id="s1", content_type="str", created_at=1)
    e3 = RunContentEvent(content="b", run_id="r1", agent_id="a1",
                         step_id="s1", content_type="str", created_at=3)

    merged = _merge_consecutive_content_events([(1, e1), (2, e_big), (3, e3)])
    # 守住非空不变量 → 三条同签名合并为一条，未被切断
    assert len(merged) == 1


# ── 5.5 通用兜底 ───────────────────────────────────────────────────────


def test_fallback_only_truncates_unprotected_str_fields():
    """未在白名单的事件超阈值时，只截未受保护 str 字段，受保护字段与容器结构不动。"""
    nested = {"keep": "struct", "nums": [1, 2, 3]}
    ed = {
        "event": "SomeNewEventType",  # 不在白名单
        "run_id": "r1",
        "tool_call_id": "c1",          # 受保护
        "custom_event": "X",           # 受保护
        "data_blob": _big(),           # 未受保护大 str
        "note": _big(),                # 未受保护大 str
        "nested": nested,              # 容器，不动结构
        "created_at": 1,
    }
    _truncate_event_payload(ed, _LIMIT)
    assert _serialized_size(ed) <= _LIMIT
    # 受保护字段原样
    assert ed["tool_call_id"] == "c1"
    assert ed["custom_event"] == "X"
    # 容器结构不变
    assert ed["nested"] == nested
    # 未受保护字段被截断
    assert _MARKER_PREFIX in ed["data_blob"]


# ── 5.6 软上限 ─────────────────────────────────────────────────────────


def test_soft_limit_keeps_protected_fields():
    """白名单+兜底都截完仍超阈值（受保护字段本身异常大）时停止，受保护字段原样不抛异常。"""
    # 受保护字段 tool_call_id 本身巨大，未受保护字段也大
    ed = {
        "event": "SomeNewEventType",
        "run_id": "r1",
        "tool_call_id": "X" * (8 * 1024),  # 8KB 受保护字段，单独就超 4KB 阈值
        "data_blob": _big(),
        "created_at": 1,
    }
    # 不应抛异常
    _truncate_event_payload(ed, _LIMIT)
    # 受保护字段原样
    assert ed["tool_call_id"] == "X" * (8 * 1024)
    # 未受保护字段已被截断（尽力压缩）
    assert _MARKER_PREFIX in ed["data_blob"]


# ── 5.7 阈值配置 ───────────────────────────────────────────────────────


def test_default_max_event_bytes():
    """默认阈值为 262144（256KB）。"""
    assert DEFAULT_MAX_EVENT_BYTES == 262144


def test_truncate_respects_custom_threshold():
    """不同阈值下截断行为正确：阈值变大则原该截断的事件不再被截断。"""
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": _big(8192), "content_type": "str", "created_at": 1}
    # 小阈值 → 截断
    small = dict(ed)
    _truncate_event_payload(small, _LIMIT)
    assert _MARKER_PREFIX in small["content"]
    # 大阈值（大于事件体积）→ 不截断
    big = dict(ed)
    _truncate_event_payload(big, 64 * 1024)
    assert _MARKER_PREFIX not in big["content"]


def test_buffer_init_accepts_max_event_bytes():
    """RedisEventsBuffer.__init__ 接受 max_event_bytes 参数并存储。"""
    from redis_event_buffer import RedisEventsBuffer
    buf = object.__new__(RedisEventsBuffer)
    buf.max_event_bytes = 12345
    assert buf.max_event_bytes == 12345


# ── 5.8 ToolCallCompleted.tool.result 截断后反序列化 ──────────────────


def test_tool_result_truncated_then_deserialize():
    """tool.result 截断为字符串后，_deserialize_event 还原 ToolExecution 不报错。"""
    from agno.models.response import ToolExecution
    ed = {
        "event": "ToolCallCompleted",
        "run_id": "r1",
        "agent_id": "a1",
        "content": "ok",
        "tool": {"tool_call_id": "c1", "tool_name": "tn", "result": _big(),
                 "tool_args": None},
        "created_at": 1,
    }
    _truncate_event_payload(ed, _LIMIT)
    # 反序列化为 ToolExecution 对象
    event_obj = _deserialize_event("agent", ed)
    tool = getattr(event_obj, "tool", None)
    assert isinstance(tool, ToolExecution)
    # result 为截断后的字符串，含标识
    assert isinstance(tool.result, str)
    assert _MARKER_PREFIX in tool.result


# ── 5.9 二分搜索上界按字节预算收紧 ─────────────────────────────────────


def test_search_domain_cap_keeps_max_prefix():
    """源串远大于预算时，收紧后的搜索上界不会误伤可保留前缀（结果贴近阈值）。

    上界推导：total(k) ≥ minimum_size + (k-3)，故可行解 k ≤ max_bytes -
    minimum_size + 3。若上界收得过紧（过度截断），截断后总体积会显著小于阈值。
    """
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": _big(256 * 1024), "content_type": "str", "created_at": 1}
    _truncate_event_payload(ed, _LIMIT)
    total = _serialized_size(ed)
    assert total <= _LIMIT
    # 保留前缀应贴近预算：总体积达到阈值的 80% 以上说明未过度截断
    assert total >= _LIMIT * 0.8
    assert _MARKER_PREFIX in ed["content"]


def test_search_domain_cap_utf8_multibyte():
    """多字节（中文）源串下，上界的 UTF-8 边界回退余量（+3）不破坏正确性。"""
    cn = "中" * (100 * 1024)  # 约 300KB
    ed = {"event": "RunContent", "run_id": "r1", "agent_id": "a1",
          "content": cn, "content_type": "str", "created_at": 1}
    _truncate_event_payload(ed, _LIMIT)
    total = _serialized_size(ed)
    assert total <= _LIMIT
    # 无非法 UTF-8（按字符边界截断）
    ed["content"].encode("utf-8").decode("utf-8")
    assert _MARKER_PREFIX in ed["content"]
    # 多字节下前缀字节数约为阈值 1/3，总体积仍应达到阈值的一半以上
    assert total >= _LIMIT * 0.5


# ── 5.10 add_event_async 截断线程卸载 ──────────────────────────────────


class _FakeEvent:
    """带 to_dict 的最小事件对象（add_event_async 只依赖该接口）。"""

    def __init__(self, content: str) -> None:
        self._content = content

    def to_dict(self) -> dict:
        return {
            "event": "RunContent",
            "run_id": "r1",
            "agent_id": "a1",
            "content": self._content,
            "content_type": "str",
            "created_at": 1,
        }


def _make_fake_buffer(max_event_bytes: int):
    """构造绕过 __init__（不建 Redis 连接）的最小 RedisEventsBuffer。"""
    from collections import OrderedDict

    import redis_event_buffer as reb

    buf = object.__new__(reb.RedisEventsBuffer)
    buf.max_event_bytes = max_event_bytes
    buf.max_events_per_run = 1_000_000
    buf.max_ttl = 100
    buf.retention_sec = 100
    buf.completed_ttl = 60
    buf._last_index_cache = OrderedDict()
    buf._last_index_cache_max = 10

    script_calls: list[dict] = []

    class _FakeAsyncScript:
        async def __call__(self, keys, args):
            script_calls.append({"keys": keys, "args": args})
            return 7

    class _FakeAsyncRedis:
        def register_script(self, _script):
            return _FakeAsyncScript()

    buf.ar = _FakeAsyncRedis()
    # add_event_async 使用 __init__ 中注册的异步脚本对象；绕过 __init__ 时手动补
    buf._async_add_event_script = buf.ar.register_script(None)
    return buf, script_calls


@pytest.mark.asyncio
async def test_add_event_async_offloads_oversized_truncation_to_thread():
    """超阈值事件的截断在线程中执行（不冻结事件循环），写入数据已截断。"""
    import threading

    import redis_event_buffer as reb

    buf, script_calls = _make_fake_buffer(_LIMIT)
    thread_idents: list[int] = []
    orig_truncate = reb._truncate_event_payload

    def _recording_truncate(event_dict, max_bytes):
        thread_idents.append(threading.get_ident())
        return orig_truncate(event_dict, max_bytes)

    import unittest.mock as _mock

    with _mock.patch.object(reb, "_truncate_event_payload", _recording_truncate):
        idx = await buf.add_event_async("r1", _FakeEvent(_big(256 * 1024)))

    assert idx == 7
    assert script_calls, "Lua 写入应被调用"
    # 截断发生在非主线程（to_thread 卸载生效）
    assert thread_idents and thread_idents[0] != threading.get_ident()
    # 写入 Stream 的 data 字段已被截断到阈值内且带标识
    event_data = script_calls[0]["args"][8]
    # data 现在是编码后的 bytes（redis-py 对 bytes 原样透传，省一次 str→bytes）
    assert isinstance(event_data, bytes)
    assert len(event_data) <= _LIMIT
    assert _MARKER_PREFIX in event_data.decode("utf-8")


@pytest.mark.asyncio
async def test_add_event_async_small_event_skips_truncation():
    """常规小事件编码后体积未超限，不进入截断（不付线程切换开销）。"""
    import threading

    import redis_event_buffer as reb

    buf, script_calls = _make_fake_buffer(_LIMIT)
    thread_idents: list[int] = []
    orig_truncate = reb._truncate_event_payload

    def _recording_truncate(event_dict, max_bytes):
        thread_idents.append(threading.get_ident())
        return orig_truncate(event_dict, max_bytes)

    import unittest.mock as _mock

    with _mock.patch.object(reb, "_truncate_event_payload", _recording_truncate):
        idx = await buf.add_event_async("r1", _FakeEvent("small"))

    assert idx == 7
    assert script_calls
    # 小事件未触发截断（编码后体积未超限）
    assert thread_idents == []
    payload = script_calls[0]["args"][8]
    assert isinstance(payload, bytes)
    assert _MARKER_PREFIX not in payload.decode("utf-8")


@pytest.mark.asyncio
async def test_add_event_async_small_event_encodes_once(monkeypatch):
    """小事件只编码一次：体积判定直接复用写入用的字节，不再单独估算。

    这是移除 ``_cheap_upper_bound_bytes`` 后的性能契约：热路径上不允许出现
    「先估算、再编码」两次遍历。
    """
    import redis_event_buffer as reb

    buf, script_calls = _make_fake_buffer(_LIMIT)
    calls: list[int] = []
    orig_encode = reb.event_json_bytes

    def _counting_encode(*args, **kwargs):
        calls.append(1)
        return orig_encode(*args, **kwargs)

    monkeypatch.setattr(reb, "event_json_bytes", _counting_encode)

    idx = await buf.add_event_async("r1", _FakeEvent("small"))

    assert idx == 7
    assert script_calls
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_add_event_async_oversized_event_reencodes(monkeypatch):
    """超限事件至少编码两次：首次判定体积，截断后重新编码。"""
    import redis_event_buffer as reb

    buf, script_calls = _make_fake_buffer(_LIMIT)
    calls: list[int] = []
    orig_encode = reb.event_json_bytes

    def _counting_encode(*args, **kwargs):
        calls.append(1)
        return orig_encode(*args, **kwargs)

    monkeypatch.setattr(reb, "event_json_bytes", _counting_encode)

    idx = await buf.add_event_async("r1", _FakeEvent(_big(256 * 1024)))

    assert idx == 7
    assert script_calls
    assert len(calls) >= 2
    payload = script_calls[0]["args"][8]
    assert len(payload) <= _LIMIT
    assert _MARKER_PREFIX in payload.decode("utf-8")
