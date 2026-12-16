# coding=utf-8
"""``agno_monkey_patch._patch_format_sse_event_with_index`` 的测试。

覆盖：
- 输出与 agno 标准库实现逐字节一致（event_index / run_id 注入、中文、emoji）；
- 补丁幂等，不会层层包装；
- 异常分支保持 agno 原样：降级 ``event.to_json()``，事件类型写成 ``message``。
"""

from __future__ import annotations

import json
import os
import sys

from agno.run.agent import RunContentEvent
from agno.utils.serialize import json_serializer

_SRC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"
)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)


def _install_patch():
    """安装 SSE 格式化补丁（幂等），返回 ``agno.os.utils`` 上当前生效的函数。"""
    import agno.os.utils as agno_os_utils

    from agno_monkey_patch import _patch_format_sse_event_with_index

    _patch_format_sse_event_with_index()
    return agno_os_utils.format_sse_event_with_index


def test_sse_formatter_output_matches_stdlib_byte_for_byte():
    """补丁后输出与 agno 标准库实现逐字节一致。"""
    formatter = _install_patch()
    event = RunContentEvent(
        run_id="r1",
        agent_id="a1",
        session_id="s1",
        content="中文内容🙂",
    )

    got = formatter(event, event_index=7, run_id="r1")

    # 按 agno 原实现独立算一遍期望值，避免用被测实现自证。
    expected_dict = event.to_dict()
    expected_dict["event_index"] = 7
    expected = (
        f"event: {event.event}\n"
        f"data: {json.dumps(expected_dict, separators=(',', ':'), default=json_serializer, ensure_ascii=False)}\n\n"
    )
    assert got == expected


def test_sse_formatter_injects_run_id_when_absent():
    """事件本身没有 run_id 时按入参补上，与 agno 原实现一致。"""
    formatter = _install_patch()

    class _Event:
        event = "StepStarted"
        _dict: dict

        def __init__(self) -> None:
            self._dict = {"event": "StepStarted", "step_name": "第一步"}

        def to_dict(self) -> dict:
            return dict(self._dict)

    got = formatter(_Event(), event_index=12, run_id="run-abc")

    assert got.startswith("event: StepStarted\n")
    payload = json.loads(got.split("\ndata: ", 1)[1])
    assert payload["event_index"] == 12
    assert payload["run_id"] == "run-abc"


def test_sse_patch_is_idempotent():
    """重复安装返回同一个函数，不会层层包装。"""
    first = _install_patch()
    second = _install_patch()

    assert first is second


def test_sse_patch_falls_back_to_to_json():
    """``to_dict`` 抛错时与 agno 原实现一致：降级 to_json，类型写成 message。"""
    formatter = _install_patch()

    class _BrokenEvent:
        event = "RunContent"

        def to_dict(self):
            raise RuntimeError("boom")

        def to_json(self, separators=(", ", ": "), indent=2):
            return '{"x":1}'

    assert formatter(_BrokenEvent(), 3, "r1") == 'event: message\ndata: {"x":1}\n\n'
