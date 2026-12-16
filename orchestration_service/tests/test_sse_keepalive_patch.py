# coding=utf-8
"""``agno_sse_keepalive_patch`` 的测试。

远端 AgentOS 在长任务期间推送的 ``heartbeat`` 保活帧（以及 ``Heartbeat`` 混写、
``WorkflowSessionInfo`` 信息帧、agent 流的 ``RunKeepAlive`` 保活帧）不属于 agno
事件模型：工作流流上会被 agno ``AgentOSClient._parse_sse_events`` 当作未知事件打
ERROR + 完整堆栈（线上 ``pipeline_workflow`` 每个活跃 run 每 30 秒一条）；agent 流
上会被本项目兜底工厂降级成 ``CustomEvent`` 并打 WARNING（每 4～12 秒一条，事件
还会推给 SSE、写进 run_data）。本组用例覆盖：

1. 根因回归：agno 工作流事件工厂确实不认 ``heartbeat``；
2. 补丁后保活帧被丢弃、同流里的正常事件照常解析；
3. 保活帧在进入 ``event_parser`` 之前就被拦下（不再触发 agno 的异常日志）；
4. 其它未知事件仍交给 agno 原逻辑处理，补丁不扩大吞噬范围；
5. 补丁幂等；
6. 线上出现的变体帧（大小写混写 + ``event_type`` 键、``WorkflowSessionInfo``、
   ``RunKeepAlive``）同样被拦截；
7. ``RunKeepAlive`` 不再降级成 ``CustomEvent``，也不再产生任何 WARNING/debug 日志。
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Iterator

import pytest

_SRC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"
)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)


# 线上日志里的真实保活帧（只截断到已知字段）。
_HEARTBEAT = {
    "created_at": 1793328309,
    "event": "heartbeat",
    "workflow_id": "pipeline_workflow",
    "workflow_name": "pipeline_workflow",
    "run_id": "run-1",
    "session_id": "sess-1",
}

# 线上远端的保活帧变体：``event`` 大写驼峰、语义放在 ``event_type`` 键上。
_HEARTBEAT_MIXED_CASE = {
    "event": "Heartbeat",
    "event_type": "heartbeat",
    "session_id": "d129258e-7a14-4e17-bd2e-4339becf665d",
    "run_id": "run-1",
}

# 线上远端工作流推送的会话元数据信息帧。
_WORKFLOW_SESSION_INFO = {
    "event": "WorkflowSessionInfo",
    "session_id": "d129258e-7a14-4e17-bd2e-4339becf665d",
    "user_id": "demo-user",
}

# 线上 agent 流保活帧（每 4～12 秒一帧）：不属于 agno 事件模型，补丁前
# 会被兜底工厂降级成 CustomEvent + WARNING，并计入 run_data。
_RUN_KEEP_ALIVE = {
    "created_at": 1793880199,
    "event": "RunKeepAlive",
    "agent_id": "remote-agent",
    "agent_name": "Remote Agent",
    "run_id": "32b38d78cf75496bbb4701ba2d16e3ed",
    "session_id": "550870f0-0d46-4d57-b139-ef2d2ec17f61",
    "nested_depth": 0,
    "status": "running",
    "remote_run_id": "fc0800c527d94eeeaaf49b7b4cbd188c",
    "elapsed_seconds": 952,
}

_WORKFLOW_STARTED = {
    "created_at": 1793328310,
    "event": "WorkflowStarted",
    "workflow_id": "pipeline_workflow",
    "workflow_name": "pipeline_workflow",
    "run_id": "run-1",
    "session_id": "sess-1",
}


@pytest.fixture(autouse=True)
def _patched_client_sse() -> Iterator[None]:
    """每个用例安装补丁，结束后还原类方法，避免影响其它测试文件。"""
    from agno.client.os import AgentOSClient

    from agno_sse_keepalive_patch import install

    original = AgentOSClient._parse_sse_events
    install()
    try:
        yield
    finally:
        AgentOSClient._parse_sse_events = original


def _frame(payload: dict) -> str:
    """把事件字典包装成 agno 客户端读取的一行 SSE 文本。"""
    return "data: " + json.dumps(payload) + "\n"


async def _parse(frames: list[str], event_parser) -> list:
    """用真实 AgentOSClient 解析给定的 SSE 行序列，返回产出的事件列表。"""
    from agno.client.os import AgentOSClient

    async def raw_stream():
        for frame in frames:
            yield frame

    client = AgentOSClient("http://worker.invalid")
    return [
        event async for event in client._parse_sse_events(raw_stream(), event_parser)
    ]


def test_agno_workflow_factory_rejects_heartbeat():
    """根因：agno 工作流事件工厂不认识 heartbeat，这正是要拦掉的 ValueError。"""
    from agno.run.workflow import workflow_run_output_event_from_dict

    with pytest.raises(ValueError, match="Unknown workflow event type: heartbeat"):
        workflow_run_output_event_from_dict(dict(_HEARTBEAT))


@pytest.mark.asyncio
async def test_heartbeat_frame_is_skipped_and_next_event_parses():
    """保活帧被丢弃，同一流里的正常事件仍按 agno 标准解析。"""
    from agno.run.workflow import WorkflowStartedEvent, workflow_run_output_event_from_dict

    events = await _parse(
        [_frame(_HEARTBEAT), "\n", _frame(_WORKFLOW_STARTED)],
        workflow_run_output_event_from_dict,
    )

    assert [type(event) for event in events] == [WorkflowStartedEvent]
    assert events[0].workflow_id == "pipeline_workflow"
    assert events[0].run_id == "run-1"


@pytest.mark.asyncio
async def test_keepalive_frame_never_reaches_event_parser():
    """保活帧在进入 ``event_parser`` 之前就被拦下，因此不会再产生 agno 的异常日志。"""
    seen: list[str] = []

    def parser(event_dict: dict) -> dict:
        seen.append(event_dict["event"])
        return event_dict

    events = await _parse(
        [_frame(_HEARTBEAT), _frame(_WORKFLOW_STARTED), _frame(_HEARTBEAT)],
        parser,
    )

    assert seen == ["WorkflowStarted"]
    assert [event["event"] for event in events] == ["WorkflowStarted"]


@pytest.mark.asyncio
async def test_only_keepalive_event_types_are_dropped():
    """其它未知事件仍交给 agno 原逻辑（抛 ValueError 后被吞掉），补丁不越权吞事件。"""
    seen: list[str] = []

    def parser(event_dict: dict) -> dict:
        seen.append(event_dict["event"])
        if event_dict["event"] == "Mystery":
            # 模拟 agno 事件工厂对未知类型的抛错，验证它仍会穿过滤镜到达原解析逻辑
            raise ValueError("Unknown workflow event type: Mystery")
        return event_dict

    events = await _parse(
        [_frame(_HEARTBEAT), _frame({"event": "Mystery"}), _frame(_WORKFLOW_STARTED)],
        parser,
    )

    assert seen == ["Mystery", "WorkflowStarted"]
    assert events == [_WORKFLOW_STARTED]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "quiet_frame",
    [
        _HEARTBEAT,
        _HEARTBEAT_MIXED_CASE,
        _WORKFLOW_SESSION_INFO,
        _RUN_KEEP_ALIVE,
    ],
    ids=["heartbeat", "heartbeat-mixed-case", "workflow-session-info", "run-keep-alive"],
)
async def test_production_quiet_frame_variants_are_skipped(quiet_frame):
    """线上实际出现的可忽略帧变体都不得进入 ``event_parser``、不得产出事件。

    回归：只匹配小写 ``event`` 键时会漏掉 ``{"event":"Heartbeat","event_type":
    "heartbeat"}``（远端）与 ``{"event":"WorkflowSessionInfo",...}``（远端
    工作流元数据帧），两者仍会打 ERROR 堆栈；``RunKeepAlive`` 则会漏到兜底工厂，
    被降级成 ``CustomEvent`` 并打 WARNING、写进 run_data。
    """
    seen: list[str] = []

    def parser(event_dict: dict) -> dict:
        seen.append(event_dict["event"])
        return event_dict

    events = await _parse(
        [_frame(quiet_frame), _frame(_WORKFLOW_STARTED)], parser
    )

    assert seen == ["WorkflowStarted"]
    assert [event["event"] for event in events] == ["WorkflowStarted"]


@pytest.mark.asyncio
async def test_run_keep_alive_produces_no_event_and_no_warning():
    """agent 流保活帧不得再降级成 CustomEvent，也不得打任何日志。

    修复前：帧漏到 ``agno_monkey_patch`` 的未知事件兜底工厂，生成
    ``CustomEvent(custom_event="RunKeepAlive")`` 并输出带整份载荷的 WARNING
    （线上每 4～12 秒一条、单 run 数百条，事件还会推给 SSE 并写入 run_data）。

    注：``agno`` logger 的 ``propagate=False``，``caplog`` 收集不到，故直接给该
    logger 挂收集器；同时用"未知类型事件仍应产生 ERROR"作对照，证明收集器有效。
    """
    import logging

    from agno.run.agent import run_output_event_from_dict
    from agno.utils.log import logger as agno_logger

    class _Collector(logging.Handler):
        def __init__(self) -> None:
            super().__init__()
            self.records: list[logging.LogRecord] = []

        def emit(self, record: logging.LogRecord) -> None:
            self.records.append(record)

    collector = _Collector()
    original_handlers = agno_logger.handlers[:]
    original_level = agno_logger.level
    agno_logger.handlers = [collector]
    agno_logger.setLevel(logging.DEBUG)
    try:
        events = await _parse([_frame(_RUN_KEEP_ALIVE)], run_output_event_from_dict)
        keepalive_records = list(collector.records)

        collector.records.clear()
        await _parse([_frame({"event": "Mystery"})], run_output_event_from_dict)
        control_records = list(collector.records)
    finally:
        agno_logger.handlers = original_handlers
        agno_logger.setLevel(original_level)

    assert events == []
    # 静默丢弃：连 debug 级别的逐帧日志都没有。
    assert keepalive_records == []
    # 对照：非白名单未知事件仍走 agno 原逻辑（ERROR + 堆栈），收集器确实有效。
    assert any(record.levelname == "ERROR" for record in control_records)


def test_install_is_idempotent():
    """重复安装不会层层包装 ``_parse_sse_events``。"""
    from agno.client.os import AgentOSClient

    from agno_sse_keepalive_patch import install

    install()
    first = AgentOSClient._parse_sse_events
    install()

    assert AgentOSClient._parse_sse_events is first
