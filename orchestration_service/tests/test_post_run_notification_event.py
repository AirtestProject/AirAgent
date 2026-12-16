# coding=utf-8
"""会话 post-run 结束通知（``PostRunNotificationEvent``）的契约测试。

覆盖两件事：
1. 事件字段与序列化契约（请求方要靠 ``post_run_id`` 重连/续订，字段不能在 ``to_dict()``
   或落库往返中丢）；
2. ``EventStorageFilterMixin._restore_custom_event_for_storage`` 的恢复分支：agno 从数据库
   读回时会把自定义事件降级为通用 ``CustomEvent``，没有恢复分支就会在 DB 二次写库/回连
   回放时丢掉 ``post_run_id`` 等字段——这正是本事件必须显式声明字段的原因。
"""

from __future__ import annotations

import os
from types import SimpleNamespace

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import pytest  # noqa: E402
from agno.run.agent import CustomEvent  # noqa: E402

from post_run import build_completion_event, completed_event_status  # noqa: E402
from schema.workflow_events import (  # noqa: E402
    POST_RUN_NOTIFICATION_CUSTOM_EVENT,
    PostRunNotificationEvent,
)
from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402

OUTER_RUN_ID = "outer-run-1"
POST_RUN_ID = "post-run-1"


def _build(status: str, result_text: str = "") -> PostRunNotificationEvent:
    return build_completion_event(
        agent_id="prj1-hackernews-chat",
        reference="hackernews-chat",
        post_run_run_id=POST_RUN_ID,
        parent_run_id=OUTER_RUN_ID,
        session_id="s-1",
        source="runs",
        status=status,
        result_text=result_text,
    )


# ── 字段与状态映射 ──


def test_success_notification_carries_post_run_id_and_summary():
    event = _build("completed", "归档完成，共 3 条结论")

    assert event.custom_event == POST_RUN_NOTIFICATION_CUSTOM_EVENT
    assert event.phase == "finished"
    assert event.post_run_id == POST_RUN_ID
    assert event.status == "completed"
    assert event.result_summary == "归档完成，共 3 条结论"
    assert event.worker_id == "prj1-hackernews-chat"
    assert event.reference == "hackernews-chat"
    assert event.parent_run_id == OUTER_RUN_ID
    assert event.source == "runs"
    # 事件归属外层 run（写入外层 run 的事件缓冲/事件列表）
    assert event.run_id == OUTER_RUN_ID
    # 可读文案保留，供只做文本展示的消费方平滑迁移
    assert POST_RUN_ID in event.message and "已完成" in event.message


def test_failed_notification_keeps_reason_in_fields():
    """驱动异常也走同一通知事件：status=failed + 原因进 result_summary/message。"""
    event = _build("failed", "RuntimeError: 远程执行基础设施错误")

    assert event.status == "failed"
    assert "远程执行基础设施错误" in event.result_summary
    assert "运行失败" in event.message and POST_RUN_ID in event.message


@pytest.mark.parametrize(
    "status,expected_in_message",
    [
        ("cancelled", "已取消"),
        ("paused", "已暂停，等待人工介入"),
        ("unknown", "未收到终态事件"),
    ],
)
def test_non_result_statuses_have_no_summary(status, expected_in_message):
    event = _build(status, "不该出现的摘要")
    assert event.status == status
    assert event.result_summary == ""
    assert expected_in_message in event.message


def test_result_summary_is_truncated():
    event = _build("completed", "x" * 2000)
    assert len(event.result_summary) < 700
    assert event.result_summary.endswith("（已截断，完整结果见 run_id 对应的运行记录）")


def test_dict_contains_all_structured_fields():
    payload = _build("completed", "结论").to_dict()
    for key in (
        "phase",
        "post_run_id",
        "worker_id",
        "reference",
        "status",
        "result_summary",
        "message",
        "source",
        "parent_run_id",
        "custom_event",
    ):
        assert key in payload, key
    assert payload["post_run_id"] == POST_RUN_ID


# ── 落库往返（恢复分支） ──


def test_restore_keeps_structured_fields_after_degrade():
    """agno 读回时降级为通用 CustomEvent → 恢复分支必须重建全部字段（含 post_run_id）。"""
    degraded = CustomEvent(
        custom_event=POST_RUN_NOTIFICATION_CUSTOM_EVENT,
        run_id=OUTER_RUN_ID,
        session_id="s-1",
        phase="finished",
        post_run_id=POST_RUN_ID,
        worker_id="prj1-hackernews-chat",
        reference="hackernews-chat",
        status="completed",
        result_summary="结论",
        message="[会话后置处理] …",
        source="runs",
        parent_run_id=OUTER_RUN_ID,
    )

    restored = EventStorageFilterMixin._restore_custom_event_for_storage(degraded)

    assert isinstance(restored, PostRunNotificationEvent)
    assert restored.post_run_id == POST_RUN_ID
    assert restored.status == "completed"
    assert restored.result_summary == "结论"
    assert restored.parent_run_id == OUTER_RUN_ID
    assert restored.source == "runs"
    assert restored.run_id == OUTER_RUN_ID
    # 二次写库的序列化里仍然带着 post_run_id（否则重连回放就丢了续订凭据）
    assert restored.to_dict()["post_run_id"] == POST_RUN_ID


def test_other_custom_events_untouched():
    other = CustomEvent(custom_event="SomethingElse", payload={"a": 1})
    assert EventStorageFilterMixin._restore_custom_event_for_storage(other) is other


def test_notification_survives_storage_pipeline():
    """落库前管线（恢复 → 过滤 → 内容合并）里通知事件既不被丢、字段也不丢。"""
    from agno.run.agent import RunContentEvent
    from agno.run.team import IntermediateRunContentEvent as TeamIntermediateContent

    degraded = CustomEvent(
        custom_event=POST_RUN_NOTIFICATION_CUSTOM_EVENT,
        run_id=OUTER_RUN_ID,
        session_id="s-1",
        phase="finished",
        post_run_id=POST_RUN_ID,
        worker_id="prj1-hackernews-chat",
        reference="hackernews-chat",
        status="completed",
        result_summary="结论",
        message="[会话后置处理] …",
        source="runs",
        parent_run_id=OUTER_RUN_ID,
    )
    events = [
        RunContentEvent(content="内容A", run_id=OUTER_RUN_ID),
        degraded,
        RunContentEvent(content="内容B", run_id=OUTER_RUN_ID),
        TeamIntermediateContent(
            content="应被丢弃", run_id=OUTER_RUN_ID, team_id="t1"
        ),
    ]

    prepared = EventStorageFilterMixin._prepare_events_for_storage(
        events, {"TeamRunIntermediateContent"}
    )

    notifications = [e for e in prepared if isinstance(e, PostRunNotificationEvent)]
    assert len(notifications) == 1
    assert notifications[0].post_run_id == POST_RUN_ID
    assert notifications[0].status == "completed"
    # 内容事件仍按既有规则处理：非内容事件（本通知）会结束当前合并段，
    # 因此 A / B 各自成条——与"仅合并连续段"的既有语义一致，通知事件不被丢也不被合并
    contents = [e for e in prepared if isinstance(e, RunContentEvent)]
    assert [e.content for e in contents] == ["内容A", "内容B"]
    assert all("应被丢弃" not in str(getattr(e, "content", "")) for e in prepared)


# ── 业务口径：框架 completed ≠ 业务成功 ──


@pytest.mark.parametrize(
    "content,expected",
    [
        ("正常结论", "completed"),
        ("", "failed"),  # 空终稿
        ("任务执行失败：远端 500", "failed"),  # 失败文案
        ({"status": "FAILED", "errors": ["DIGITAL_WORKER_UNAVAILABLE:x"]}, "failed"),
        ({"status": "SUCCESS", "answer": "ok"}, "completed"),
    ],
)
def test_completed_event_status_uses_business_rule(content, expected):
    """后置员工不可用（提前 stop 的失败聚合结果）不能被报成 completed，否则请求方会误判。"""
    event = SimpleNamespace(event="WorkflowCompleted", content=content)

    assert completed_event_status(event) == expected
