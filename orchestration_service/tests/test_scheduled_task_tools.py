# coding=utf-8
"""``create_scheduled_task`` 请求体注入行为测试。

覆盖：
- 会话状态含 ``_user_email`` 时，提交给平台接口的请求体携带 ``create_user_email``，
  值为当前用户邮箱（首尾空白被裁剪）。
- ``_user_email`` 缺失或全空白时前置拦截：返回失败提示且不调用平台接口。
- 来源会话 ``source_session_id`` 由 ``run_context.session_id`` 注入并剥离 ``:loop``
  子会话后缀；缺失时前置拦截。
- 结果推送 ``result_notify_config``：用户显式传入时透传；
  ``enabled=true`` 却无 ``targets`` 时前置拦截。

沿用 ``test_task_plan_tools.py`` 的 ``SimpleNamespace`` 假 run_context 模式。
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import patch

from channel import ChannelAdapter, ResultTargetTypes, register_adapter
from extensions.registry import Registry
from tools.scheduled_task_tools import ScheduledTaskTools
from webapi.models import AutomatedTaskCreateResponse


def _run_context(session_state: dict, session_id: str = "sess_1") -> SimpleNamespace:
    """构造最小 run_context（框架注入的对象在测试中用 SimpleNamespace 替代）。"""
    return SimpleNamespace(
        run_id="run_1",
        session_id=session_id,
        session_state=session_state,
    )


def _response() -> AutomatedTaskCreateResponse:
    """构造后端创建成功的响应。"""
    return AutomatedTaskCreateResponse(
        id=7,
        name="日报",
        frequency_display="每天 09:00",
    )


def _create_task(**kwargs):
    """调用工具创建任务并返回 ``(result, request_body)``。

    ``request_body`` 为提交给平台接口的 JSON 体（client 层用 ``exclude_none=True``
    序列化），接口未被调用时为 ``None``。

    Args:
        **kwargs: 透传给 ``create_scheduled_task`` 的关键字参数（``run_context`` 必传）。

    Returns:
        tuple[str, dict | None]: 工具返回文本与捕获到的请求体。
    """
    captured: dict = {}

    async def _fake_create_automated_task(task):
        """假接口：捕获请求体并返回成功响应。"""
        captured["task"] = task
        return _response()

    fake_client = SimpleNamespace(
        automated_tasks=SimpleNamespace(
            create_automated_task=_fake_create_automated_task
        )
    )
    tools = ScheduledTaskTools()

    with patch(
        "webapi.provider.get_default_webapi_client", return_value=fake_client
    ):
        result = asyncio.run(tools.create_scheduled_task(**kwargs))

    task = captured.get("task")
    body = task.model_dump(mode="json", exclude_none=True) if task else None
    return result, body


def test_result_notification_channels() -> None:
    """自动回推匹配来源；显式目标按可用渠道解析，不能猜测渠道。"""
    state = {"_project": "prj", "_user_email": "u1@example.com", "trigger": "chat", "trigger_source": "room:1"}

    def create(config=None):
        return _create_task(
            run_context=_run_context(state), name="日报", prompt="生成日报",
            frequency_type="daily", exec_time="09:00", result_notify_config=config,
        )

    explicit = {"targets": [{"target_id": "123", "target_type": "wrong"}]}
    with patch("channel.adapter._registry", Registry({"is_group_chat": False})):
        assert "result_notify_config" not in create()[1]
        error, body = create(explicit)
        assert body is None and "推送渠道" in error
        creator = {"targets": [{"target_type": "task_creator"}]}
        assert create(creator)[1]["result_notify_config"]["targets"][0]["target_type"] == "task_creator"

        register_adapter(ChannelAdapter(
            "chat", "Chat", lambda value: value.startswith("room:"),
            ResultTargetTypes(user="person", group="room"),
        ))
        target = create()[1]["result_notify_config"]["targets"][0]
        assert (target["target_type"], target["target_id"]) == ("room", "room:1")
        assert create(explicit)[1]["result_notify_config"]["targets"][0]["target_type"] == "person"
        state.pop("trigger")
        assert "result_notify_config" not in create()[1]
        assert create(explicit)[1]["result_notify_config"]["targets"][0]["target_type"] == "person"
        register_adapter(ChannelAdapter("other", "Other", str.isdigit, ResultTargetTypes("user", "group")))
        assert create(explicit)[1] is None


def test_create_scheduled_task_sends_create_user_email() -> None:
    """会话状态有 _user_email 时，请求体带 create_user_email 且已裁剪空白。"""
    result, body = _create_task(
        run_context=_run_context(
            {"_project": "prj", "_user_email": " u1@example.com "}
        ),
        name="日报",
        prompt="每天生成一份日报",
        frequency_type="daily",
        exec_time="09:00",
    )

    assert "已成功创建定时任务" in result
    assert body is not None
    assert body["create_user_email"] == "u1@example.com"
    assert body["group_name"] == "prj"


def test_source_session_id_strips_sub_session_suffix() -> None:
    """source_session_id 取外层工作流会话 id，剥离 :loop 子会话后缀。"""
    result, body = _create_task(
        run_context=_run_context(
            {"_project": "prj", "_user_email": "u1@example.com"},
            session_id="ws-session-1:loop",
        ),
        name="日报",
        prompt="每天生成一份日报",
        frequency_type="daily",
        exec_time="09:00",
    )

    assert "已成功创建定时任务" in result
    assert body is not None
    assert body["source_session_id"] == "ws-session-1"


def test_missing_session_id_blocks_creation() -> None:
    """run_context 缺 session_id 时不调用接口，直接返回失败提示。"""
    called = False

    async def _fake_create_automated_task(task):
        """假接口：被调用即置位，用于断言未发起请求。"""
        nonlocal called
        called = True
        return _response()

    fake_client = SimpleNamespace(
        automated_tasks=SimpleNamespace(
            create_automated_task=_fake_create_automated_task
        )
    )
    tools = ScheduledTaskTools()

    with patch(
        "webapi.provider.get_default_webapi_client", return_value=fake_client
    ):
        result = asyncio.run(
            tools.create_scheduled_task(
                run_context=_run_context(
                    {"_project": "prj", "_user_email": "u1@example.com"},
                    session_id="",
                ),
                name="日报",
                prompt="每天生成一份日报",
                frequency_type="daily",
                exec_time="09:00",
            )
        )

    assert "创建定时任务失败" in result
    assert "source_session_id" in result
    assert called is False


def test_target_without_target_id_blocks_creation() -> None:
    """非 task_creator 目标缺 target_id 时前置拦截：没有投递对象的推送目标无意义。"""
    called = False

    async def _fake_create_automated_task(task):
        """假接口：被调用即置位，用于断言未发起请求。"""
        nonlocal called
        called = True
        return _response()

    fake_client = SimpleNamespace(
        automated_tasks=SimpleNamespace(
            create_automated_task=_fake_create_automated_task
        )
    )
    tools = ScheduledTaskTools()

    with patch(
        "webapi.provider.get_default_webapi_client", return_value=fake_client
    ):
        result = asyncio.run(
            tools.create_scheduled_task(
                run_context=_run_context(
                    {"_project": "prj", "_user_email": "u1@example.com"}
                ),
                name="日报",
                prompt="每天生成一份日报",
                frequency_type="daily",
                exec_time="09:00",
                result_notify_config={"targets": [{"display_name": "张三"}]},
            )
        )

    assert "创建定时任务失败" in result
    assert "target_id" in result
    assert called is False


def test_enabled_without_targets_blocks_creation() -> None:
    """enabled=true 但无 targets 时前置拦截，避免创建"开着推送却谁都不通知"的任务。"""
    called = False

    async def _fake_create_automated_task(task):
        """假接口：被调用即置位，用于断言未发起请求。"""
        nonlocal called
        called = True
        return _response()

    fake_client = SimpleNamespace(
        automated_tasks=SimpleNamespace(
            create_automated_task=_fake_create_automated_task
        )
    )
    tools = ScheduledTaskTools()

    with patch(
        "webapi.provider.get_default_webapi_client", return_value=fake_client
    ):
        result = asyncio.run(
            tools.create_scheduled_task(
                run_context=_run_context(
                    {"_project": "prj", "_user_email": "u1@example.com"}
                ),
                name="日报",
                prompt="每天生成一份日报",
                frequency_type="daily",
                exec_time="09:00",
                result_notify_config={"enabled": True, "targets": []},
            )
        )

    assert "创建定时任务失败" in result
    assert "targets" in result
    assert called is False


def test_result_notify_config_requires_explicit_user_request() -> None:
    """「仅用户明确要求通知任务执行结果时才设置」的硬约束必须出现在 LLM 可见面。

    该约束只存在于对话上下文里，工具侧无法二次校验，只能靠 LLM 遵守，因此工具
    ``instructions`` 与参数 docstring（即工具 schema 里 LLM 读到的参数描述）都要写明；
    本测试防止后续改动把这条约束弱化或删掉。
    """
    instructions = ScheduledTaskTools().instructions
    assert "唯一触发条件是" in instructions
    assert "用户不要求通知结果时，不传" in instructions

    param_doc = ScheduledTaskTools.create_scheduled_task.__doc__ or ""
    assert "仅当用户明确要求" in param_doc
    assert "一律不传" in param_doc


def test_missing_user_email_blocks_creation() -> None:
    """会话状态缺 _user_email 时不调用接口，直接返回失败提示。"""
    called = False

    async def _fake_create_automated_task(task):
        """假接口：被调用即置位，用于断言未发起请求。"""
        nonlocal called
        called = True
        return _response()

    fake_client = SimpleNamespace(
        automated_tasks=SimpleNamespace(
            create_automated_task=_fake_create_automated_task
        )
    )
    tools = ScheduledTaskTools()

    with patch(
        "webapi.provider.get_default_webapi_client", return_value=fake_client
    ):
        # 仅缺 _user_email；_project 存在，确保拦截原因是邮箱而非项目组
        result = asyncio.run(
            tools.create_scheduled_task(
                run_context=_run_context({"_project": "prj"}),
                name="日报",
                prompt="每天生成一份日报",
                frequency_type="daily",
                exec_time="09:00",
            )
        )

    assert "创建定时任务失败" in result
    assert "create_user_email" in result
    assert called is False


def test_blank_user_email_blocks_creation() -> None:
    """_user_email 为空白串时同样拦截，避免把任务归属写成空用户。"""
    tools = ScheduledTaskTools()

    with patch("webapi.provider.get_default_webapi_client") as client_cls:
        result = asyncio.run(
            tools.create_scheduled_task(
                run_context=_run_context({"_project": "prj", "_user_email": "   "}),
                name="日报",
                prompt="每天生成一份日报",
                frequency_type="daily",
                exec_time="09:00",
            )
        )

    assert "创建定时任务失败" in result
    client_cls.assert_not_called()
