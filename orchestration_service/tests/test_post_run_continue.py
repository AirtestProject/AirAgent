# coding=utf-8
"""会话 post-run 在 HITL 续跑挂载点的用例（tasks 3.2）。

驱动真实的 ``OrchestrationWorkflow._aiter_continue_events``（``acontinue_run`` 返回给
调用方的事件流就是它）与真实的 ``_make_post_run_hook`` / ``_apersist_post_run_event`` /
``_aself_persist_current_run`` / ``PostRunHook``（见 ``post_run_testkit``）。

覆盖：续跑成功触发、续跑异常失败在 ``when=["on_failed"]`` 触发、post-run run 的续跑不再
触发（防递归的持久化判据）、取消的续跑不触发、post-run 自身异常不外抛且不改写续跑
run 终态、线索事件三写与重连回放在续跑路径同样成立。
"""

import asyncio
import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from types import SimpleNamespace
from typing import Any, AsyncIterator

import pytest
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowCompletedEvent
from agno.workflow.workflow import Workflow

from post_run import (
    POST_RUN_CLUE_PREFIX,
    POST_RUN_NOTICE_PREFIX,
    PostRunConfig,
    PostRunTrigger,
)
from post_run.runtime import is_post_run_run
from post_run_testkit import (
    OUTER_RUN_ID,
    POST_WORKER,
    SESSION_ID,
    Harness,
    content_events,
    event_text,
    post_run_route,
)
from schema.workflow_events import PostRunNotificationEvent
from workflow.orchestration_workflow import (
    STEP_PREPARE_SESSION_DATA,
    OrchestrationWorkflow,
)


def _continue_events() -> list[Any]:
    return [
        RunContentEvent(content="主 Agent 续跑终稿", run_id=OUTER_RUN_ID),
        WorkflowCompletedEvent(run_id=OUTER_RUN_ID, content="主 Agent 续跑终稿"),
    ]


# ── 成功续跑触发 ──


def test_continue_success_triggers_post_run(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER, "prompt": "复核"}},
        inner_events=_continue_events(),
        final_content="主 Agent 续跑终稿",
        post_run_events=[RunContentEvent(content="后置结果", run_id="post-run")],
    )
    events = harness.drive_continue()

    contents = content_events(events)
    # 顺序：续跑终稿 → 启动线索 → post-run 事件 → 结束通知事件（自定义事件，不带 content）
    assert contents[1].startswith(POST_RUN_CLUE_PREFIX)
    assert contents[2] == "后置结果"
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.phase == "finished"
    assert notification.post_run_id == harness.arun_calls[0]["run_id"]
    assert notification.source == "continue"
    # 续跑 run 与 post-run run 同会话、不同 run_id；输入为物化的续跑终稿 + 上游指令
    call = harness.arun_calls[0]
    assert call["session_id"] == SESSION_ID and call["run_id"] != OUTER_RUN_ID
    assert call["input"] == "[历史上下文]\n主 Agent 续跑终稿\n\n[当前任务]\n复核"
    # 续跑 run 的终态与终稿未被改写
    assert harness.run_response.status == RunStatus.completed
    assert harness.run_response.content == "主 Agent 续跑终稿"


def test_continue_paused_again_does_not_trigger(monkeypatch):
    """续跑中再次 HITL 暂停：不触发（等下一次续跑结束再判定）。"""
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_continue_events(),
        terminal_status=RunStatus.paused,
        final_content="再次暂停前的输出",
    )
    harness.drive_continue()
    assert harness.arun_calls == []
    assert harness.saves == []


# ── 续跑异常失败触发（when=["on_failed"]） ──


def test_continue_error_triggers_with_failed_trigger_and_reraises(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={
            "post_hook": {"digital_worker": POST_WORKER, "when": ["on_failed"]}
        },
        inner_events=[RunContentEvent(content="部分输出", run_id=OUTER_RUN_ID)],
        inner_error=RuntimeError("续跑期间远端失败"),
        post_run_events=[RunContentEvent(content="后置结果", run_id="post-run")],
    )
    # 异常失败时框架不回写 step_results：配置来自实例缓存（_prepare_session_data 写入）
    harness.run_response.step_results = []
    harness.workflow._post_run_configs_by_run_id = {
        OUTER_RUN_ID: PostRunConfig(
            digital_worker=POST_WORKER, when=frozenset({PostRunTrigger.ON_FAILED})
        )
    }

    # 续跑异常照常上抛（保留既有错误可见性语义：ContinueBackgroundMixin 会重新读会话
    # 快照落 error 终态 + 发 WorkflowErrorEvent，不存在 D13 的过期副本整行覆盖风险）
    with pytest.raises(RuntimeError, match="续跑期间远端失败"):
        harness.drive_continue()

    assert harness.arun_calls, "when 含 on_failed 应触发 post-run"
    # 先落外层 error 终态（供 post-run run 从 DB 加载时看到父 run 终态）再驱动 post-run
    assert harness.saves, "异常分支应先自持久化外层 error 终态"
    assert harness.saves[0].runs[-1].status == RunStatus.error


def test_continue_error_without_trigger_does_not_trigger(monkeypatch):
    """when=["on_success"] 而续跑异常失败：不触发，异常照常上抛。"""
    harness = Harness(
        monkeypatch,
        config={
            "post_hook": {"digital_worker": POST_WORKER, "when": ["on_success"]}
        },
        inner_events=[],
        inner_error=RuntimeError("续跑期间远端失败"),
    )
    with pytest.raises(RuntimeError, match="续跑期间远端失败"):
        harness.drive_continue()
    assert harness.arun_calls == []


# ── 防递归：post-run run 自身的续跑不再触发 ──


def test_continue_of_post_run_run_does_not_trigger(monkeypatch):
    """post-run run 暂停后被续跑：按持久化路由标记排除（运行期上下文此时已不存在）。"""
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_continue_events(),
        final_content="后置员工的续跑终稿",
    )
    harness.run_response.step_results = [
        SimpleNamespace(
            step_name="resolve_digital_workers", content=post_run_route()
        ),
        SimpleNamespace(step_name=STEP_PREPARE_SESSION_DATA, content={"digital_workers": []}),
    ]
    events = harness.drive_continue()
    assert harness.arun_calls == []
    assert content_events(events) == ["主 Agent 续跑终稿"]


# ── 续跑 post-run run：恢复运行期上下文（守卫据此生效） ──


def test_continue_of_post_run_run_restores_runtime_context(monkeypatch):
    """续跑 post-run run 时，事件流消费期间 post-run 运行期上下文必须在场。

    任务状态上报与标题生成守卫都查 ``is_post_run_run()``；原请求的上下文已随
    调用栈消亡，续跑若不恢复，续跑期间的 running/error 上报会用 (session_id,
    timestamp) last-wins 覆盖外层 run 已上报的会话任务终态。
    """
    observed: list[bool] = []

    async def _recording_adapter(
        self_workflow: Any,
        stream: AsyncIterator[Any],
        session_id: Any,
        run_id: str | None = None,
        workflow_run_response: Any = None,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        async for event in stream:
            observed.append(is_post_run_run())
            yield event

    harness = Harness(
        monkeypatch,
        config={},
        inner_events=_continue_events(),
        final_content="后置员工的续跑终稿",
    )
    harness.run_response.step_results = [
        SimpleNamespace(
            step_name="resolve_digital_workers", content=post_run_route()
        ),
    ]
    monkeypatch.setattr(
        OrchestrationWorkflow, "_adapt_loop_workflow_events", _recording_adapter
    )
    harness.drive_continue()
    assert observed and all(observed)

    # 对照：普通 run 的续跑不进入 post-run 上下文
    observed.clear()
    normal_harness = Harness(
        monkeypatch,
        config={},
        inner_events=_continue_events(),
        final_content="主 Agent 续跑终稿",
    )
    monkeypatch.setattr(
        OrchestrationWorkflow, "_adapt_loop_workflow_events", _recording_adapter
    )
    normal_harness.drive_continue()
    assert observed and not any(observed)


def test_build_continue_post_run_runtime_matrix():
    """持久化路由标记 → 续跑上下文的判定矩阵（普通 / 缺失 / 脏数据均返回 None）。"""
    post_run = SimpleNamespace(
        session_id=SESSION_ID,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers", content=post_run_route()
            )
        ],
    )
    runtime = OrchestrationWorkflow._build_continue_post_run_runtime(post_run)
    assert runtime is not None
    assert runtime.agent_id == POST_WORKER
    assert runtime.session_id == SESSION_ID
    assert runtime.source == "continue"

    normal = SimpleNamespace(
        session_id=SESSION_ID,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content=post_run_route(from_post_run_hook=False),
            )
        ],
    )
    assert OrchestrationWorkflow._build_continue_post_run_runtime(normal) is None
    # run_response 缺失 / 无步骤输出 / 步骤输出为脏数据：均按"非 post-run 续跑"处理
    assert OrchestrationWorkflow._build_continue_post_run_runtime(None) is None
    assert (
        OrchestrationWorkflow._build_continue_post_run_runtime(
            SimpleNamespace(session_id=SESSION_ID, step_results=[])
        )
        is None
    )
    assert (
        OrchestrationWorkflow._build_continue_post_run_runtime(
            SimpleNamespace(
                session_id=SESSION_ID,
                step_results=[
                    SimpleNamespace(
                        step_name="resolve_digital_workers", content={"脏": "数据"}
                    )
                ],
            )
        )
        is None
    )


# ── 取消的续跑不触发 ──


def test_cancelled_continue_does_not_trigger(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=[RunContentEvent(content="已取消", run_id=OUTER_RUN_ID)],
        terminal_status=RunStatus.cancelled,
        final_content="已取消",
    )
    events = harness.drive_continue()
    assert harness.arun_calls == []
    assert harness.saves == []
    assert content_events(events) == ["已取消"]


# ── post-run 自身异常遏制 ──


def test_continue_post_run_failure_is_contained(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_continue_events(),
        final_content="主 Agent 续跑终稿",
        post_run_error=RuntimeError("远程执行基础设施错误"),
    )
    events = harness.drive_continue()

    # 不外抛、续跑 run 终态与终稿不被改写
    assert harness.run_response.status == RunStatus.completed
    assert harness.run_response.content == "主 Agent 续跑终稿"
    notices = [
        text for text in content_events(events) if text.startswith(POST_RUN_NOTICE_PREFIX)
    ]
    assert len(notices) == 1 and "执行失败" in notices[0]


# ── 线索事件三写与重连回放 ──


def test_continue_clue_event_three_writes_and_replay(monkeypatch):
    post_run_events = [RunContentEvent(content="后置结果", run_id="post-run")]
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_continue_events(),
        final_content="主 Agent 续跑终稿",
        post_run_events=post_run_events,
    )
    events = harness.drive_continue()
    clue = [t for t in content_events(events) if t.startswith(POST_RUN_CLUE_PREFIX)][0]
    post_run_run_id = harness.arun_calls[0]["run_id"]

    # ① 事件流（由续跑发布方对 yield 出去的事件发布，harness 扮演该角色）
    # ② 当前 run 的持久化事件列表 ③ 当前 run 行落库
    buffered = [event_text(e) for _, e in harness.buffer.get_events(OUTER_RUN_ID)]
    assert clue in buffered
    assert any(
        isinstance(e, RunContentEvent) and e.content == clue
        for e in harness.run_response.events
    )
    assert harness.saves
    # 重连回放（缓冲 + 落库事件）能读到线索事件与其中的 post-run run_id
    replay = harness.outer_replay()
    assert clue in replay
    assert f"run_id={post_run_run_id}" in clue
    # post-run run 的透传事件经外层发布进外层 run 的流（重连订阅者只读外层 run_id，
    # 见 design D19）；但它不进外层 run 的落库事件列表（避免整份事件再存一份）
    buffered = [event_text(e) for _, e in harness.buffer.get_events(OUTER_RUN_ID)]
    assert "后置结果" in buffered
    assert not any(
        isinstance(e, RunContentEvent) and e.content == "后置结果"
        for e in harness.run_response.events
    )
    # 结束通知事件同样三写：落进外层 run 的持久化事件列表（含 post_run_id 字段）
    notifications = [
        e for e in harness.run_response.events if isinstance(e, PostRunNotificationEvent)
    ]
    assert len(notifications) == 1
    assert notifications[0].post_run_id == post_run_run_id


# ── acontinue_run 的接线 ──


def _empty_stream():
    async def _gen():
        if False:  # pragma: no cover - 只为构造空异步生成器
            yield None

    return _gen()


def test_acontinue_run_delegates_to_post_run_mount(monkeypatch):
    """``acontinue_run`` 的返回值必须经由 ``_aiter_continue_events``（含 hook 挂载）。"""
    workflow = object.__new__(OrchestrationWorkflow)
    workflow.store_events = True
    workflow.events_to_skip = []
    workflow._loop_bookkeepings_by_session = {}

    async def _fake_parent_acontinue(self, **kwargs: Any):
        return _empty_stream()

    sentinel = object()

    def _mount(**kwargs: Any) -> Any:
        # 记录调用点参数（续跑路径没有 session_state，由 hook 内部按需回读会话快照）
        assert kwargs["session_id"] == SESSION_ID
        assert kwargs["run_id"] == OUTER_RUN_ID
        assert kwargs["main_agent_continue_tracker"] is None
        return sentinel

    monkeypatch.setattr(Workflow, "acontinue_run", _fake_parent_acontinue)
    monkeypatch.setattr(workflow, "_aiter_continue_events", _mount)

    run_response = SimpleNamespace(
        run_id=OUTER_RUN_ID,
        session_id=SESSION_ID,
        status=RunStatus.paused,
        events=[],
        step_requirements=None,
    )
    result = asyncio.run(
        workflow.acontinue_run(
            run_response=run_response,
            run_id=OUTER_RUN_ID,
            session_id=SESSION_ID,
            step_requirements=[],
            stream=True,
            stream_events=True,
        )
    )
    assert result is sentinel


def test_acontinue_run_skips_running_report_for_post_run_continue(monkeypatch):
    """``acontinue_run`` 为 post-run run 的续跑：跳过入口 running 上报并传递重建的上下文。

    入口的 running 上报发生在事件流消费之前（运行期上下文只覆盖消费段），必须单独
    守卫——否则会用 running 覆盖外层 run 已上报的会话任务终态（last-wins）。
    """
    import workflow.orchestration_workflow as ow_module

    reported: list[str] = []
    monkeypatch.setattr(
        ow_module,
        "sync_task_activity",
        lambda session_id, tracker, **kwargs: reported.append(
            kwargs.get("override_status") or "?"
        ),
    )

    mounted: dict[str, Any] = {}

    async def _fake_parent_acontinue(self, **kwargs: Any):
        return _empty_stream()

    def _mount(**kwargs: Any):
        mounted.update(kwargs)
        return _empty_stream()

    monkeypatch.setattr(Workflow, "acontinue_run", _fake_parent_acontinue)

    def _make_workflow() -> OrchestrationWorkflow:
        workflow = object.__new__(OrchestrationWorkflow)
        workflow.store_events = True
        workflow.events_to_skip = []
        workflow._loop_bookkeepings_by_session = {}
        monkeypatch.setattr(workflow, "_aiter_continue_events", _mount)
        monkeypatch.setattr(
            workflow, "_build_main_agent_continue_tracker", lambda reqs: object()
        )
        return workflow

    post_run_response = SimpleNamespace(
        run_id=OUTER_RUN_ID,
        session_id=SESSION_ID,
        status=RunStatus.paused,
        events=[],
        step_requirements=None,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers", content=post_run_route()
            )
        ],
    )
    asyncio.run(
        _make_workflow().acontinue_run(
            run_response=post_run_response,
            run_id=OUTER_RUN_ID,
            session_id=SESSION_ID,
            step_requirements=[],
            stream=True,
            stream_events=True,
        )
    )
    # post-run 续跑：入口不上报 running，且把重建的上下文传给事件流挂载点
    assert reported == []
    assert mounted["continued_post_run"] is not None
    assert mounted["continued_post_run"].source == "continue"

    # 对照：普通 run 的续跑照常上报 running，不传 post-run 上下文
    reported.clear()
    normal_response = SimpleNamespace(
        run_id=OUTER_RUN_ID,
        session_id=SESSION_ID,
        status=RunStatus.paused,
        events=[],
        step_requirements=None,
        step_results=[],
    )
    asyncio.run(
        _make_workflow().acontinue_run(
            run_response=normal_response,
            run_id=OUTER_RUN_ID,
            session_id=SESSION_ID,
            step_requirements=[],
            stream=True,
            stream_events=True,
        )
    )
    assert reported == ["running"]
    assert mounted["continued_post_run"] is None
