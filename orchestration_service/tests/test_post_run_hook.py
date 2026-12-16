# coding=utf-8
"""会话 post-run hook 的单元测试（tasks 2.8）。

覆盖：终态分类与触发判定矩阵、防递归、员工不可用降级、输入物化（含空指令）、
线索事件三写与"只 yield 不落库"的反例对照、post-run 自身异常遏制、路由覆盖、
跨轮直连判定排除 post-run run、当前 run 行自持久化（D13 防回滚）。

设计要点：hook 不直接依赖 agno/本项目内部结构，"事件如何持久化"由 ``PostRunHost``
注入，故此处用假宿主（记录缓冲 / 事件列表 / 落库次数）断言三写与顺序。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from types import SimpleNamespace
from typing import Any, AsyncIterator

import pytest
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowCompletedEvent

from digital_worker.context_injection import build_context_injection
from digital_worker.direct import (
    LOOP_DIRECT_INSTRUCTION_KEY,
    LOOP_DIRECT_PLAN_DISPLAY_KEY,
)
from post_run import (
    POST_RUN_CLUE_PREFIX,
    POST_RUN_NOTICE_PREFIX,
    POST_RUN_PLAN_DISPLAY_FALLBACK,
    PostRunConfig,
    PostRunHook,
    PostRunHost,
    PostRunOutcome,
    PostRunRuntime,
    PostRunTrigger,
    PreparedPostRunWorker,
    classify_run_outcome,
    current_post_run_runtime,
    final_output_text,
    is_failed_final_text,
    post_run_runtime,
    reset_token_staging,
    should_trigger,
)
from schema.agent_info import AgentInfo, AgentProto
from schema.task import InputPart, TaskContext
from schema.workflow_events import (
    POST_RUN_NOTIFICATION_CUSTOM_EVENT,
    PostRunNotificationEvent,
)
from workflow.orchestration_workflow import (
    STEP_PREPARE_SESSION_DATA,
    DigitalWorkerRoute,
    OrchestrationWorkflow,
    SessionAgents,
)

STORE_STEP = STEP_PREPARE_SESSION_DATA


# ── 构造替身 ──


def _worker(agent_id: str = "grp-post", **overrides: Any) -> AgentInfo:
    payload: dict[str, Any] = {
        "agent_id": agent_id,
        "name": agent_id,
        "description": f"{agent_id} 描述",
        "version": "1.0",
        "proto": AgentProto.AGNO,
        "endpoint": f"http://example.invalid/agents/{agent_id}",
        "visible_scope": ["public"],
    }
    payload.update(overrides)
    return AgentInfo.model_validate(payload)


def _run_output(
    *,
    status: Any = RunStatus.completed,
    content: Any = "会话终稿",
    run_id: str = "run-1",
    user_id: str = "proj_u@x.com",
    step_results: list[Any] | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        status=status,
        content=content,
        run_id=run_id,
        user_id=user_id,
        step_results=step_results or [],
    )


def _step_output(step_name: str, content: Any) -> SimpleNamespace:
    return SimpleNamespace(step_name=step_name, content=content)


def _run_output_with_config(
    config: dict[str, Any] | None = None,
    *,
    extra_extra_data: dict[str, Any] | None = None,
    **run_kwargs: Any,
) -> SimpleNamespace:
    """构造 step_results 里带 ``prepare_session_data`` 输出（含 post-run 配置）的 run。"""
    extra_data: dict[str, Any] = {"digital_workers": []}
    if config:
        extra_data.update(config)
    if extra_extra_data:
        extra_data.update(extra_extra_data)
    return _run_output(
        step_results=[_step_output(STORE_STEP, extra_data)],
        **run_kwargs,
    )


class FakeHost:
    """记录 post-run 驱动与持久化调用的假宿主。"""

    def __init__(
        self,
        *,
        workers: dict[str, AgentInfo] | None = None,
        events: list[Any] | None = None,
        run_error: Exception | None = None,
        config_cache: dict[str, PostRunConfig] | None = None,
        project: str = "",
        user_identifier: str = "",
        persist_raises: bool = False,
        prepared: dict[str, Any] | None = None,
        prepared_raises: bool = False,
        provide_prepared: bool = True,
        mirror_raises: bool = False,
        provide_mirror: bool = True,
        run_row_raises: bool = False,
        provide_run_row: bool = True,
    ) -> None:
        self.buffer: list[str] = []
        self.persisted_events: list[str] = []
        self.saved_rows = 0
        self.run_calls: list[dict[str, Any]] = []
        # run 行预置 / 终态收口的调用记录（含调用顺序，用于断言"预置先于嵌套 run 启动"）
        self.precreated: list[dict[str, Any]] = []
        self.finalized: list[dict[str, Any]] = []
        self.order: list[str] = []
        self.run_row_raises = run_row_raises
        # 每次驱动 post-run run 时生效的运行期上下文（供断言"用哪个 agent_id 驱动"）
        self.runtimes: list[Any] = []
        # 镜像进外层 run 缓冲的事件（重连可见性：断线订阅者只读外层 run_id 的流）
        self.mirrored: list[Any] = []
        self.mirror_raises = mirror_raises
        self.workers = workers if workers is not None else {"grp-post": _worker()}
        self.events = events or []
        self.run_error = run_error
        self.config_cache = config_cache or {}
        self.persist_raises = persist_raises
        self.project = project
        self.user_identifier = user_identifier
        self.prepared = prepared or {}
        self.prepared_raises = prepared_raises
        host_kwargs: dict[str, Any] = {}
        if provide_prepared:
            host_kwargs["prepared_worker"] = self._aprepared
        if provide_mirror:
            host_kwargs["mirror_event"] = self._amirror
        if provide_run_row:
            host_kwargs["persist_running_run"] = self._aprecreate_run_row
            host_kwargs["finalize_run"] = self._afinalize_run
        self.host = PostRunHost(
            run=self._arun,
            persist_event=self._apersist_event,
            persist_run_row=self._apersist_run_row,
            worker_lookup=self._lookup,
            visibility_user_id=self._visibility_user_id,
            config_cache=self.config_cache,
            **host_kwargs,
        )

    async def _amirror(self, event: Any) -> None:
        """外层 run 缓冲的镜像入口（真实宿主写的是 Redis stream）。"""
        if self.mirror_raises:
            raise RuntimeError("buffer down")
        self.mirrored.append(event)

    async def _visibility_user_id(self) -> str | None:
        """可见性标识（``{项目名}_{邮箱}``）；未显式指定时用默认组合。"""
        return f"{self.project or 'proj'}_{self.user_identifier or 'u@x.com'}"

    async def _lookup(self, agent_id: str) -> AgentInfo | None:
        return self.workers.get(agent_id)

    async def _aprepared(self, reference: str) -> Any:
        """已准备员工快照解析器（返回 ``PreparedPostRunWorker`` 或脏值，模拟宿主实现）。"""
        if self.prepared_raises:
            raise RuntimeError("prepared lookup down")
        return self.prepared.get(reference)

    async def _apersist_event(self, event: Any) -> None:
        if self.persist_raises:
            raise RuntimeError("buffer down")
        # 自定义通知事件没有 content 字段：按其可读文案记录，便于断言回放内容
        text = getattr(event, "content", None) or getattr(event, "message", "")
        self.buffer.append(text)
        self.persisted_events.append(text)

    async def _apersist_run_row(self) -> None:
        self.saved_rows += 1

    async def _aprecreate_run_row(self, *, run_id: str, instruction: str = "") -> None:
        """run 行预置能力（真实宿主写的是会话 runs 里的 RUNNING 行）。"""
        if self.run_row_raises:
            raise RuntimeError("db down")
        self.precreated.append({"run_id": run_id, "instruction": instruction})
        self.order.append("precreate")

    async def _afinalize_run(self, *, run_id: str, status: Any, reason: str = "") -> None:
        """终态收口能力（真实宿主做"仅当仍为 running 才改写"的幂等写库）。"""
        if self.run_row_raises:
            raise RuntimeError("db down")
        self.finalized.append({"run_id": run_id, "status": status, "reason": reason})

    async def _arun(
        self,
        *,
        input: Any,
        session_id: str | None,
        user_id: str | None,
        run_id: str | None,
    ) -> AsyncIterator[Any]:
        self.run_calls.append(
            {
                "input": input,
                "session_id": session_id,
                "user_id": user_id,
                "run_id": run_id,
            }
        )
        self.runtimes.append(current_post_run_runtime())
        self.order.append("run")
        if self.run_error is not None:
            raise self.run_error
        for event in self.events:
            yield event

    # 模拟"客户端断线重连后的回放视图"：只读事件缓冲与当前 run 的持久化事件列表
    def replay_view(self) -> list[str]:
        return list(self.buffer) + list(self.persisted_events)


def _run_hook(
    fake: FakeHost,
    run_output: Any,
    *,
    session_id: str = "s-1",
    run_id: str = "run-1",
    source: str = "runs",
    is_post_run_run: bool = False,
    session_state: dict[str, Any] | None = None,
) -> tuple[PostRunHook, list[Any]]:
    hook = PostRunHook(
        fake.host,
        session_id=session_id,
        run_id=run_id,
        run_output=run_output,
        config_step_name=STORE_STEP,
        session_state=session_state,
        source=source,
        is_post_run_run=is_post_run_run,
    )
    events = asyncio.run(_collect(hook.aiter_events()))
    return hook, events


async def _collect(source: AsyncIterator[Any]) -> list[Any]:
    return [event async for event in source]


# ── 业务失败口径 ──


def test_is_failed_final_text_matches_existing_rule():
    assert is_failed_final_text("") is True
    assert is_failed_final_text("   ") is True
    assert is_failed_final_text("任务执行失败：远程不可用") is True
    assert is_failed_final_text("执行失败") is True
    assert is_failed_final_text("正常终稿") is False


def test_final_output_text_serializes_structured_content():
    assert final_output_text(_run_output(content=" 终稿 ")) == "终稿"
    assert final_output_text(_run_output(content=None)) == ""
    text = final_output_text(_run_output(content={"status": "SUCCESS", "answer": "ok"}))
    assert '"answer"' in text and "ok" in text


def test_classify_run_outcome_terminal_states():
    assert classify_run_outcome(_run_output(status=RunStatus.paused)) == PostRunOutcome.PAUSED
    assert (
        classify_run_outcome(_run_output(status=RunStatus.cancelled))
        == PostRunOutcome.CANCELLED
    )
    assert classify_run_outcome(_run_output(status=RunStatus.error)) == PostRunOutcome.ERROR
    assert (
        classify_run_outcome(_run_output(status=RunStatus.completed, content="终稿"))
        == PostRunOutcome.COMPLETED_SUCCESS
    )
    # 业务失败三种口径：空终稿 / 失败文案 / 提前 stop 的失败聚合结果
    assert (
        classify_run_outcome(_run_output(status=RunStatus.completed, content=""))
        == PostRunOutcome.COMPLETED_FAILED
    )
    assert (
        classify_run_outcome(
            _run_output(status=RunStatus.completed, content="任务执行失败：远端 500")
        )
        == PostRunOutcome.COMPLETED_FAILED
    )
    assert (
        classify_run_outcome(
            _run_output(
                status=RunStatus.completed,
                content={"status": "FAILED", "errors": ["DIGITAL_WORKER_UNAVAILABLE:x"]},
            )
        )
        == PostRunOutcome.COMPLETED_FAILED
    )


@pytest.mark.parametrize(
    "outcome,when,expected",
    [
        # always（缺省）：成功与两类失败都触发
        (PostRunOutcome.COMPLETED_SUCCESS, {PostRunTrigger.ALWAYS}, True),
        (PostRunOutcome.COMPLETED_FAILED, {PostRunTrigger.ALWAYS}, True),
        (PostRunOutcome.ERROR, {PostRunTrigger.ALWAYS}, True),
        # on_success：仅业务成功
        (PostRunOutcome.COMPLETED_SUCCESS, {PostRunTrigger.ON_SUCCESS}, True),
        (PostRunOutcome.COMPLETED_FAILED, {PostRunTrigger.ON_SUCCESS}, False),
        (PostRunOutcome.ERROR, {PostRunTrigger.ON_SUCCESS}, False),
        # on_failed：业务失败与异常失败
        (PostRunOutcome.COMPLETED_SUCCESS, {PostRunTrigger.ON_FAILED}, False),
        (PostRunOutcome.COMPLETED_FAILED, {PostRunTrigger.ON_FAILED}, True),
        (PostRunOutcome.ERROR, {PostRunTrigger.ON_FAILED}, True),
        # 多成员是"或"关系（接口下发数组的典型形态）
        (
            PostRunOutcome.COMPLETED_SUCCESS,
            {PostRunTrigger.ON_SUCCESS, PostRunTrigger.ON_FAILED},
            True,
        ),
        (
            PostRunOutcome.ERROR,
            {PostRunTrigger.ON_SUCCESS, PostRunTrigger.ON_FAILED},
            True,
        ),
        # 取消与暂停永不触发（任何 when）
        (PostRunOutcome.CANCELLED, {PostRunTrigger.ALWAYS}, False),
        (PostRunOutcome.CANCELLED, {PostRunTrigger.ON_FAILED}, False),
        (PostRunOutcome.PAUSED, {PostRunTrigger.ALWAYS}, False),
        (PostRunOutcome.PAUSED, {PostRunTrigger.ON_FAILED}, False),
    ],
)
def test_should_trigger_matrix(outcome, when, expected):
    assert should_trigger(frozenset(when), outcome) is expected


# ── 触发判定的端到端（hook 层） ──


def test_no_config_produces_nothing():
    """无配置 → 零产出、零 run、零持久化（行为与引入本能力前逐字一致）。"""
    fake = FakeHost()
    hook, events = _run_hook(fake, _run_output())
    assert events == []
    assert hook.triggered is False
    assert hook.notice_emitted is False
    assert fake.run_calls == [] and fake.saved_rows == 0 and fake.buffer == []


@pytest.mark.parametrize(
    "when,status,content,expected",
    [
        # when 缺省（接口未下发）→ always 口径
        (None, RunStatus.completed, "终稿", True),
        (None, RunStatus.error, "boom", True),
        # 三类取值的端到端语义
        (["always"], RunStatus.completed, "任务执行失败：x", True),
        (["always"], RunStatus.error, "boom", True),
        (["on_success"], RunStatus.completed, "终稿", True),
        (["on_success"], RunStatus.completed, "任务执行失败：x", False),
        (["on_success"], RunStatus.error, "boom", False),
        (["on_failed"], RunStatus.completed, "终稿", False),
        (["on_failed"], RunStatus.completed, "", True),
        (["on_failed"], RunStatus.error, "boom", True),
        (["on_success", "on_failed"], RunStatus.completed, "终稿", True),
        (["on_success", "on_failed"], RunStatus.error, "boom", True),
        (["always"], RunStatus.paused, "部分", False),
        (["always"], RunStatus.cancelled, "已取消", False),
        # 空数组 / 成员全非法在解析期已回落 always
        ([], RunStatus.completed, "终稿", True),
        (["sometimes"], RunStatus.completed, "终稿", True),
    ],
)
def test_trigger_end_to_end(when, status, content, expected):
    post_hook = {"digital_worker": "grp-post"}
    if when is not None:
        post_hook["when"] = when
    fake = FakeHost()
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": post_hook}, status=status, content=content),
    )
    assert hook.triggered is expected
    assert bool(fake.run_calls) is expected
    if expected:
        # 线索事件先行、post-run run 以新 run_id 驱动
        assert len(events) >= 1
        assert fake.run_calls[0]["run_id"] != "run-1"
    else:
        assert events == []


def test_event_triggered_only_once_per_run_and_empty_prompt_still_triggers():
    """空提示词（缺省）仍触发；输入只含 [历史上下文]，计划展示回落固定文案。"""
    fake = FakeHost()
    hook, _ = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True
    assert fake.run_calls[0]["input"] == "[历史上下文]\n会话终稿"
    assert "[当前任务]" not in fake.run_calls[0]["input"]


def test_instruction_injected_with_history():
    """有提示词时按既有跨员工格式物化（会话终稿 + 上游提示词）。"""
    fake = FakeHost()
    _run_hook(
        fake,
        _run_output_with_config(
            {
                "post_hook": {
                    "digital_worker": "grp-post",
                    "prompt": "归档本轮结论",
                }
            }
        ),
    )
    assert fake.run_calls[0]["input"] == build_context_injection(
        "会话终稿", "归档本轮结论"
    )


def test_post_run_run_shares_session_and_uses_new_run_id():
    fake = FakeHost()
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))
    call = fake.run_calls[0]
    assert call["session_id"] == "s-1"
    assert call["run_id"] and call["run_id"] != "run-1"
    assert call["user_id"] == "proj_u@x.com"


def test_business_failed_run_materializes_failure_output():
    fake = FakeHost()
    _run_hook(
        fake,
        _run_output_with_config(
            {"post_hook": {"digital_worker": "grp-post", "when": ["on_failed"]}},
            status=RunStatus.completed,
            content="任务执行失败：远端 500",
        ),
    )
    assert fake.run_calls[0]["input"] == "[历史上下文]\n任务执行失败：远端 500"


# ── 防递归 ──


def test_post_run_run_does_not_trigger_again_by_flag():
    fake = FakeHost()
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
        is_post_run_run=True,
    )
    assert hook.triggered is False and events == [] and fake.run_calls == []


def test_post_run_run_does_not_trigger_again_by_runtime_context():
    fake = FakeHost()
    runtime = PostRunRuntime(agent_id="grp-post", parent_run_id="run-0")
    with post_run_runtime(runtime):
        hook, events = _run_hook(
            fake,
            _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
        )
    assert hook.triggered is False and events == [] and fake.run_calls == []


def test_runtime_context_reset_after_use():
    from post_run import current_post_run_runtime

    assert current_post_run_runtime() is None
    with post_run_runtime(PostRunRuntime(agent_id="w")):
        assert current_post_run_runtime() is not None
    assert current_post_run_runtime() is None


def test_runtime_context_expires_even_if_reset_happens_in_another_context():
    """跨上下文退出（事件循环最终化钩子复制上下文）时，残留载体必须立即失效。

    不失效的后果：``is_post_run_run()`` 在原上下文里永远为真——任务状态上报、标题门禁、
    防递归判据被静默跳过（评审实测到的泄漏）。这里用 ``copy_context().run`` 精确复现
    "在另一个上下文里执行退出"。
    """
    import contextvars

    from post_run import current_post_run_runtime, is_post_run_run

    cm = post_run_runtime(PostRunRuntime(agent_id="w"))
    cm.__enter__()
    try:
        assert is_post_run_run() is True
        copied = contextvars.copy_context()
        # 在复制的上下文里退出：reset(token) 会失败（token 属于原上下文），必须被吞掉
        copied.run(cm.__exit__, None, None, None)
        # 载体已失效 → 原上下文与派生上下文都不再视为 post-run run
        assert current_post_run_runtime() is None
        assert is_post_run_run() is False
    finally:
        # 兜底：若上面的断言失败，别把上下文留给同进程的其它用例
        from post_run.runtime import _POST_RUN_RUNTIME

        holder = _POST_RUN_RUNTIME.get()
        if holder is not None:
            holder.active = False


# ── 降级（员工不可用） ──


def test_worker_unavailable_emits_notice_and_persists():
    fake = FakeHost(workers={})
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is False
    assert hook.notice_emitted is True
    assert fake.run_calls == []
    assert len(events) == 1
    text = events[0].content
    assert text.startswith(POST_RUN_NOTICE_PREFIX)
    assert "grp-post" in text and "已跳过" in text
    # 降级提示同样三写（缓冲 + 事件列表 + 落库）
    assert text in fake.buffer and text in fake.persisted_events
    assert fake.saved_rows == 1


@pytest.mark.parametrize(
    "worker",
    [
        _worker("grp-post", status="DISABLED"),
        _worker("grp-post", status="DEPRECATED"),
        _worker("grp-post", proto=AgentProto.LOCAL),
        _worker("grp-post", visible_scope=["other-project"]),
    ],
)
def test_worker_unavailable_faces(worker):
    fake = FakeHost(workers={"grp-post": worker}, project="proj", user_identifier="u@x.com")
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.notice_emitted is True and hook.triggered is False
    assert POST_RUN_NOTICE_PREFIX in events[0].content


def test_degrade_does_not_change_outer_run_result():
    fake = FakeHost(workers={})
    run_output = _run_output_with_config(
        {"post_hook": {"digital_worker": "grp-post"}}, content="原始终稿"
    )
    before = (run_output.status, run_output.content)
    _run_hook(fake, run_output)
    assert (run_output.status, run_output.content) == before


# ── 重连可见性：post-run 事件镜像进外层 run 缓冲 + 收尾线索 ──


def _completed_event(content: str = "后置员工结果", run_id: str = "post-1") -> Any:
    return SimpleNamespace(event="WorkflowCompleted", content=content, run_id=run_id)


def test_post_run_events_are_mirrored_into_outer_run_buffer():
    """断线重连的客户端只读外层 run_id 的流，故 post-run 事件必须镜像进去才看得到。"""
    fake = FakeHost(events=[RunContentEvent(content="进度1", run_id="post-1"), _completed_event()])
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))

    mirrored_types = [getattr(e, "event", None) for e in fake.mirrored]
    assert mirrored_types == ["RunContent", "WorkflowCompleted"]
    # 镜像的事件带的是 post-run run_id（外层流上因此出现第二个 run_id，前端需容忍）：
    # 设计契约见 design D10/D16；这里只钉住"逐条镜像、一条不漏"
    assert fake.mirrored[0].run_id == "post-1"


def test_completion_notification_is_a_structured_custom_event():
    """结束通知是专用自定义事件：请求方据 post_run_id 重连，状态/摘要/文案都在字段里。"""
    fake = FakeHost(events=[RunContentEvent(content="进度1", run_id="post-1"), _completed_event("终稿结论")])
    hook, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )

    assert hook.triggered is True
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.custom_event == POST_RUN_NOTIFICATION_CUSTOM_EVENT
    assert notification.phase == "finished"
    assert notification.status == "completed"
    assert notification.post_run_id == fake.run_calls[0]["run_id"]
    assert notification.parent_run_id == "run-1"
    assert notification.worker_id == "grp-post" and notification.reference == "grp-post"
    assert notification.source == "runs"
    assert "终稿结论" in notification.result_summary
    # 可读文案与旧的文本线索逐字同构（只做文本展示的消费方平滑迁移）
    assert notification.message.startswith(POST_RUN_CLUE_PREFIX)
    assert f"run_id={notification.post_run_id}" in notification.message
    # 三写（缓冲 + 当前 run 落库事件列表 + 落库）
    assert notification.message in fake.buffer and notification.message in fake.persisted_events
    assert fake.saved_rows >= 2


def test_completion_notification_reports_missing_terminal_event():
    """没有任何终态事件时，status=unknown 且文案如实标注（"驱动被提前中断"的诊断信号）。"""
    fake = FakeHost(events=[RunContentEvent(content="进度1", run_id="post-1")])
    _, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.status == "unknown" and notification.result_summary == ""
    assert "未收到终态事件" in notification.message


def test_completion_notification_reports_cancelled_on_cancel_exception():
    """取消是用户主动终止，与失败区分：status=cancelled（不带 error 摘要）。"""
    from agno.exceptions import RunCancelledException

    fake = FakeHost(run_error=RunCancelledException("run cancelled"))
    _, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.status == "cancelled" and notification.result_summary == ""
    assert "已取消" in notification.message


def test_early_close_of_hook_stream_is_handled():
    """消费方提前关闭流（GeneratorExit）不抛错、不吞异常（只留"驱动被提前中断"日志）。"""
    fake = FakeHost(events=[RunContentEvent(content="进度1", run_id="post-1")])
    hook = PostRunHook(
        fake.host,
        session_id="s-1",
        run_id="run-1",
        run_output=_run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
        config_step_name=STORE_STEP,
        source="runs",
    )

    async def _drive_then_close() -> Any:
        stream = hook.aiter_events()
        first = await stream.__anext__()  # 启动线索
        await stream.aclose()  # 消费方停止消费
        return first

    first = asyncio.run(_drive_then_close())
    assert first.content.startswith(POST_RUN_CLUE_PREFIX)
    assert hook.triggered is True


# ── run 行预置与终态收口（change ``precreate-post-run-run-row``） ──


def test_run_row_precreated_before_nested_run_starts():
    """预置 RUNNING 行必须发生在嵌套 run 启动之前（否则内层新读副本看不到它）。"""
    fake = FakeHost(events=[WorkflowCompletedEvent(run_id="post-1", content="结论")])
    _, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )

    assert fake.order == ["precreate", "run"]
    assert fake.precreated == [
        {"run_id": fake.run_calls[0]["run_id"], "instruction": fake.run_calls[0]["input"]}
    ]


def test_finalize_marks_row_error_when_nested_run_raises():
    """异常结局：收口必须把该行标为 error（嵌套 run 的异常分支不落库）。"""
    fake = FakeHost(run_error=RuntimeError("远程执行失败"))
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))

    assert fake.finalized
    last = fake.finalized[-1]
    assert last["run_id"] == fake.run_calls[0]["run_id"]
    assert last["status"] == RunStatus.error
    assert "远程执行失败" in last["reason"]


def test_finalize_marks_row_cancelled_on_cancel():
    from agno.exceptions import RunCancelledException

    fake = FakeHost(run_error=RunCancelledException("run cancelled"))
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))

    assert fake.finalized[-1]["status"] == RunStatus.cancelled
    assert fake.finalized[-1]["reason"] == ""


def test_finalize_marks_row_error_when_no_terminal_event():
    """无终态事件（驱动被提前中断）：收口按 error 兜底，不留 RUNNING 僵行。"""
    fake = FakeHost(events=[RunContentEvent(content="进度1", run_id="post-1")])
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))

    last = fake.finalized[-1]
    assert last["status"] == RunStatus.error
    assert "未收到终态事件" in last["reason"]


def test_finalize_is_completed_on_normal_end_without_self_save():
    """正常结束：嵌套 run 正常情况下已自行保存终态，收口按完成态兜底（宿主侧守卫幂等）。"""
    fake = FakeHost(events=[WorkflowCompletedEvent(run_id="post-1", content="结论")])
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))

    assert fake.finalized[-1]["status"] == RunStatus.completed


def test_early_close_still_finalizes_run_row():
    """消费方停止消费（GeneratorExit）时仍收口：RUNNING 行不得残留。

    落点说明：只读到启动线索就 close 时预置尚未发生（没有行需要收口）；本用例消费到
    嵌套 run 的第一个事件后再 close——此时该 run 的 RUNNING 行已预置、驱动被中断，
    正是"会残留 RUNNING 僵行"的窗口。收口在 finally 中执行，因此不受 GeneratorExit
    最终化时机影响（内层生成器由事件循环的最终化钩子逐层关闭）。
    """
    fake = FakeHost(
        events=[
            RunContentEvent(content="进度1", run_id="post-1"),
            WorkflowCompletedEvent(run_id="post-1", content="结论"),
        ]
    )
    hook = PostRunHook(
        fake.host,
        session_id="s-1",
        run_id="run-1",
        run_output=_run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
        config_step_name=STORE_STEP,
        source="runs",
    )

    async def _drive_then_close() -> Any:
        stream = hook.aiter_events()
        first = await stream.__anext__()  # 启动线索
        second = await stream.__anext__()  # 嵌套 run 的第一个事件（驱动中）
        await stream.aclose()  # 消费方停止消费
        for _ in range(50):
            if fake.finalized:
                break
            await asyncio.sleep(0)
        return first, second

    first, second = asyncio.run(_drive_then_close())
    assert first.content.startswith(POST_RUN_CLUE_PREFIX)
    assert second.content == "进度1"
    assert fake.precreated, "该窗口里预置已经发生，收口必须补上"
    assert fake.finalized and fake.finalized[-1]["status"] == RunStatus.error
    assert "未收到终态事件" in fake.finalized[-1]["reason"]


def test_run_row_persistence_failure_does_not_block_post_run():
    """预置/收口能力抛错时只记日志：post-run 照常启动、事件照常透传、通知照常输出。"""
    fake = FakeHost(
        events=[WorkflowCompletedEvent(run_id="post-1", content="结论")],
        run_row_raises=True,
    )
    _, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )

    assert fake.run_calls, "落库失败 MUST NOT 阻断 post-run 启动"
    assert isinstance(events[-1], PostRunNotificationEvent)
    assert events[-1].status == "completed"


def test_completion_notification_reports_business_failure():
    """框架 completed 但业务失败（如后置员工不可用）→ status=failed，不能报成 completed。"""
    failed = SimpleNamespace(
        event="WorkflowCompleted",
        content={"status": "FAILED", "errors": ["DIGITAL_WORKER_UNAVAILABLE:grp-post"]},
        run_id="post-1",
    )
    fake = FakeHost(events=[failed])
    _, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.status == "failed"
    assert "DIGITAL_WORKER_UNAVAILABLE" in notification.result_summary


def test_completion_notification_emitted_on_drive_exception():
    """驱动异常（raise）也必须给出结构化失败通知，否则请求方永远收不到 failed 状态。"""
    fake = FakeHost(run_error=RuntimeError("远程执行基础设施错误"))
    hook, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )

    assert hook.triggered is True
    notices = [e for e in events if isinstance(e, RunContentEvent) and e.content.startswith(POST_RUN_NOTICE_PREFIX)]
    assert len(notices) == 1 and "执行失败" in notices[0].content
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.status == "failed"
    assert "远程执行基础设施错误" in notification.result_summary
    assert "运行失败" in notification.message
    # 与线索事件同一规则三写（重连回放可读）
    assert notification.message in fake.buffer and notification.message in fake.persisted_events


def test_mirror_failure_does_not_break_forwarding():
    """镜像失败不得打断透传（少一条重连可见的事件 < 打断正在跑的 run）。"""
    post_events = [RunContentEvent(content="进度1", run_id="post-1"), _completed_event()]
    fake = FakeHost(events=post_events, mirror_raises=True)
    hook, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )
    assert hook.triggered is True
    assert events[1:3] == post_events


def test_host_without_mirror_capability_still_forwards():
    """宿主未提供镜像能力 → 行为退化为"只有未断线的连接能看到"，透传与收尾线索不受影响。"""
    post_events = [RunContentEvent(content="进度1", run_id="post-1"), _completed_event()]
    fake = FakeHost(events=post_events, provide_mirror=False)
    hook, events = _run_hook(
        fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}})
    )
    assert hook.triggered is True and fake.mirrored == []
    assert events[1:3] == post_events


# ── 已准备员工快照兜底（注册表给不出答案时的唯一来源） ──


def _prepared(reference: str = "grp-post", **overrides: Any) -> PreparedPostRunWorker:
    """构造"准备步骤解析结果"：上游引用 + 解析后的注册表条目（agent_id 为权威形态）。"""
    worker = _worker(overrides.pop("agent_id", "prj1-post"), **overrides)
    return PreparedPostRunWorker(reference=reference, worker=worker)


def test_registry_missing_falls_back_to_prepared_worker():
    """注册表缺条（长 run 期间同步全量替换 / 引用形态不含项目组前缀）→ 用准备快照兜底。

    断言两件事：后置处理照常启动（不再静默跳过），且驱动用的是**解析后的** agent_id
    ——否则 post-run run 的准备步骤会以 DIGITAL_WORKER_UNAVAILABLE 硬失败。
    """
    fake = FakeHost(workers={}, prepared={"grp-post": _prepared()})
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True and hook.notice_emitted is False
    assert events[0].content.startswith(POST_RUN_CLUE_PREFIX)
    assert "prj1-post" in events[0].content
    assert fake.runtimes[0].agent_id == "prj1-post"


def test_registry_wins_over_prepared_worker():
    """注册表可用即采用（权威来源：下线/禁用/可见范围回收都只反映在注册表里）。"""
    fake = FakeHost(
        workers={"grp-post": _worker("grp-post")},
        prepared={"grp-post": _prepared(agent_id="stale-id")},
    )
    hook, _ = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True
    assert fake.runtimes[0].agent_id == "grp-post"


def test_prepared_worker_not_usable_still_degrades():
    """快照命中但不可执行（已禁用）→ 仍按注册表原因降级，不启动 post-run run。"""
    fake = FakeHost(
        workers={},
        prepared={"grp-post": _prepared(status="DISABLED")},
    )
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is False and hook.notice_emitted is True
    assert fake.run_calls == []
    assert "未在注册中心找到该数字员工" in events[0].content


@pytest.mark.parametrize(
    "prepared",
    [
        # 引用不匹配（快照属于另一个引用）
        {"grp-post": _prepared(reference="other-ref")},
        # 脏形态（宿主实现细节变化 / 落库往返异常）
        {"grp-post": {"reference": "grp-post"}},
        {"grp-post": "grp-post"},
    ],
)
def test_prepared_worker_dirty_payload_degrades_quietly(prepared):
    """快照形状脏一律按"无快照"处理：降级提示照旧，不外抛异常。"""
    fake = FakeHost(workers={}, prepared=prepared)
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is False and hook.notice_emitted is True
    assert events[0].content.startswith(POST_RUN_NOTICE_PREFIX)


def test_prepared_lookup_failure_degrades_with_registry_reason():
    """兜底读取本身失败 → 按注册表原因降级（提示文案不变，不外抛）。"""
    fake = FakeHost(workers={}, prepared_raises=True)
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is False and hook.notice_emitted is True
    assert "未在注册中心找到该数字员工" in events[0].content


def test_host_without_prepared_capability_keeps_previous_semantics():
    """宿主未提供兜底能力（``prepared_worker=None``）→ 行为与引入兜底前逐字一致。"""
    fake = FakeHost(workers={}, provide_prepared=False)
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is False and hook.notice_emitted is True
    assert "未在注册中心找到该数字员工" in events[0].content


# ── 线索事件三写与顺序 ──


def test_clue_event_precedes_post_run_events_and_records_run_id():
    post_events = [
        RunContentEvent(content="post-run 输出", run_id="post-1"),
        SimpleNamespace(content="post-run 结束", event="WorkflowCompleted"),
    ]
    fake = FakeHost(events=post_events)
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True
    clue = events[0].content
    post_run_run_id = fake.run_calls[0]["run_id"]
    assert "grp-post" in clue
    assert f"run_id={post_run_run_id}" in clue
    # 线索先于 post-run run 的全部事件（其后是结构化的结束通知事件）
    assert events[1:3] == post_events
    assert isinstance(events[3], PostRunNotificationEvent)
    assert events[3].status == "completed"


def test_clue_event_is_persisted_before_post_run_starts():
    """三写必须在启动 post-run run 之前完成（否则运行期断线拿不到 run_id）。"""
    order: list[str] = []

    class OrderingHost(FakeHost):
        async def _apersist_event(self, event: Any) -> None:
            order.append("persist_event")
            await super()._apersist_event(event)

        async def _apersist_run_row(self) -> None:
            order.append("persist_run_row")
            await super()._apersist_run_row()

        async def _arun(self, **kwargs: Any) -> AsyncIterator[Any]:
            order.append("run")
            async for event in super()._arun(**kwargs):
                yield event

    fake = OrderingHost()
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))
    # 启动线索三写 → 驱动 post-run run → 收尾线索三写
    assert order[:3] == ["persist_event", "persist_run_row", "run"]
    assert order[3:] == ["persist_event", "persist_run_row"]


def test_clue_event_replayable_from_buffer_and_persisted_events():
    """重连回放（只读缓冲 + 落库事件）能读到线索事件 —— 这是 D10 兜底的前提。"""
    fake = FakeHost()
    _run_hook(fake, _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}))
    run_id = fake.run_calls[0]["run_id"]
    replay = fake.replay_view()
    # 启动线索（RunContent）+ 结束通知（自定义事件），各写缓冲与落库事件列表一次
    assert len(replay) == 4
    assert all(f"run_id={run_id}" in text for text in replay)
    assert fake.saved_rows == 2


def test_clue_event_lost_if_only_yielded_without_persist():
    """反例：宿主不落库时（只 yield），重连回放读不到线索事件。"""

    class YieldOnlyHost(FakeHost):
        async def _apersist_event(self, event: Any) -> None:
            return

        async def _apersist_run_row(self) -> None:
            return

    fake = YieldOnlyHost()
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True
    assert events  # 事件确实 yield 出去了
    assert fake.replay_view() == []  # 但重连回放（缓冲 + 落库事件）为空


def test_persist_failure_does_not_block_event_delivery():
    """持久化失败不影响事件透传（best-effort，只记 warning）。"""
    fake = FakeHost(persist_raises=True)
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True
    assert events and fake.run_calls


# ── post-run 自身异常遏制 ──


def test_post_run_failure_is_contained_and_outer_state_unchanged():
    fake = FakeHost(run_error=RuntimeError("远程执行基础设施错误"))
    run_output = _run_output_with_config(
        {"post_hook": {"digital_worker": "grp-post"}}, status=RunStatus.completed
    )
    hook, events = _run_hook(fake, run_output)
    # 不向外抛；外层终态与终稿不被改写
    assert hook.triggered is True
    assert run_output.status == RunStatus.completed and run_output.content == "会话终稿"
    assert events[0].content != "" and "run_id=" in events[0].content  # 线索事件照常
    failure_notices = [
        e for e in events if isinstance(e, RunContentEvent) and e.content.startswith(POST_RUN_NOTICE_PREFIX)
    ]
    assert len(failure_notices) == 1
    assert "执行失败" in failure_notices[0].content
    assert hook.notice_emitted is True


def test_unexpected_error_in_config_read_is_contained():
    """判定链路自身的异常同样只降级为提示（不外抛）。"""

    class BoomHost(FakeHost):
        async def _lookup(self, agent_id: str) -> AgentInfo | None:
            raise RuntimeError("registry down")

    fake = BoomHost()
    hook, events = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is False
    assert hook.notice_emitted is True
    assert events[0].content.startswith(POST_RUN_NOTICE_PREFIX)


# ── 配置来源 ──


def test_config_fallback_reads_instance_cache_when_step_output_missing():
    """异常失败时步骤输出可能不可读：回退实例按 run_id 键控的解析缓存。"""
    fake = FakeHost(
        config_cache={
            "run-1": PostRunConfig(digital_worker="grp-post", prompt="归档")
        }
    )
    hook, _ = _run_hook(fake, _run_output(step_results=[]))
    assert hook.triggered is True
    assert fake.run_calls[0]["input"] == build_context_injection("会话终稿", "归档")


def test_failed_session_data_step_output_yields_no_config():
    """首步失败形态（判别键 + 错误摘要）不含 post_hook：不得被当成平台字段解析。"""
    fake = FakeHost()
    hook, events = _run_hook(
        fake,
        _run_output(
            step_results=[
                _step_output(
                    STORE_STEP,
                    {
                        "prepare_session_data_failed": True,
                        "error": {"type": "ReadTimeout", "detail": ""},
                    },
                )
            ]
        ),
    )
    assert hook.triggered is False
    assert events == []
    assert fake.run_calls == []


def test_failed_session_data_step_output_falls_back_to_instance_cache():
    """失败形态与"步骤输出不可读"同口径：继续走实例缓存兜底，不提前短路。"""
    fake = FakeHost(
        config_cache={"run-1": PostRunConfig(digital_worker="grp-post", prompt="归档")}
    )
    hook, _ = _run_hook(
        fake,
        _run_output(
            step_results=[
                _step_output(
                    STORE_STEP,
                    {
                        "prepare_session_data_failed": True,
                        "error": {"type": "ReadTimeout", "detail": ""},
                    },
                )
            ]
        ),
    )
    assert hook.triggered is True
    assert fake.run_calls[0]["input"] == build_context_injection("会话终稿", "归档")


def test_step_output_takes_precedence_over_cache():
    fake = FakeHost(config_cache={"run-1": PostRunConfig(digital_worker="other-worker")})
    hook, _ = _run_hook(
        fake,
        _run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
    )
    assert hook.triggered is True
    assert "other-worker" not in fake.run_calls[0]["input"]


def test_missing_run_id_or_run_output_skips():
    fake = FakeHost()
    hook = PostRunHook(
        fake.host,
        session_id="s-1",
        run_id=None,
        run_output=_run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
        config_step_name=STORE_STEP,
    )
    assert asyncio.run(_collect(hook.aiter_events())) == []
    hook2 = PostRunHook(
        fake.host,
        session_id="s-1",
        run_id="run-1",
        run_output=None,
        config_step_name=STORE_STEP,
    )
    assert asyncio.run(_collect(hook2.aiter_events())) == []
    # 无 session_id：post-run run 会被框架落到新会话，破坏"同会话"语义 → 跳过
    hook3 = PostRunHook(
        fake.host,
        session_id=None,
        run_id="run-1",
        run_output=_run_output_with_config({"post_hook": {"digital_worker": "grp-post"}}),
        config_step_name=STORE_STEP,
    )
    assert asyncio.run(_collect(hook3.aiter_events())) == []
    assert fake.run_calls == []


# ── 路由覆盖（run 级）与输入物化 ──


def _step_input(extra_data: dict[str, Any]) -> SimpleNamespace:
    session_data = {"extra_data": extra_data}
    return SimpleNamespace(workflow_session=SimpleNamespace(session_data=session_data))


def _new_workflow() -> OrchestrationWorkflow:
    """不跑 __init__ 的 workflow 实例（只用类方法/不依赖构造期状态的方法）。"""
    return object.__new__(OrchestrationWorkflow)


def test_route_override_only_for_post_run_run():
    workflow = _new_workflow()
    step_input = _step_input(
        {
            "digital_workers": [
                {"name": "A", "agent_url": "u", "group_name": "grp", "agent_id": "grp-A"}
            ]
        }
    )
    # 会话直连员工 A：常规路由指向 A
    normal = asyncio.run(workflow._resolve_digital_workers(step_input))
    assert DigitalWorkerRoute.model_validate(normal.content).agent_id == "grp-A"

    # post-run run：run 级覆盖指向后置员工，且**不改写**会话下发的员工清单
    with post_run_runtime(PostRunRuntime(agent_id="grp-post")):
        overridden = asyncio.run(workflow._resolve_digital_workers(step_input))
    route = DigitalWorkerRoute.model_validate(overridden.content)
    assert route.is_direct_routing is True
    assert route.agent_id == "grp-post"
    assert [dw.agent_id for dw in route.digital_workers] == ["grp-post"]
    assert route.from_post_run_hook is True
    # 会话数据本身未被改写
    assert [dw["agent_id"] for dw in step_input.workflow_session.session_data["extra_data"]["digital_workers"]] == ["grp-A"]

    # 覆盖只作用于本 run：退出上下文后回到会话路由
    after = asyncio.run(workflow._resolve_digital_workers(step_input))
    assert DigitalWorkerRoute.model_validate(after.content).agent_id == "grp-A"


def test_prepare_loop_agent_input_uses_post_run_materialization():
    workflow = _new_workflow()
    workflow._loop_orchestration_agent = None
    workflow._post_run_configs_by_run_id = {}
    step_input = _step_input({})
    route = DigitalWorkerRoute(
        is_direct_routing=True,
        agent_id="grp-post",
        from_post_run_hook=True,
    )
    agents = SessionAgents(agents={"grp-post": _worker("grp-post")})

    def _get_step_output(step_name: str) -> Any:
        if step_name == "resolve_digital_workers":
            return SimpleNamespace(content=route)
        if step_name == "prepare_session_agents":
            return SimpleNamespace(content=agents)
        return None

    step_input.get_step_output = _get_step_output
    step_input.input = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s-1",
        user_id="proj_u@x.com",
        inputs=[InputPart(type="text", text="<物化输入>")],
    )
    step_input.workflow_session.session_data["session_state"] = {}
    run_context = SimpleNamespace(run_id="post-1", session_state={})

    with post_run_runtime(
        PostRunRuntime(
            agent_id="grp-post",
            instruction=build_context_injection("会话终稿", "归档"),
            plan_display="归档",
        )
    ):
        asyncio.run(workflow._prepare_loop_agent_input(step_input, run_context))

    state = run_context.session_state
    assert state[LOOP_DIRECT_INSTRUCTION_KEY] == "[历史上下文]\n会话终稿\n\n[当前任务]\n归档"
    assert state[LOOP_DIRECT_PLAN_DISPLAY_KEY] == "归档"
def test_prepare_loop_agent_input_plan_display_fallback_on_empty_instruction():
    workflow = _new_workflow()
    workflow._loop_orchestration_agent = None
    workflow._post_run_configs_by_run_id = {}
    step_input = _step_input({})
    route = DigitalWorkerRoute(
        is_direct_routing=True, agent_id="grp-post", from_post_run_hook=True
    )
    agents = SessionAgents(agents={"grp-post": _worker("grp-post")})

    def _get_step_output(step_name: str) -> Any:
        if step_name == "resolve_digital_workers":
            return SimpleNamespace(content=route)
        if step_name == "prepare_session_agents":
            return SimpleNamespace(content=agents)
        return None

    step_input.get_step_output = _get_step_output
    step_input.input = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s-1",
        user_id="proj_u@x.com",
        inputs=[InputPart(type="text", text="<空提示词物化输入>")],
    )
    step_input.workflow_session.session_data["session_state"] = {}
    run_context = SimpleNamespace(run_id="post-1", session_state={})

    with post_run_runtime(
        PostRunRuntime(
            agent_id="grp-post",
            instruction="[历史上下文]\n会话终稿",
            plan_display=POST_RUN_PLAN_DISPLAY_FALLBACK,
        )
    ):
        asyncio.run(workflow._prepare_loop_agent_input(step_input, run_context))

    state = run_context.session_state
    assert state[LOOP_DIRECT_INSTRUCTION_KEY] == "[历史上下文]\n会话终稿"
    assert state[LOOP_DIRECT_PLAN_DISPLAY_KEY] == POST_RUN_PLAN_DISPLAY_FALLBACK


# ── 跨轮直连判定排除 post-run run ──


def _completed_run(run_id: str, *, agent_id: str | None, output: str, post_run: bool):
    route = DigitalWorkerRoute(
        is_direct_routing=agent_id is not None,
        agent_id=agent_id,
        from_post_run_hook=post_run,
    )
    return SimpleNamespace(
        run_id=run_id,
        status=RunStatus.completed,
        step_results=[
            _step_output("resolve_digital_workers", route),
            _step_output("loop_execute", output),
        ],
    )


def test_cross_turn_direct_detection_skips_post_run_run():
    session = SimpleNamespace(
        runs=[
            _completed_run("run-a", agent_id="grp-A", output="A 的终稿", post_run=False),
            _completed_run("run-post", agent_id="grp-post", output="后置终稿", post_run=True),
        ]
    )
    step_input = SimpleNamespace(workflow_session=session)
    assert OrchestrationWorkflow._get_previous_direct_agent_id(step_input) == "grp-A"
    assert OrchestrationWorkflow._get_last_direct_worker_output(step_input) == "A 的终稿"


def test_cross_turn_detection_ignores_non_completed_runs():
    session = SimpleNamespace(
        runs=[
            _completed_run("run-a", agent_id="grp-A", output="A 的终稿", post_run=False),
            SimpleNamespace(run_id="run-p", status=RunStatus.paused, step_results=[]),
        ]
    )
    step_input = SimpleNamespace(workflow_session=session)
    assert OrchestrationWorkflow._get_previous_direct_agent_id(step_input) == "grp-A"
    assert OrchestrationWorkflow._get_last_direct_worker_output(step_input) == "A 的终稿"


def test_cross_turn_detection_with_only_post_run_runs_returns_none():
    session = SimpleNamespace(
        runs=[
            _completed_run("run-post", agent_id="grp-post", output="后置终稿", post_run=True)
        ]
    )
    step_input = SimpleNamespace(workflow_session=session)
    assert OrchestrationWorkflow._get_previous_direct_agent_id(step_input) is None
    assert OrchestrationWorkflow._get_last_direct_worker_output(step_input) is None


# ── 当前 run 行自持久化（D13 防回滚）与 token 暂存复位 ──


def test_reset_token_staging():
    state = {
        "_token_usage": {"run-1": {"records": [{"model_id": "m"}], "errors": {}}},
        # 旧版残留键也应被清理（迁移期）。
        "_token_requests": [{"model_id": "m"}],
        "_token_request_errors": {"m": True},
        "keep": 1,
    }
    reset_token_staging(state)
    assert "_token_usage" not in state
    assert "_token_requests" not in state and "_token_request_errors" not in state
    assert state["keep"] == 1
    reset_token_staging(None)  # 无操作、不抛


class _FakeSession:
    def __init__(self, runs: list[Any], session_state: dict[str, Any]) -> None:
        self.runs = runs
        self.session_data = {"session_state": session_state}
        self.upserted: list[str] = []

    def upsert_run(self, run: Any) -> None:
        for index, existing in enumerate(self.runs):
            if getattr(existing, "run_id", None) == run.run_id:
                self.runs[index] = run
                self.upserted.append(run.run_id)
                return
        self.runs.append(run)
        self.upserted.append(run.run_id)


def test_self_persist_run_row_keeps_memory_increments_and_resets_token_staging():
    outer_run = _run_output(status=RunStatus.error, run_id="run-1", content="boom")
    post_run_run = _run_output(status=RunStatus.completed, run_id="run-post")
    # DB 副本：外层 run 仍是 running（error 未落库）、只剩已算费的 token 暂存
    session = _FakeSession(
        runs=[
            SimpleNamespace(run_id="run-1", status=RunStatus.running, step_results=[]),
            post_run_run,
        ],
        session_state={
            "_token_usage": {"run-1": {"records": [{"model_id": "m"}], "errors": {}}},
            "_l3_evaluate": {"old": 1},
        },
    )
    saved: list[Any] = []
    saved_runs: list[Any] = []

    class Host:
        db = object()

        async def aget_session(self, *, session_id: str) -> Any:
            return session

        async def asave_session(self, *, session: Any) -> None:
            saved.append(session)

        async def asave_run(self, run: Any, *, session_id: str, user_id: Any = None) -> None:
            # agno 3.x 起 run 独立成表：会话保存之外还要显式写 run 行
            saved_runs.append(run)

        async def _apersist_session_and_run(self, session: Any, run: Any) -> None:
            """对齐 agno 3.x 的双写入口：会话行 + 单个 run 行。"""
            await self.asave_session(session=session)
            await self.asave_run(
                run=run,
                session_id=getattr(session, "session_id", None) or "s-1",
            )

    memory_state = {"_l3_evaluate": {"old": 1, "new": 2}, "real_user_id": "proj_u@x.com"}
    asyncio.run(
        OrchestrationWorkflow._aself_persist_current_run(
            Host(),
            session_id="s-1",
            run_output=outer_run,
            session_state=memory_state,
        )
    )
    assert saved == [session]
    # 外层 error 终态已落库（run 行走独立写入口）；post-run run 仍保留在会话 runs 中（不被回滚）
    assert [r.run_id for r in saved_runs] == ["run-1"]
    assert [r.run_id for r in session.runs] == ["run-1", "run-post"]
    assert session.runs[0].status == RunStatus.error
    # 内存增量（本轮尚未落库的 L3 采集等）并入会话行
    state = session.session_data["session_state"]
    assert state["_l3_evaluate"] == {"old": 1, "new": 2}
    assert state["real_user_id"] == "proj_u@x.com"
    # token 暂存已复位（防 post-run run 重复计费）
    assert "_token_usage" not in state


def test_self_persist_run_row_skips_without_db_or_session_id():
    class Host:
        db = None

        async def aget_session(self, *, session_id: str) -> Any:  # pragma: no cover
            raise AssertionError("不应访问 DB")

    asyncio.run(
        OrchestrationWorkflow._aself_persist_current_run(
            Host(), session_id="s-1", run_output=_run_output(), session_state={}
        )
    )
    asyncio.run(
        OrchestrationWorkflow._aself_persist_current_run(
            Host(), session_id=None, run_output=_run_output(), session_state={}
        )
    )


# ── 配置实例缓存（有界） ──


def test_post_run_config_cache_is_bounded():
    workflow = _new_workflow()
    workflow._post_run_configs_by_run_id = {}
    limits = 8
    for index in range(limits + 3):
        workflow._remember_post_run_config(
            f"run-{index}", PostRunConfig(digital_worker="grp-post")
        )
    assert len(workflow._post_run_configs_by_run_id) == limits
    # 按插入顺序淘汰最旧条目，最近的仍在
    assert "run-0" not in workflow._post_run_configs_by_run_id
    assert f"run-{limits + 2}" in workflow._post_run_configs_by_run_id


def test_post_run_config_cache_ignores_empty_config_or_run_id():
    workflow = _new_workflow()
    workflow._post_run_configs_by_run_id = {}
    workflow._remember_post_run_config("run-1", None)
    workflow._remember_post_run_config(None, PostRunConfig(digital_worker="grp-post"))
    assert workflow._post_run_configs_by_run_id == {}


def test_prepare_session_data_keys_cache_by_run_context_run_id(monkeypatch):
    """缓存取键用框架注入的 run_context.run_id（非 background 路径 runs[-1] 不是本 run）。"""
    class _FakeWebClient:
        def __init__(self):
            self.session = SimpleNamespace(
                get_session_extra_data=self._get_session_extra_data
            )

        async def _get_session_extra_data(self, session_id: str) -> Any:
            return SimpleNamespace(
                model_dump=lambda: {
                    "digital_workers": [],
                    "post_hook": {"digital_worker": "grp-post", "prompt": "归档"},
                }
            )

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", lambda: _FakeWebClient()
    )

    workflow = _new_workflow()
    workflow._post_run_configs_by_run_id = {}
    workflow._graceful_shutdown_manager = SimpleNamespace(
        is_accepting_requests=lambda: True
    )

    step_input = SimpleNamespace(
        input=TaskContext(
            trace_id="t",
            request_id="r",
            session_id="s-1",
            user_id="proj_u@x.com",
            inputs=[InputPart(type="text", text="执行任务")],
        ),
        # runs 为空：若用 runs[-1] 取键会得到 None，从而暴露取键错误
        workflow_session=SimpleNamespace(session_data={}, session_id="s-1", runs=[]),
    )
    run_context = SimpleNamespace(run_id="run-context-id")
    asyncio.run(
        OrchestrationWorkflow._prepare_session_data(workflow, step_input, run_context)
    )
    assert list(workflow._post_run_configs_by_run_id) == ["run-context-id"]
    assert (
        workflow._post_run_configs_by_run_id["run-context-id"].digital_worker == "grp-post"
    )


def test_prepare_session_data_falls_back_to_last_run_when_run_context_missing(monkeypatch):
    """run_context 缺失（旧调用方/替身）时回退 ``runs[-1]``，行为与引入本能力前兼容。"""
    class _FakeWebClient:
        def __init__(self):
            self.session = SimpleNamespace(
                get_session_extra_data=self._get_session_extra_data
            )

        async def _get_session_extra_data(self, session_id: str) -> Any:
            return SimpleNamespace(
                model_dump=lambda: {
                    "digital_workers": [],
                    "post_hook": {"digital_worker": "grp-post"},
                }
            )

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", lambda: _FakeWebClient()
    )

    workflow = _new_workflow()
    workflow._post_run_configs_by_run_id = {}
    workflow._graceful_shutdown_manager = SimpleNamespace(
        is_accepting_requests=lambda: True
    )

    step_input = SimpleNamespace(
        input=TaskContext(
            trace_id="t",
            request_id="r",
            session_id="s-1",
            user_id="proj_u@x.com",
            inputs=[InputPart(type="text", text="执行任务")],
        ),
        workflow_session=SimpleNamespace(
            session_data={},
            session_id="s-1",
            runs=[SimpleNamespace(run_id="placeholder-run")],
        ),
    )
    asyncio.run(OrchestrationWorkflow._prepare_session_data(workflow, step_input))
    assert list(workflow._post_run_configs_by_run_id) == ["placeholder-run"]


# ── post-run run 不上报会话任务状态 / 不生成标题 ──


def _sync_and_drain(session_id: str, tracker: Any, *, status: str, in_post_run: bool) -> None:
    """在真实事件循环里触发一次上报并等待其 fire-and-forget 任务收敛。"""

    async def _run() -> None:
        import contextlib

        from workflow import task_activity as task_activity_module

        context = (
            post_run_runtime(PostRunRuntime(agent_id="grp-post"))
            if in_post_run
            else contextlib.nullcontext()
        )
        with context:
            task_activity_module.sync_task_activity(
                session_id, tracker, override_status=status
            )
            await asyncio.sleep(0)
            pending = [
                task for task in asyncio.all_tasks() if task is not asyncio.current_task()
            ]
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    asyncio.run(_run())


def test_task_activity_report_suppressed_inside_post_run_run(monkeypatch):
    """post-run run 内不得上报会话任务状态（否则会覆盖外层 run 已上报的终态）。"""
    from schema.task import TaskActivityTracker
    calls: list[str] = []

    class _FakeClient:
        def __init__(self):
            self.activity = SimpleNamespace(
                save_task_activity=self._save_task_activity
            )

        async def _save_task_activity(self, session_id: str, status: str, *a, **kw):
            calls.append(status)

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", _FakeClient
    )
    tracker = TaskActivityTracker()

    _sync_and_drain("s-1", tracker, status="completed", in_post_run=False)
    assert calls == ["completed"]  # 外层 run：照常上报

    calls.clear()
    _sync_and_drain("s-1", tracker, status="error", in_post_run=True)
    assert calls == []  # post-run run：静默跳过


def test_post_run_run_generates_no_session_titles():
    """post-run run MUST NOT 生成临时/正式标题（会话可能只有 error 终态 run）。"""
    # 临时标题门禁：会话无 completed run 时常规 run 应生成，post-run run 不生成
    temp_input = SimpleNamespace(
        workflow_session=SimpleNamespace(session_id="s-1", session_data={}, runs=[])
    )
    assert OrchestrationWorkflow._should_generate_temporary_title(temp_input) is True
    with post_run_runtime(PostRunRuntime(agent_id="grp-post")):
        assert OrchestrationWorkflow._should_generate_temporary_title(temp_input) is False

    # 正式标题门禁：临时标题已开始且未定稿时常规 run 应生成，post-run run 不生成
    final_input = SimpleNamespace(
        workflow_session=SimpleNamespace(
            session_id="s-1",
            session_data={"session_title_round1_started": True},
            runs=[],
        )
    )
    assert OrchestrationWorkflow._should_generate_final_title(final_input) is True
    with post_run_runtime(PostRunRuntime(agent_id="grp-post")):
        assert OrchestrationWorkflow._should_generate_final_title(final_input) is False


def _route_run(status: Any, *, from_post_run_hook: bool) -> Any:
    """构造带持久化路由步骤输出的 run 替身（``_is_post_run_run_output`` 的判据）。"""
    return SimpleNamespace(
        status=status,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content=DigitalWorkerRoute(
                    is_direct_routing=True,
                    agent_id="grp-post" if from_post_run_hook else None,
                    from_post_run_hook=from_post_run_hook,
                ),
            )
        ],
    )


def test_has_completed_runs_ignores_post_run_runs():
    """post-run run 的 completed 不计入"已有完成轮"（否则失败首跑的会话永久无标题）。

    场景：外层首跑异常失败（error，标题 ROUND1 未启动）+ when 含 on_failed 的
    post-run run 完成（completed 落库）——下一轮用户消息仍应生成临时标题。
    """
    # 仅有 post-run 的 completed run：不算已有完成轮
    session = SimpleNamespace(
        runs=[_route_run(RunStatus.completed, from_post_run_hook=True)]
    )
    assert OrchestrationWorkflow._has_completed_runs(session) is False

    # post-run completed + 普通 completed：算已有完成轮
    session = SimpleNamespace(
        runs=[
            _route_run(RunStatus.completed, from_post_run_hook=False),
            _route_run(RunStatus.completed, from_post_run_hook=True),
        ]
    )
    assert OrchestrationWorkflow._has_completed_runs(session) is True

    # "外层 error + post-run completed"：临时标题门禁应放行（下一轮生成标题）
    session = SimpleNamespace(
        runs=[
            _route_run(RunStatus.error, from_post_run_hook=False),
            _route_run(RunStatus.completed, from_post_run_hook=True),
        ]
    )
    temp_input = SimpleNamespace(
        workflow_session=SimpleNamespace(
            session_id="s-1", session_data={}, runs=session.runs
        )
    )
    assert OrchestrationWorkflow._should_generate_temporary_title(temp_input) is True


def test_prepare_session_data_skips_guardrail_scan_for_post_run_run(monkeypatch):
    """post-run run 的输入是系统物化的（外层终稿 + 上游指令），不做用户输入扫描。

    外层终稿已在外层 run 经过用户输入侧的同一扫描并交付给用户；再扫会把"合法
    引用敏感内容"的终稿（如分析可疑文本的任务）误判为 UNSAFE_INPUT，让 post-run
    静默死于业务失败文案（非异常，无失败提示）。
    """
    class _FakeWebClient:
        def __init__(self):
            self.session = SimpleNamespace(
                get_session_extra_data=self._get_session_extra_data
            )

        async def _get_session_extra_data(self, session_id: str) -> Any:
            return SimpleNamespace(model_dump=lambda: {"digital_workers": []})

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", lambda: _FakeWebClient()
    )

    scanned: list[str] = []

    async def _unsafe_scan(text: str) -> dict:
        scanned.append(text)
        return {"safe": False, "issues": ["possible_sensitive_data"]}

    monkeypatch.setattr("workflow.orchestration_workflow.scan_content", _unsafe_scan)

    workflow = _new_workflow()
    workflow._post_run_configs_by_run_id = {}
    workflow._graceful_shutdown_manager = SimpleNamespace(
        is_accepting_requests=lambda: True
    )

    def _step_input() -> SimpleNamespace:
        return SimpleNamespace(
            input=TaskContext(
                trace_id="t",
                request_id="r",
                session_id="s-1",
                user_id="proj_u@x.com",
                inputs=[
                    InputPart(
                        type="text",
                        text="[历史上下文]\n分析可疑文本的会话终稿",
                    )
                ],
            ),
            workflow_session=SimpleNamespace(
                session_data={}, session_id="s-1", runs=[]
            ),
        )

    # post-run run：不扫描、正常返回会话额外数据（而非 UNSAFE_INPUT 的 FAILED 终态）
    async def _in_post_run() -> Any:
        with post_run_runtime(PostRunRuntime(agent_id="grp-post")):
            return await OrchestrationWorkflow._prepare_session_data(
                workflow, _step_input()
            )

    output = asyncio.run(_in_post_run())
    assert scanned == []
    assert isinstance(output.content, dict)

    # 对照：普通 run 照常扫描，命中风险时提前 stop（既有行为不变）
    output = asyncio.run(
        OrchestrationWorkflow._prepare_session_data(workflow, _step_input())
    )
    assert scanned and "分析可疑文本" in scanned[0]
    assert output.content["status"] == "FAILED"
    assert output.stop is True
