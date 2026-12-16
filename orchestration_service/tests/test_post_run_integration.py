# coding=utf-8
"""会话 post-run 在 ``/runs`` 挂载点的集成用例（tasks 2.9）。

驱动**真实的** ``OrchestrationWorkflow._aexecute_stream`` 挂载路径与真实的
``_make_post_run_hook`` / ``_apersist_post_run_event``（→ 真实 ``_ahandle_event`` +
真实 ``agno`` 事件缓冲）/ ``_aself_persist_current_run`` / ``PostRunHook``；
仅在最外层接缝用假件替换（见 ``post_run_testkit``）。

覆盖：编排/直连模式（终答/直连终稿注入 + 同会话新一轮 run 产出、事件同流续推）、
HITL 主 run 暂停不触发、断线重连口径、异常失败分支（吞异常 + error 终态与 post-run
数据不被回滚）、员工不可用降级、post-run 自身异常遏制、无配置零行为变化。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from typing import Any

import pytest
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowCompletedEvent

from post_run import (
    POST_RUN_CLUE_PREFIX,
    POST_RUN_NOTICE_PREFIX,
    PostRunConfig,
    PostRunTrigger,
    PreparedPostRunWorker,
)
from post_run_testkit import (
    OUTER_RUN_ID,
    POST_WORKER,
    SESSION_ID,
    Harness,
    content_events,
    worker,
)
from schema.workflow_events import PostRunNotificationEvent


def _main_agent_events() -> list[Any]:
    """一次成功首跑的内层事件：主 Agent 终答 + 终态事件。"""
    return [
        RunContentEvent(content="主 Agent 终答", run_id=OUTER_RUN_ID),
        WorkflowCompletedEvent(run_id=OUTER_RUN_ID, content="主 Agent 终答"),
    ]


# ── 编排模式：终答注入 + 新一轮 run 产出 ──


def test_normal_completion_triggers_and_forwards_post_run_events(monkeypatch):
    post_run_events = [
        RunContentEvent(content="后置员工输出", run_id="post-run"),
        WorkflowCompletedEvent(run_id="post-run", content="后置员工输出"),
    ]
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER, "prompt": "归档"}},
        inner_events=_main_agent_events(),
        final_content="主 Agent 终答",
        post_run_events=post_run_events,
    )
    events = harness.drive()

    # 同一条流上：线索事件先于 post-run 事件，post-run 事件照常续推，最后是结束通知事件
    contents = content_events(events)
    assert contents[1].startswith(POST_RUN_CLUE_PREFIX)
    assert contents[2] == "后置员工输出"
    notification = events[-1]
    assert isinstance(notification, PostRunNotificationEvent)
    assert notification.status == "completed"
    assert notification.post_run_id == harness.arun_calls[0]["run_id"]
    # post-run 事件按原样透传（对象未被改写：镜像只额外写缓冲一次）
    forwarded = [e for e in events if isinstance(e, RunContentEvent) and e.content == "后置员工输出"]
    assert len(forwarded) == 1 and forwarded[0] is post_run_events[0]

    # 同会话、新 run_id 驱动新一轮 run，输入为物化后的（会话终稿 + 上游指令）
    call = harness.arun_calls[0]
    assert call["session_id"] == SESSION_ID
    assert call["run_id"] and call["run_id"] != OUTER_RUN_ID
    assert call["input"] == "[历史上下文]\n主 Agent 终答\n\n[当前任务]\n归档"

    # 线索事件三写生效：落进当前 run 的持久化事件列表、事件缓冲与数据库
    clue_text = contents[1]
    assert any(
        isinstance(e, RunContentEvent) and e.content == clue_text
        for e in harness.run_response.events
    )
    assert clue_text in harness.outer_replay()
    assert harness.saves and harness.saves[-1] is harness.session
    # 当前 run 的终态与终稿未被改写
    assert harness.run_response.status == RunStatus.completed
    assert harness.run_response.content == "主 Agent 终答"


def test_direct_mode_final_output_injected_without_polluting_previous_worker(monkeypatch):
    """直连模式：注入直连员工终稿；跨员工交接判定不重复注入上一轮员工终稿。"""
    previous = {
        "run_id": "prev-run",
        "status": RunStatus.completed,
        "step_results": [
            {
                "step_name": "resolve_digital_workers",
                "content": {"is_direct_routing": True, "agent_id": "grp-A"},
            },
            {"step_name": "loop_execute", "content": "上一轮 A 的终稿"},
        ],
    }
    previous_run = _run_like(previous)
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=[
            RunContentEvent(content="本轮直连终稿", run_id=OUTER_RUN_ID),
            WorkflowCompletedEvent(run_id=OUTER_RUN_ID, content="本轮直连终稿"),
        ],
        final_content="本轮直连终稿",
        extra_runs=[previous_run],
    )
    harness.drive()
    # 只注入本轮会话终稿（空指令 → 省略 [当前任务] 段），不含上一轮 A 的终稿
    assert harness.arun_calls[0]["input"] == "[历史上下文]\n本轮直连终稿"
    assert "上一轮 A 的终稿" not in harness.arun_calls[0]["input"]


def test_prepared_worker_snapshot_starts_post_run_when_registry_lacks_worker(monkeypatch):
    """注册表缺条（长 run 期间同步全量替换）时，本轮已准备的员工记录使 post-run 照常启动。

    上游引用与注册表 id 都可能不同形态（站点侧裸名 vs ``{group}-{name}``），prepare 步骤
    的消解结果随 ``step_results`` 落库，是 hook 此时唯一的可用来源；断言走的是"已准备
    记录 → 驱动 post-run run"的完整链路，而不是降级提示。
    """
    prepared = PreparedPostRunWorker(
        reference=POST_WORKER, worker=worker("prj1-post")
    )
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_main_agent_events(),
        final_content="主 Agent 终答",
        # 注册表里没有该后置员工（其他员工仍在，模拟"这一条瞬时缺掉"）
        workers={"other-worker": worker("other-worker")},
        prepared_worker=prepared,
    )
    events = harness.drive()

    contents = content_events(events)
    assert not any(c.startswith(POST_RUN_NOTICE_PREFIX) for c in contents)
    assert contents[-1].startswith(POST_RUN_CLUE_PREFIX)
    assert "prj1-post" in contents[-1]
    assert harness.arun_calls[0]["input"] == "[历史上下文]\n主 Agent 终答"


def _run_like(payload: dict[str, Any]) -> Any:
    """把 dict 形态的 run 转成属性可访问的替身（``step_results`` 保持 dict 输入）。"""
    from types import SimpleNamespace

    step_results = [
        SimpleNamespace(step_name=s["step_name"], content=s["content"])
        for s in payload["step_results"]
    ]
    return SimpleNamespace(
        run_id=payload["run_id"], status=payload["status"], step_results=step_results
    )


# ── HITL：主 run 暂停不触发 ──


def test_paused_run_does_not_trigger(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=[RunContentEvent(content="暂停前的部分输出", run_id=OUTER_RUN_ID)],
        terminal_status=RunStatus.paused,
        final_content="暂停前的部分输出",
    )
    events = harness.drive()
    assert harness.arun_calls == []
    assert content_events(events) == ["暂停前的部分输出"]
    assert harness.saves == []


# ── 异常失败分支（D13 收尾） ──


def test_error_branch_swallows_exception_and_keeps_post_run_data(monkeypatch):
    post_run_run = _run_like(
        {"run_id": "post-run", "status": RunStatus.completed, "step_results": []}
    )
    harness = Harness(
        monkeypatch,
        config={
            "post_hook": {"digital_worker": POST_WORKER, "when": ["on_failed"]}
        },
        inner_events=[RunContentEvent(content="部分输出", run_id=OUTER_RUN_ID)],
        inner_error=RuntimeError("远程执行基础设施错误"),
        post_run_events=[RunContentEvent(content="后置结果", run_id="post-run")],
        extra_runs=[post_run_run],
        db_session_state={
            "real_user_id": "proj_u@x.com",
            "_token_usage": {"run-1": {"records": [{"model_id": "m"}], "errors": {}}},
            "_l3_evaluate": {"before": 1},
        },
        memory_session_state={
            "real_user_id": "proj_u@x.com",
            "_l3_evaluate": {"before": 1, "from-outer-run": 2},
        },
    )
    # 异常失败时框架不回写 step_results（见 agno ``Workflow._aexecute_stream`` 的 except 分支），
    # 步骤输出读不到配置——这正是 _prepare_session_data 写入的实例缓存要兜住的场景。
    harness.run_response.step_results = []
    harness.workflow._post_run_configs_by_run_id = {
        OUTER_RUN_ID: PostRunConfig(
            digital_worker=POST_WORKER, when=frozenset({PostRunTrigger.ON_FAILED})
        )
    }
    # 不向外抛异常（外层 producer 的 except 分支会用过期副本整行覆盖）
    events = harness.drive()

    assert harness.arun_calls, "when 含 on_failed 应触发 post-run"
    assert harness.activity == ["error"]

    # 外层 error 终态落库；post-run run 的 run 行（启动时预置）也在会话 runs 中，
    # 且异常结局已被收口为 error；内存增量未被回滚
    assert harness.run_response.status == RunStatus.error
    saved = harness.saves[-1]
    saved_ids = [r.run_id for r in saved.runs]
    assert "post-run" in saved_ids
    assert OUTER_RUN_ID in saved_ids
    new_row = next(r for r in saved.runs if r.run_id not in ("post-run", OUTER_RUN_ID))
    assert new_row.run_id == harness.arun_calls[0]["run_id"]
    assert new_row.status == RunStatus.error
    state = saved.session_data["session_state"]
    assert state["_l3_evaluate"] == {"before": 1, "from-outer-run": 2}
    assert "_token_usage" not in state  # 已算费的本轮暂存已复位（防重复计费）
    assert any(text.startswith(POST_RUN_CLUE_PREFIX) for text in content_events(events))


def test_error_branch_without_post_run_config_still_raises(monkeypatch):
    """无配置：异常分支逐字保持现状（照常上抛、不产生额外保存点）。"""
    harness = Harness(
        monkeypatch,
        config=None,
        inner_events=[],
        inner_error=RuntimeError("boom"),
    )

    with pytest.raises(RuntimeError, match="boom"):
        harness.drive()
    assert harness.arun_calls == []
    assert harness.saves == []  # 既有保存路径（producer except）负责落库


# ── 断线重连口径 ──


def test_reconnect_replay_visibility(monkeypatch):
    """重连后订阅**外层 run_id** 的客户端也能看到 post-run 的进度与收尾（design D19）。"""
    post_run_events = [RunContentEvent(content="后置结果", run_id="post-run")]
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_main_agent_events(),
        final_content="主 Agent 终答",
        post_run_events=post_run_events,
    )
    events = harness.drive()

    # 外层 run_id 的回放：含线索事件，**且含经外层发布的 post-run 透传事件**
    # （断线重连的客户端只订阅外层 run_id 的流）
    outer_replay = harness.outer_replay()
    assert any(text.startswith(POST_RUN_CLUE_PREFIX) for text in outer_replay)
    assert "后置结果" in outer_replay
    # 每条事件在外层流里恰好一条：hook 不再自己写外层流，只由消费方发布
    outer_buffered = [id(event) for _, event in harness.buffer.get_events(OUTER_RUN_ID)]
    assert len(outer_buffered) == len(set(outer_buffered)) == len(events)
    # 镜像只进缓冲：外层 run 的落库事件列表里只有启动/收尾两条线索
    persisted = [e.content for e in harness.run_response.events if isinstance(e, RunContentEvent)]
    assert "后置结果" not in persisted

    # post-run run_id 的回放：由 hook 镜像进它自己的流（前台流驱动，框架不为它发布）
    post_run_run_id = harness.arun_calls[0]["run_id"]
    assert post_run_run_id != OUTER_RUN_ID
    buffered = [event.content for _, event in harness.buffer.get_events(post_run_run_id)]
    assert "后置结果" in buffered

    # 线索事件里的 run_id 是前端续订依据
    clue = [text for text in content_events(events) if text.startswith(POST_RUN_CLUE_PREFIX)][0]
    assert f"run_id={post_run_run_id}" in clue


# ── 降级：员工不可用 ──


def test_unavailable_worker_degrades_at_mount_point(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_main_agent_events(),
        final_content="主 Agent 终答",
        workers={POST_WORKER: worker(POST_WORKER, status="DISABLED")},
    )
    events = harness.drive()

    notices = [
        text for text in content_events(events) if text.startswith(POST_RUN_NOTICE_PREFIX)
    ]
    assert len(notices) == 1 and "未上线" in notices[0]
    assert harness.arun_calls == []
    # 提示事件三写：可被重连回放读到，且当前 run 结果不变
    assert notices[0] in harness.outer_replay()
    assert harness.run_response.status == RunStatus.completed
    assert harness.run_response.content == "主 Agent 终答"


# ── post-run 自身异常 ──


def test_post_run_failure_does_not_rewrite_outer_terminal_state(monkeypatch):
    harness = Harness(
        monkeypatch,
        config={"post_hook": {"digital_worker": POST_WORKER}},
        inner_events=_main_agent_events(),
        final_content="主 Agent 终答",
        post_run_error=RuntimeError("远程执行基础设施错误"),
    )
    events = harness.drive()

    assert harness.run_response.status == RunStatus.completed
    assert harness.run_response.content == "主 Agent 终答"
    notices = [
        text for text in content_events(events) if text.startswith(POST_RUN_NOTICE_PREFIX)
    ]
    assert len(notices) == 1 and "执行失败" in notices[0]
    assert notices[0] in harness.outer_replay()


# ── 无配置零行为变化 ──


def test_no_config_is_zero_behavior_change(monkeypatch):
    inner_events = _main_agent_events()
    harness = Harness(
        monkeypatch,
        config=None,
        inner_events=inner_events,
        final_content="主 Agent 终答",
    )
    events = harness.drive()

    assert events == inner_events
    assert harness.arun_calls == []
    assert harness.saves == []  # 不产生额外保存点
    assert harness.outer_replay() == ["主 Agent 终答"]
