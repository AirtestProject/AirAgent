# coding=utf-8
"""首步失败形态在各准备步骤里的**接线**行为（端到端口径，而非门面函数本身的单测）。

为什么需要：``test_session_data_step_result.py`` 只验证门面函数，抓不住"步骤忘了走门面"这类
回归——把 ``_resolve_digital_workers`` / ``_download_skills`` / ``_prepare_loop_agent_input``
/ ``_build_loopagent_session_state`` / ``_get_post_run_reference`` 五处读取点整体改回旧的
``session_data.get("extra_data", {})``，全套单测曾经一位不变。这里按 spec
``session-data-preparation`` 的两个 Scenario 钉住接线：

- 失败轮**不沿用**上一轮残留的平台字段（员工清单 / 技能 / post_hook / 模型…）；
- 失败轮**保留**本 run 的沙箱标识（会话态顶层与 extra_data 两处都认）；
- 成功轮仍拿到完整平台字段，且成功路径返回的是会话态里那个 dict（就地修改会落回会话态）。
"""

from __future__ import annotations

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from types import SimpleNamespace
from typing import Any

import pytest
from agno.session.workflow import WorkflowSession

import workflow.orchestration_workflow as ow_module
from workflow.orchestration_workflow import OrchestrationWorkflow, SessionAgents
from workflow.session_data_step import (
    STEP_PREPARE_SESSION_DATA,
    build_failure_content,
    resolve_run_session_extra_data,
)

_STALE_EXTRA_DATA: dict[str, Any] = {
    "session_id": "sess-1",
    "skills": [{"skill_id": "s1", "skill_name": "demo", "url": "https://f/demo.zip"}],
    "bm_docsets": [{"env": "e", "name": "n", "docset_id": "d-1"}],
    "attachments": [{"url": "https://f/a.png", "name": "a.png", "file_type": "image"}],
    "digital_workers": [
        {"name": "w1", "agent_url": "http://w1", "agent_id": "grp-w1", "visibility": ["public"]}
    ],
    "post_hook": {"digital_worker": "grp-post", "when": ["always"]},
    "model": "flash",
    "user_input": "上一轮的输入",
    "sandbox_id": "sbx-stale",
}


def _step_input(
    *,
    content: Any,
    extra_data: dict[str, Any] | None = None,
    top_level_sandbox: bool = False,
) -> SimpleNamespace:
    """构造步骤输入替身：会话态 + 按名可取的首步步骤输出。"""
    session_data: dict[str, Any] = {}
    if extra_data is not None:
        session_data["extra_data"] = extra_data
    if top_level_sandbox:
        session_data["sandbox_id"] = "sbx-top"
        session_data["group_sandbox_id"] = "sbx-group-top"
    workflow_session = WorkflowSession(session_id="sess-1", session_data=session_data)

    def _get_step_output(name: str) -> Any:
        if name != STEP_PREPARE_SESSION_DATA:
            return None
        return SimpleNamespace(step_name=name, content=content)

    return SimpleNamespace(workflow_session=workflow_session, get_step_output=_get_step_output)


def _failure() -> dict[str, Any]:
    return build_failure_content({"type": "ReadTimeout", "detail": ""})


# ── 数字员工路由 ──


@pytest.mark.asyncio
async def test_router_ignores_stale_worker_list_on_failure() -> None:
    """失败轮不得按上一轮残留的员工清单走直连。"""
    step_input = _step_input(content=_failure(), extra_data=dict(_STALE_EXTRA_DATA))

    stub = SimpleNamespace(_read_session_state=OrchestrationWorkflow._read_session_state)
    output = await OrchestrationWorkflow._resolve_digital_workers(stub, step_input)

    assert output.content.digital_workers == []
    assert output.content.is_direct_routing is False


@pytest.mark.asyncio
async def test_router_still_uses_worker_list_on_success() -> None:
    """成功轮照常按本轮清单直连（对照：屏蔽只发生在失败轮）。"""
    step_input = _step_input(
        content=dict(_STALE_EXTRA_DATA), extra_data=dict(_STALE_EXTRA_DATA)
    )

    stub = SimpleNamespace(_read_session_state=OrchestrationWorkflow._read_session_state)
    output = await OrchestrationWorkflow._resolve_digital_workers(stub, step_input)

    assert [w.agent_id for w in output.content.digital_workers] == ["grp-w1"]
    assert output.content.is_direct_routing is True


# ── 技能下载 ──


@pytest.mark.asyncio
async def test_skills_step_ignores_stale_skills_on_failure() -> None:
    """失败轮不得按上一轮残留的 skills 清单去装技能（此处应直接返回空串、不触网）。"""
    step_input = _step_input(content=_failure(), extra_data=dict(_STALE_EXTRA_DATA))

    output = await OrchestrationWorkflow._download_skills(SimpleNamespace(), step_input)

    assert output.content == ""


# ── loop 运行态 ──


def _session_state_for_loop(step_input: SimpleNamespace) -> dict[str, Any]:
    stub = SimpleNamespace(
        _get_visibility_user_id=staticmethod(lambda step_input, task_context: "proj_u@x.com")
    )
    return OrchestrationWorkflow._build_loopagent_session_state(
        stub,
        step_input=step_input,
        task_context=SimpleNamespace(trace_id="t-1", user_id="u-1"),
        session_agents=SessionAgents(),
        run_id="run-1",
    )


def test_loop_state_keeps_only_sandbox_ids_on_failure() -> None:
    """失败轮传给 loop Agent 的会话额外数据只剩沙箱标识（顶层那份），平台字段全丢。"""
    step_input = _step_input(
        content=_failure(),
        extra_data=dict(_STALE_EXTRA_DATA),
        top_level_sandbox=True,
    )

    state = _session_state_for_loop(step_input)

    assert state["_session_extra_data"] == {
        "sandbox_id": "sbx-stale",  # extra_data 内那份优先（本轮写入的权威值）
        "group_sandbox_id": "sbx-group-top",
    }


def test_loop_state_carries_platform_fields_on_success() -> None:
    """成功轮照常带上平台字段与沙箱标识。"""
    extra_data = dict(_STALE_EXTRA_DATA) | {"sandbox_id": "sbx-inner"}
    step_input = _step_input(content=dict(extra_data), extra_data=extra_data)

    state = _session_state_for_loop(step_input)

    assert state["_session_extra_data"]["skills"] == extra_data["skills"]
    assert state["_session_extra_data"]["bm_docsets"] == extra_data["bm_docsets"]
    assert state["_session_extra_data"]["sandbox_id"] == "sbx-inner"


def test_success_path_returns_session_state_object_verbatim() -> None:
    """成功路径返回会话态里那个 dict：调用方就地修改必须落回会话态（既有行为）。"""
    extra_data = {"skills": []}
    step_input = _step_input(content=dict(extra_data), extra_data=extra_data)

    resolved = resolve_run_session_extra_data(step_input)

    assert resolved is extra_data
    resolved["run_mode"] = "orchestrated"
    assert step_input.workflow_session.session_data["extra_data"]["run_mode"] == "orchestrated"


# ── post-run 配置引用 ──


def test_post_run_reference_ignores_stale_post_hook_on_failure() -> None:
    """失败轮不得因上一轮残留的 post_hook 触发会话后置处理。"""
    step_input = _step_input(content=_failure(), extra_data=dict(_STALE_EXTRA_DATA))
    workflow = SimpleNamespace(_post_run_configs_by_run_id={})

    assert (
        OrchestrationWorkflow._get_post_run_reference(workflow, step_input, None) == ""
    )


def test_post_run_reference_still_reads_post_hook_on_success() -> None:
    """成功轮照常读到本轮下发的 post_hook。"""
    step_input = _step_input(
        content=dict(_STALE_EXTRA_DATA), extra_data=dict(_STALE_EXTRA_DATA)
    )
    workflow = SimpleNamespace(_post_run_configs_by_run_id={})

    assert (
        OrchestrationWorkflow._get_post_run_reference(workflow, step_input, None)
        == "grp-post"
    )


# ── 失败日志不得回显响应体取值 ──


@pytest.mark.asyncio
async def test_session_data_failure_log_does_not_echo_response_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """校验失败的日志只用结构化摘要：短 token / 取值片段不得进日志。

    回归用例：该分支曾把裸 ``exc`` 交给 ``%s``，而 pydantic 的 ``str(ValidationError)`` 会带
    ``input_value=``（响应体头尾取值片段，短凭据会完整出现）。
    """
    from pydantic import ValidationError

    from webapi.models.session import SesssionExtraDataResponse
    from schema.task import InputPart, TaskContext

    captured: list[str] = []
    monkeypatch.setattr(
        ow_module, "log_error", lambda msg, *args, **kwargs: captured.append(msg % args)
    )

    class _Client:
        def __init__(self):
            self.session = SimpleNamespace(
                get_session_extra_data=self._get_session_extra_data
            )

        async def _get_session_extra_data(self, session_id: str):
            try:
                SesssionExtraDataResponse.model_validate(
                    {"session_id": "s", "access_token": "SHORTTOKEN12345678"}
                )
            except ValidationError as exc:  # 真实异常类型（与生产一致）
                raise exc
            raise AssertionError("unreachable")

    monkeypatch.setattr("webapi.provider.get_default_webapi_client", _Client)

    class _Workflow:
        _graceful_shutdown_manager = SimpleNamespace(is_accepting_requests=lambda: True)
        _post_run_configs_by_run_id: dict = {}

        @staticmethod
        def _get_task_context(step_input):
            return TaskContext(
                trace_id="t-1",
                request_id="r-1",
                session_id="sess-1",
                user_id="u-1",
                inputs=[InputPart(type="text", text="执行任务")],
            )

        def _remember_post_run_config(self, run_id, config) -> None:
            return None

    step_input = _step_input(content=None)
    step_input.workflow_session.session_data["session_state"] = {}

    output = await OrchestrationWorkflow._prepare_session_data(_Workflow(), step_input)

    joined = "\n".join(captured)
    assert "SHORTTOKEN12345678" not in joined
    assert "SHORT" not in joined
    assert "ValidationError" in joined
    # 结构化摘要在日志与步骤结果里一致（字段路径），可定位又不带取值
    assert "skills:missing" in joined
    assert (
        output.content["error"]["detail"]
        == "skills:missing,bm_docsets:missing,attachments:missing"
    )
