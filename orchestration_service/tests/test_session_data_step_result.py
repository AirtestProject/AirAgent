# coding=utf-8
"""``workflow.session_data_step``：首步结果的形状契约、读取门面与"本轮数据"口径。

为什么需要：首步有两种结果形态（成功 = 平台 extra_data dict；失败 = 判别键 + 错误摘要），
且下游既有读步骤结果的（post-run 配置），也有读会话态的（数字员工路由 / 技能 / 沙箱 /
loop 输入）。这里钉住三条不变量：

- **成功形态与引入失败形态之前逐字一致**（它是落库/前端/既有读取方的契约），且判别键取值
  必须严格为 ``True`` 才当失败——平台字段由上游控制，靠"有某个字段"判断会把"本轮没下发附件"
  误判成失败；
- 旧格式（空串 / ``None`` / 非映射）按"本轮无额外数据"处理，历史 run 与续跑读回的数据都能读；
- 本轮拉取失败时**不得**把会话态里上一轮的残留平台字段当本轮数据用，但本 run 写入的
  ``sandbox_id`` / ``group_sandbox_id`` 必须保留（loop Agent 的沙箱工具依赖它）。
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from agno.session.workflow import WorkflowSession

from workflow.session_data_step import (
    SESSION_DATA_FAILED_KEY,
    STEP_PREPARE_SESSION_DATA,
    build_failure_content,
    parse_session_data_step_result,
    read_session_data_step_result,
    resolve_run_session_extra_data,
)

_PLATFORM_FIELDS = {
    "session_id": "sess-1",
    "skills": [{"skill_id": "s1"}],
    "bm_docsets": [],
    "attachments": [],
    "digital_workers": [{"name": "w", "agent_url": "http://w"}],
    "post_hook": {"digital_worker": "w"},
    "user_input": "执行任务",
}


def _step_input(
    *,
    step_content: Any = ...,
    extra_data: Any = ...,
    with_step_output: bool = True,
) -> SimpleNamespace:
    """构造最小 StepInput 替身：会话态 + 一个可按名取到的步骤输出。"""
    session_data: dict[str, Any] = {}
    if extra_data is not ...:
        session_data["extra_data"] = extra_data
    workflow_session = WorkflowSession(session_id="sess-1", session_data=session_data)

    def _get_step_output(name: str) -> Any:
        if name != STEP_PREPARE_SESSION_DATA or not with_step_output:
            return None
        return SimpleNamespace(step_name=name, content=step_content)

    return SimpleNamespace(workflow_session=workflow_session, get_step_output=_get_step_output)


# ── 归一：四种形态 ──


def test_success_shape_is_the_platform_dict_verbatim():
    """成功形态 = 平台 dict 原样（含 L3 并入字段与检查点血缘），一个字都不改。"""
    content = {**_PLATFORM_FIELDS, "redmine_id": "55255", "checkpoint_restore": {"a": 1}}

    result = parse_session_data_step_result(content)

    assert result.ok is True
    assert result.extra_data == content
    assert result.error is None
    assert result.get("skills") == _PLATFORM_FIELDS["skills"]


def test_failure_shape_is_parsed_as_failure():
    """失败形态：判别键为 True 时按失败解析，错误摘要取 error 对象。"""
    content = build_failure_content({"type": "ValidationError", "detail": "skills:missing"})

    result = parse_session_data_step_result(content)

    assert content == {
        SESSION_DATA_FAILED_KEY: True,
        "error": {"type": "ValidationError", "detail": "skills:missing"},
    }
    assert result.ok is False
    assert result.error == {"type": "ValidationError", "detail": "skills:missing"}
    assert result.extra_data == {}
    assert result.get("skills") is None


@pytest.mark.parametrize("content", ["", None, 0, [], "some-legacy-text"])
def test_legacy_and_dirty_contents_mean_no_extra_data(content: Any):
    """旧格式空串与脏值都按"本轮无额外数据"处理（没有错误摘要可给）。"""
    result = parse_session_data_step_result(content)

    assert result.ok is False
    assert result.extra_data == {}
    assert result.error is None


@pytest.mark.parametrize("value", ["yes", 1, None, False])
def test_discriminator_requires_strict_true(value: Any):
    """判别键必须是严格 True：其它取值（含平台真下发了同名字段）不算失败形态。"""
    content = {SESSION_DATA_FAILED_KEY: value, "skills": []}

    result = parse_session_data_step_result(content)

    assert result.ok is True
    assert result.extra_data == content


def test_reader_returns_none_without_step_output():
    """拿不到步骤输出（步骤未执行/非步骤路径）返回 None，与"本轮失败"区分开。"""
    assert read_session_data_step_result(_step_input(with_step_output=False)) is None
    assert read_session_data_step_result(SimpleNamespace()) is None


# ── 本轮数据口径 ──


def test_success_returns_session_state_object_verbatim():
    """成功：返回会话态里的那个 dict 原对象（本 run 写入的键必须在里面）。"""
    stored = {**_PLATFORM_FIELDS, "sandbox_id": "sbx-1", "group_sandbox_id": "sbx-g"}
    step_input = _step_input(step_content=dict(stored), extra_data=stored)

    resolved = resolve_run_session_extra_data(step_input)

    assert resolved is stored
    assert resolved["sandbox_id"] == "sbx-1"


def test_missing_step_output_falls_back_to_session_state():
    """拿不到步骤输出时回退会话态（保持引入失败形态之前的行为）。"""
    stored = {**_PLATFORM_FIELDS, "sandbox_id": "sbx-1"}
    step_input = _step_input(extra_data=stored, with_step_output=False)

    assert resolve_run_session_extra_data(step_input) is stored


def test_failure_drops_previous_turn_platform_fields():
    """本轮失败：上一轮残留的平台字段一律不可用（技能 / 员工清单 / post_hook / 模型…）。"""
    stale = {
        **_PLATFORM_FIELDS,
        "model": "flash",
        "knowledge": {"type": "bm"},
        "access_token": "secret",
        "sandbox_id": "sbx-1",
        "group_sandbox_id": "sbx-g",
    }
    step_input = _step_input(
        step_content=build_failure_content({"type": "ReadTimeout", "detail": ""}),
        extra_data=stale,
    )

    resolved = resolve_run_session_extra_data(step_input)

    assert set(resolved) == {"sandbox_id", "group_sandbox_id"}
    assert resolved["sandbox_id"] == "sbx-1"
    assert "post_hook" not in resolved


def test_legacy_empty_string_step_output_also_drops_stale_data():
    """旧格式空串（历史落库的 run）与失败形态同口径：不沿用残留平台字段。"""
    step_input = _step_input(step_content="", extra_data={**_PLATFORM_FIELDS, "sandbox_id": "s"})

    assert resolve_run_session_extra_data(step_input) == {"sandbox_id": "s"}


def test_failure_without_session_state_is_empty():
    """失败且会话态里没有任何 extra_data 时给出空 dict（调用方无需判 None）。"""
    step_input = _step_input(
        step_content=build_failure_content({"type": "ConnectError", "detail": ""})
    )

    assert resolve_run_session_extra_data(step_input) == {}


def test_failure_keeps_sandbox_ids_written_to_session_top_level():
    """全新会话首轮失败：extra_data 根本不存在，沙箱键在会话态顶层，同样必须保留。

    ``_prepare_sandbox`` 只在 ``"extra_data" in session_data`` 时写 extra_data 内的同名字段，
    而 ``session_data["sandbox_id"]`` 是恒写的——只读 extra_data 会让"平台抖动"升级成"沙箱
    不可用"，这正是 spec 场景"失败轮仍保留本 run 的沙箱标识"要覆盖的情形。
    """
    step_input = _step_input(
        step_content=build_failure_content({"type": "ReadTimeout", "detail": ""})
    )
    step_input.workflow_session.session_data["sandbox_id"] = "sbx-top"
    step_input.workflow_session.session_data["group_sandbox_id"] = "sbx-group-top"

    assert resolve_run_session_extra_data(step_input) == {
        "sandbox_id": "sbx-top",
        "group_sandbox_id": "sbx-group-top",
    }


def test_failure_prefers_extra_data_copy_of_sandbox_ids():
    """两处都有时以 extra_data 内那份为准（本轮写入的即最权威），不混用来源。"""
    step_input = _step_input(
        step_content=build_failure_content({"type": "ReadTimeout", "detail": ""}),
        extra_data={"sandbox_id": "sbx-inner", "skills": [{"skill_id": "s1"}]},
    )
    step_input.workflow_session.session_data["sandbox_id"] = "sbx-top"

    assert resolve_run_session_extra_data(step_input) == {"sandbox_id": "sbx-inner"}


def test_dirty_session_extra_data_is_tolerated():
    """会话态里的 extra_data 脏值（非映射）不影响读取：成功按空 dict、失败也按空 dict。"""
    dirty = _step_input(step_content={"skills": []}, extra_data="not-a-mapping")
    assert resolve_run_session_extra_data(dirty) == {}

    dirty_failed = _step_input(step_content="", extra_data="not-a-mapping")
    assert resolve_run_session_extra_data(dirty_failed) == {}
