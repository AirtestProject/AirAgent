# coding=utf-8
"""验证 ``ParentChildRunRegistry`` 的 cancel reason 存取与生命周期。

覆盖直连数字员工 HITL 超时场景下 reason 跨协程传递的存储层：
- ``acancel_run`` 在 reaper 协程内调用 ``mark_cancelled`` 写入 reason；
- ``_adapt_plan_events`` 流末兜底在 workflow run 协程调用 ``get_cancel_reason`` 读取；
- ``drop_parent`` 不清 reason（reason 生命周期长于父子映射），
  由消费者读后调用 ``drop_cancel_reason`` 清理。
"""

from __future__ import annotations

import pytest

from utils.cancel_registry import (
    ParentChildRunRegistry,
    reset_cancel_registry_for_testing,
)
from utils.cancel_user_context import bind_cancel_reason, get_cancel_source


@pytest.mark.asyncio
async def test_structured_source_survives_generic_reason_and_parent_cleanup():
    """来源跨协程保留，通用文案不覆盖，显式清理后不会泄漏。"""
    registry = ParentChildRunRegistry()
    with bind_cancel_reason("user cancelled", source="user_cancelled"):
        with bind_cancel_reason("generic"):
            assert get_cancel_source() == "user_cancelled"
        await registry.mark_cancelled("source-run", "user cancelled")
    await registry.mark_cancelled("source-run", "workflow cancelled")
    await registry.drop_parent("source-run")
    assert await registry.get_cancel_source("source-run") == "user_cancelled"
    await registry.drop_cancel_reason("source-run")
    assert await registry.get_cancel_source("source-run") is None


@pytest.fixture(autouse=True)
def _reset_cancel_registry():
    """每个用例独立的 registry 单例，避免 reason / children 残留泄漏。"""
    reset_cancel_registry_for_testing()
    yield
    reset_cancel_registry_for_testing()


@pytest.mark.asyncio
async def test_mark_cancelled_stores_reason() -> None:
    """mark_cancelled 写入的 reason 可被 get_cancel_reason 读出。"""
    registry = ParentChildRunRegistry()
    await registry.mark_cancelled("run-1", "hitl timeout")
    assert await registry.get_cancel_reason("run-1") == "hitl timeout"


@pytest.mark.asyncio
async def test_mark_cancelled_normalizes_none_and_empty_to_empty_string() -> None:
    """None / 空串归一为空字符串，与 _handle_run_cancelled 的 get_cancel_reason() or "" 对齐。"""
    registry = ParentChildRunRegistry()
    await registry.mark_cancelled("run-1", None)
    assert await registry.get_cancel_reason("run-1") == ""
    await registry.mark_cancelled("run-2", "")
    assert await registry.get_cancel_reason("run-2") == ""


@pytest.mark.asyncio
async def test_mark_cancelled_is_idempotent_overwrite() -> None:
    """多次 mark_cancelled 同一 run 以最后一次 reason 为准。"""
    registry = ParentChildRunRegistry()
    await registry.mark_cancelled("run-1", "hitl timeout")
    await registry.mark_cancelled("run-1", "user cancel")
    assert await registry.get_cancel_reason("run-1") == "user cancel"


@pytest.mark.asyncio
async def test_get_cancel_reason_unknown_run_returns_empty() -> None:
    """未记录的 run_id 返回空字符串而非 None。"""
    registry = ParentChildRunRegistry()
    assert await registry.get_cancel_reason("never-seen") == ""


@pytest.mark.asyncio
async def test_get_cancel_reason_empty_run_id_returns_empty() -> None:
    """空 run_id 短路返回空字符串。"""
    registry = ParentChildRunRegistry()
    assert await registry.get_cancel_reason(None) == ""
    assert await registry.get_cancel_reason("") == ""


@pytest.mark.asyncio
async def test_mark_cancelled_empty_run_id_is_noop() -> None:
    """空 run_id 不写入。"""
    registry = ParentChildRunRegistry()
    await registry.mark_cancelled(None, "hitl timeout")
    await registry.mark_cancelled("", "hitl timeout")
    assert await registry.get_cancel_reason(None) == ""


@pytest.mark.asyncio
async def test_drop_cancel_reason_clears() -> None:
    """drop_cancel_reason 后 reason 不可读。"""
    registry = ParentChildRunRegistry()
    await registry.mark_cancelled("run-1", "hitl timeout")
    await registry.drop_cancel_reason("run-1")
    assert await registry.get_cancel_reason("run-1") == ""


@pytest.mark.asyncio
async def test_drop_parent_does_not_clear_reason() -> None:
    """drop_parent 只清 children 映射，不清 reason——保证第二次 sync 仍可读。

    这是 reason 跨协程传递正确性的关键：acancel_run 内 drop_parent 在
    _handle_run_cancelled（第一次 sync）之前调用，而 _adapt_plan_events 流末
    兜底（第二次 sync）在 acancel_run 返回后才执行，此时 reason 必须仍在。
    """
    registry = ParentChildRunRegistry()
    await registry.register_child("run-1", "child-1")
    await registry.mark_cancelled("run-1", "hitl timeout")
    await registry.drop_parent("run-1")
    # children 已清空
    assert await registry.get_children("run-1") == set()
    # reason 仍可读
    assert await registry.get_cancel_reason("run-1") == "hitl timeout"
