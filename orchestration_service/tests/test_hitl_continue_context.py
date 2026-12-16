"""远程响应身份与工作流续跑上下文的隔离契约。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from agno.models.response import ToolExecution

from digital_worker import request_context as remote_context
from digital_worker.hitl import continuation
from digital_worker.types import DigitalWorkerPauseSignal
from schema.agent_info import AgentInfo
from workflow import continue_context


@pytest.mark.asyncio
async def test_continue_contexts_are_task_local_and_independent():
    """并发续跑各自保留锁、活会话和响应身份，结束后恢复外层上下文。"""
    async def observe(identity):
        state = {"identity": identity}
        owner_token = continue_context.set_continue_lock_owner(identity)
        state_token = continue_context.set_continue_session_state(state)
        user_token = remote_context.set_x_user_id(identity)
        try:
            await asyncio.sleep(0)
            assert continue_context.get_continue_lock_owner() == identity
            assert continue_context.get_continue_session_state() is state
            assert remote_context.get_x_user_id() == identity
        finally:
            remote_context.reset_x_user_id(user_token)
            continue_context.reset_continue_session_state(state_token)
            continue_context.reset_continue_lock_owner(owner_token)

    await asyncio.gather(observe("responder-a"), observe("responder-b"))

    assert remote_context.get_x_user_id() is None
    assert continue_context.get_continue_lock_owner() is None
    assert continue_context.get_continue_session_state() is None


@pytest.fixture
def continue_with_operator(monkeypatch):
    """保留真实续跑和流消费，只替换签名密钥与外部取消存储。"""
    monkeypatch.setattr(continuation, "get_jwt_issuer", lambda: SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
    ))
    agent = AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote",
        version="1", visible_scope=["public"],
    )

    def request(construct, responder):
        return continuation.stream_remote_continue(
            step_id="step", agent_info=agent,
            paused_signal=DigitalWorkerPauseSignal(
                remote_run_id="remote", pause_event=None,
                accumulated_content="部分", runnable=SimpleNamespace(acontinue_run=construct),
            ),
            updated_tool=ToolExecution(tool_name="ask"),
            continue_session_id="session", user_id=responder,
            is_workflow_cancelled=AsyncMock(return_value=False),
        )

    return request


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_operator_scope_ends_before_stream_consumption(continue_with_operator, asynchronous):
    """同步和异步构造均能读取响应人，消费、交付和关闭时已恢复外层身份。"""
    seen = []

    async def events():
        seen.append(("consume", remote_context.get_x_user_id()))
        try:
            yield SimpleNamespace(event="RunCompleted", run_id="remote", metrics=None)
        finally:
            seen.append(("close", remote_context.get_x_user_id()))

    def construct(**kwargs):
        seen.append(("construct", remote_context.get_x_user_id()))
        return events()

    async def async_construct(**kwargs):
        await asyncio.sleep(0)
        return construct(**kwargs)

    token = remote_context.set_x_user_id("previous")
    try:
        stream = continue_with_operator(async_construct if asynchronous else construct, "responder")
        try:
            await anext(stream)
            assert remote_context.get_x_user_id() == "previous"
        finally:
            await stream.aclose()
        assert remote_context.get_x_user_id() == "previous"
    finally:
        remote_context.reset_x_user_id(token)
    assert seen == [
        ("construct", "responder"), ("consume", "previous"), ("close", "previous"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_construct_failure_restores_operator(continue_with_operator, asynchronous):
    """两种请求构造失败均恢复身份并原样传播异常。"""
    def construct(**kwargs):
        assert remote_context.get_x_user_id() == "responder"
        raise ValueError("construct failed")

    async def async_construct(**kwargs):
        await asyncio.sleep(0)
        return construct(**kwargs)

    token = remote_context.set_x_user_id("previous")
    try:
        with pytest.raises(ValueError, match="construct failed"):
            await anext(continue_with_operator(
                async_construct if asynchronous else construct, "responder",
            ))
        assert remote_context.get_x_user_id() == "previous"
    finally:
        remote_context.reset_x_user_id(token)


@pytest.mark.asyncio
async def test_cancel_during_construct_restores_operator_in_same_task(continue_with_operator):
    """等待请求构造时取消，在被取消协程自身断言恢复，避免仅验证父任务的隔离。"""
    entered = asyncio.Event()
    waiting = asyncio.Event()
    restored = []

    async def construct(**kwargs):
        assert remote_context.get_x_user_id() == "responder"
        entered.set()
        await waiting.wait()

    async def consume():
        token = remote_context.set_x_user_id("previous")
        try:
            await anext(continue_with_operator(construct, "responder"))
        finally:
            restored.append(remote_context.get_x_user_id())
            remote_context.reset_x_user_id(token)

    task = asyncio.create_task(consume())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert restored == ["previous"]
    assert remote_context.get_x_user_id() is None


@pytest.mark.asyncio
async def test_concurrent_requests_do_not_share_operators(continue_with_operator):
    """两个续跑在构造等待期间交错，每次构造与事件交付均保持协程身份。"""
    ready = {identity: asyncio.Event() for identity in ("first", "second")}
    seen = []

    async def consume(identity, other):
        async def construct(**kwargs):
            ready[identity].set()
            await ready[other].wait()
            seen.append(remote_context.get_x_user_id())

            async def events():
                assert remote_context.get_x_user_id() is None
                yield SimpleNamespace(event="RunCompleted", run_id="remote", metrics=None)

            return events()

        async for item in continue_with_operator(construct, identity):
            assert remote_context.get_x_user_id() is None

    await asyncio.gather(consume("first", "second"), consume("second", "first"))
    assert sorted(seen) == ["first", "second"]
    assert remote_context.get_x_user_id() is None
