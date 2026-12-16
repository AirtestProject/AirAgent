"""共同输入准备、优先级及两调用方减负的契约。"""

import ast
from pathlib import Path

import httpx
import pytest

import digital_worker.worker as worker_module
from digital_worker.request_context import prepare_execution_input, remote_session_state
from digital_worker.resolver import resolve_execution_timeout
from digital_worker.types import DigitalWorkerPauseSignal, DigitalWorkerTerminalState
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo


@pytest.mark.parametrize("value", [None, "", "real-user"])
def test_identity_write_uses_original_live_extra_dictionary(value):
    """空值也必须写入既有目标，出站过滤不能替换本地活字典。"""
    extra = {"digital_workers": ["local"]}
    state = {"real_user_id": value, "_session_extra_data": extra}
    prepare_execution_input(state)
    assert state["_session_extra_data"] is extra
    assert extra["real_user_id"] == value
    forwarded = remote_session_state(state)
    assert forwarded["_session_extra_data"] == {"real_user_id": value}
    assert extra["digital_workers"] == ["local"]


def test_missing_identity_does_not_create_state_and_identity_creates_missing_container():
    """缺身份不新建容器；存在身份却缺容器时按需创建，出站过滤语义不变。"""
    prepare_execution_input(None)
    state = {}
    prepare_execution_input(state)
    assert state == {}

    identity_only = {"real_user_id": "user"}
    prepare_execution_input(identity_only)
    assert identity_only == {
        "real_user_id": "user",
        "_session_extra_data": {"real_user_id": "user"},
    }
    assert remote_session_state(identity_only)["_session_extra_data"] == {
        "real_user_id": "user",
    }


@pytest.mark.parametrize("explicit", [15.0, httpx.Timeout(30), None])
def test_explicit_timeout_precedes_session_read_override(explicit):
    """只有无显式覆盖时才读取会话读超时。"""
    state = {"_digital_worker_read_timeout_seconds": 3600}
    actual = resolve_execution_timeout(explicit, state)
    if explicit is not None:
        assert actual is explicit
    else:
        assert actual.read == 3600
        assert actual.connect == 10


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
@pytest.mark.parametrize("explicit", [
    25.0, httpx.Timeout(connect=2, read=45, write=3, pool=4),
    httpx.Timeout(None), None,
])
async def test_same_effective_timeout_reaches_initial_run(monkeypatch, route, explicit):
    """两入口共享身份准备一次，首次运行使用与会话/显式配置一致的读超时。"""
    captured = {}
    prepared = []
    original = worker_module.prepare_execution_input

    def prepare(state):
        prepared.append(state)
        original(state)

    async def stream(**kwargs):
        captured["timeout"] = kwargs["runnable"].timeout
        yield DigitalWorkerPauseSignal(
            remote_run_id="remote", pause_event=None, accumulated_content="",
            runnable=kwargs["runnable"],
        )

    async def hitl(**kwargs):
        captured["hitl_kwargs"] = kwargs
        yield DigitalWorkerTerminalState(status="completed")

    monkeypatch.setattr(worker_module, "prepare_execution_input", prepare)
    monkeypatch.setattr(worker_module, "stream_remote_run", stream)
    monkeypatch.setattr(worker_module, "handle_remote_hitl", hitl)
    state = {
        "real_user_id": "user", "_session_extra_data": {},
        "_digital_worker_read_timeout_seconds": 3600,
    }
    agent = AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"],
    )
    results = [item async for item in DigitalWorker(agent).arun(
        "task",
        step_id=route,
        run_session_id="session",
        user_id="user",
        session_state=state,
        timeout=explicit,
    )]
    assert prepared == [state]
    assert state["_session_extra_data"]["real_user_id"] == "user"
    expected_read = explicit.read if isinstance(explicit, httpx.Timeout) else explicit or 3600
    actual_timeout = captured["timeout"]
    actual_read = actual_timeout.read if isinstance(actual_timeout, httpx.Timeout) else actual_timeout
    assert actual_read == expected_read
    # 快照不再保存跨进程续跑字段，HITL 入口也不应再接收读超时参数。
    assert "read_timeout_seconds" not in captured["hitl_kwargs"]
    assert results[-1].status == "completed"


def test_business_callers_no_longer_prepare_worker_identity_or_timeout():
    """修改共同准备规则无需再修改两调用方；只检查实际方法而非无关业务身份。"""
    root = Path(__file__).resolve().parents[1] / "src"
    for relative, method in (
        ("tools/task_tools.py", "_run_native_agent_stream"),
        ("agents/digital_worker_proxy_agent.py", "_stream_remote_direct"),
    ):
        tree = ast.parse((root / relative).read_text("utf-8"))
        function = next(
            node for node in ast.walk(tree)
            if isinstance(node, ast.AsyncFunctionDef) and node.name == method
        )
        rendered = ast.unparse(function)
        assert "_digital_worker_read_timeout_seconds" not in rendered
        assert "build_remote_timeout_with_read_override" not in rendered
        assert "_session_extra_data" not in rendered


@pytest.mark.parametrize("broken_container", [None, "legacy-extra"])
def test_abnormal_extra_container_warns_without_overwrite(monkeypatch, broken_container):
    """扩展容器不是字典时仅告警、不崩溃，也不覆盖调用方原值。"""
    from digital_worker import request_context

    warnings = []

    def record(*args, **kwargs):
        warnings.append(args)

    monkeypatch.setattr(request_context, "log_warning", record)
    state = {"real_user_id": "user", "_session_extra_data": broken_container}
    prepare_execution_input(state)
    assert state == {"real_user_id": "user", "_session_extra_data": broken_container}
    assert len(warnings) == 1
    rendered = " ".join(str(part) for part in warnings[0])
    assert "_session_extra_data" in rendered
    assert type(broken_container).__name__ in rendered
