"""验证沙箱 opencode 适配器的 `opencode serve` 就绪判定与启动期预热。

覆盖 TCP 就绪等待、启动期预热，以及启动超时后的清理与自锁死回归。
"""

import importlib.util
import sys
import threading
from pathlib import Path

import pytest

_AGENT_DIR = Path(__file__).resolve().parents[1] / "cloudagent_sandbox/agno-agent-main"


def _load_module(name: str, filename: str):
    """按文件路径加载沙箱内模块（与 test_sandbox_sse_heartbeat 同款做法）。"""
    spec = importlib.util.spec_from_file_location(name, _AGENT_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    # 注册到 sys.modules：dataclass 解析字符串注解时会按 cls.__module__ 反查模块字典，
    # 未注册会让模块级 dataclass（适配器整类都是 dataclass）定义期解析失败。
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_opencode = _load_module("sandbox_hitl_opencode_agent", "hitl_opencode_agent.py")
_cli_warmup = _load_module("sandbox_cli_warmup", "cli_warmup.py")


class _FakeConn:
    """替代 socket.create_connection 返回值的假连接（仅作 with 用）。"""

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


class _FakeProc:
    """替代 subprocess.Popen 的假子进程，仅实现被调用到的方法。"""

    def __init__(self, *, alive: bool = True):
        self.returncode = None if alive else 127
        self.terminated = False

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated = True
        self.returncode = 0

    def wait(self, timeout=None):
        return 0

    def kill(self):
        self.terminated = True


def _new_agent(**kwargs):
    return _opencode.HITLOpencodeAgent(name="Opencode Warmup Test", **kwargs)


@pytest.fixture(autouse=True)
def _no_real_cli(monkeypatch, tmp_path):
    """禁止测试真的拉起 `opencode serve` / 真的连本地端口；日志落到 tmp。"""
    monkeypatch.setattr(_opencode.atexit, "register", lambda *args, **kwargs: None)
    monkeypatch.setattr(_opencode.socket, "create_connection", lambda *args, **kwargs: _FakeConn())
    monkeypatch.setenv(
        _opencode.HITLOpencodeAgent.SERVE_LOG_FILE_ENV, str(tmp_path / "opencode_serve.log")
    )


def test_ensure_serve_waits_until_port_accepts_connections(monkeypatch):
    """端口未监听时持续重试，连接成功后返回服务地址。"""
    agent = _new_agent()
    monkeypatch.setattr(_opencode.subprocess, "Popen", lambda *args, **kwargs: _FakeProc())
    probes = []

    def _connect(address, timeout):
        probes.append(address)
        if len(probes) < 3:
            raise ConnectionRefusedError("端口尚未监听")
        return _FakeConn()

    monkeypatch.setattr(_opencode.socket, "create_connection", _connect)

    base_url = agent._ensure_serve()

    assert base_url == agent._base_url
    assert base_url.startswith("http://127.0.0.1:")
    assert len(probes) == 3, "端口可连接前不得判定为就绪"


def test_ensure_serve_timeout_does_not_deadlock(monkeypatch):
    """serve 始终不就绪时必须有界抛出，不得在超时路径上二次获取 _serve_lock 自锁死。"""
    agent = _new_agent(serve_startup_timeout=0.3)
    proc = _FakeProc()
    monkeypatch.setattr(_opencode.subprocess, "Popen", lambda *args, **kwargs: proc)
    def _refused(*args, **kwargs):
        raise ConnectionRefusedError("端口尚未监听")

    monkeypatch.setattr(_opencode.socket, "create_connection", _refused)

    outcome: dict = {}

    def _run() -> None:
        try:
            agent._ensure_serve()
        except BaseException as exc:  # noqa: BLE001 - 测试需要捕获具体异常类型
            outcome["exc"] = exc

    worker = threading.Thread(target=_run, daemon=True)
    worker.start()
    worker.join(5)

    assert not worker.is_alive(), "超时路径自锁死：整个 AgentOS 事件循环会被永久冻住"
    assert isinstance(outcome.get("exc"), RuntimeError)
    assert proc.terminated, "超时后必须终结 serve 子进程"
    assert agent._serve_proc is None
    assert agent._serve_log_handle is None


def test_ensure_serve_detects_premature_exit(monkeypatch):
    """serve 进程提前退出时报错，并且同样不得自锁死。"""
    agent = _new_agent()
    # 首次 poll 返回 None（进入循环），随后返回非零退出码。
    exits = iter([None, 127])

    class _ExitingProc(_FakeProc):
        def poll(self):
            value = next(exits, 127)
            self.returncode = value
            return value

    monkeypatch.setattr(_opencode.subprocess, "Popen", lambda *args, **kwargs: _ExitingProc())
    # 首次连接失败，让循环进入下一轮；此时 poll() 返回退出码。
    def _refused(*args, **kwargs):
        raise ConnectionRefusedError("端口尚未监听")

    monkeypatch.setattr(_opencode.socket, "create_connection", _refused)

    with pytest.raises(RuntimeError, match="exited prematurely"):
        agent._ensure_serve()


def test_warmup_is_fail_open(monkeypatch):
    """预热失败只返回 False，绝不抛出（否则 AgentOS 起不来、员工无法上线）。"""
    agent = _new_agent()

    def _boom() -> str:
        raise RuntimeError("opencode serve 起不来")

    monkeypatch.setattr(agent, "_ensure_serve", _boom)

    assert agent.warmup() is False
    assert agent._warmup_done is False


def test_warmup_marks_ready(monkeypatch):
    """预热成功置位幂等标记。"""
    agent = _new_agent()
    monkeypatch.setattr(agent, "_ensure_serve", lambda: "http://127.0.0.1:9999")

    assert agent.warmup() is True
    assert agent._warmup_done is True


def test_second_warmup_reuses_live_serve_process(monkeypatch):
    """进程存活时重复预热不得再拉起第二个 serve、也不重复等待端口。"""
    agent = _new_agent()
    spawned = []
    monkeypatch.setattr(
        _opencode.subprocess, "Popen", lambda *args, **kwargs: spawned.append(1) or _FakeProc()
    )
    probes = []
    monkeypatch.setattr(
        _opencode.socket, "create_connection",
        lambda *args, **kwargs: probes.append(1) or _FakeConn(),
    )

    assert agent.warmup() is True
    assert agent.warmup() is True

    assert len(spawned) == 1
    assert len(probes) == 1


def test_serve_output_is_captured_and_handle_released(monkeypatch, tmp_path):
    """serve 子进程输出落盘而非丢弃；终结时关闭句柄。"""
    log_path = tmp_path / "serve.log"
    monkeypatch.setenv(_opencode.HITLOpencodeAgent.SERVE_LOG_FILE_ENV, str(log_path))
    agent = _new_agent()
    popen_kwargs: dict = {}

    def _popen(*args, **kwargs):
        popen_kwargs.update(kwargs)
        return _FakeProc()

    monkeypatch.setattr(_opencode.subprocess, "Popen", _popen)

    agent._ensure_serve()

    assert popen_kwargs["stdout"] is not _opencode.subprocess.DEVNULL
    assert popen_kwargs["stderr"] == _opencode.subprocess.STDOUT
    assert Path(popen_kwargs["stdout"].name) == log_path
    handle = agent._serve_log_handle
    assert handle is not None

    agent._terminate_serve()

    assert handle.closed
    assert agent._serve_log_handle is None
    assert agent._base_url is None


def test_missing_opencode_binary_releases_log_handle(monkeypatch):
    """`opencode` 不在 PATH 时报错清晰，且不残留日志句柄。"""
    agent = _new_agent()

    def _popen(*args, **kwargs):
        raise FileNotFoundError("opencode")

    monkeypatch.setattr(_opencode.subprocess, "Popen", _popen)

    with pytest.raises(RuntimeError, match="not found on PATH"):
        agent._ensure_serve()
    assert agent._serve_log_handle is None


@pytest.mark.asyncio
async def test_warmup_lifespan_runs_before_ready_and_fails_open():
    """预热必须在 lifespan 让出（即 uvicorn 绑定端口）之前完成，且失败不阻断启动。"""
    calls: list = []
    lifespan = _cli_warmup.build_warmup_lifespan(lambda: calls.append("warmup"))

    async with lifespan(None):
        assert calls == ["warmup"], "预热未在端口绑定前完成，就绪判定仍会早于 CLI 就绪"

    def _boom():
        raise RuntimeError("cli 缺失")

    async with _cli_warmup.build_warmup_lifespan(_boom)(None):
        pass


@pytest.mark.asyncio
async def test_warmup_lifespan_does_not_block_event_loop(monkeypatch):
    """预热在工作线程执行，不占住启动期事件循环。"""
    agent = _new_agent()
    thread_ids: list = []
    monkeypatch.setattr(
        agent,
        "_ensure_serve",
        lambda: thread_ids.append(threading.get_ident()) or "http://127.0.0.1:1",
    )

    async with _cli_warmup.build_warmup_lifespan(agent.warmup)(None):
        pass

    assert thread_ids
    assert thread_ids[0] != threading.get_ident()


def test_opencode_agent_entry_wires_warmup_lifespan():
    """入口模块在单测环境无法导入（会构建真实 AgentOS + SqliteDb），故按源码断言接线。"""
    source = (_AGENT_DIR / "opencode_agent.py").read_text(encoding="utf-8")
    assert "build_warmup_lifespan(agent.warmup)" in source
    assert "lifespan=lifespan" in source
