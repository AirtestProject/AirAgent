# coding=utf-8
"""``get_async_job_result`` 工具测试。

覆盖规格 ``async-job-result-query-tool`` 的六组需求：项目组解析与前置拦截、返回文本契约
（终态 / 非终态 / 未知状态）、超长结果落盘与截断、沙箱不可用时的降级、只读旁路，以及
主 Agent 的挂载位置。

不依赖真沙箱、不依赖真网络：平台客户端与 ``AsyncSandboxSession.for_run_context`` 都被替换
成记录型替身，因此每个用例断言的都是"工具做了什么决定"，而不是外部系统的行为。
"""

from __future__ import annotations

import asyncio
import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

# 导入 sandbox 包会触发沙箱连接配置的导入期校验，故先兜底环境变量（仓库既有约定）
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import httpx  # noqa: E402
import pytest  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.exc import SQLAlchemyError  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

import tools.async_job_tools as async_job_tools  # noqa: E402
from agent_mailbox import store as mailbox_store  # noqa: E402
from agent_mailbox.schema import EnvelopeType, MailboxEnvelope  # noqa: E402
from webapi.models.async_jobs import AsyncJobResultResponse  # noqa: E402
from sandbox.sandbox_session import AsyncSandboxSession  # noqa: E402
from tools.async_job_tools import (  # noqa: E402
    _RESULT_TRUNCATE_THRESHOLD,
    AsyncJobTools,
)

JOB_ID = "3f2b8c1e-9a4d-4e7f-b3c2-1d5e6f7a8b9c"
SESSION_ID = "conv-8f2c41d9"
EXPECTED_PATH = f"/workspace/.tmp/job-result-{JOB_ID}.txt"


# ---------------------------------------------------------------------------
# 替身
# ---------------------------------------------------------------------------


class _Ctx:
    """替身运行上下文，提供会话标识和状态。"""

    def __init__(self, session_state: dict, session_id: str | None) -> None:
        self.session_state = session_state
        self.session_id = session_id


def _ctx(
    *,
    project: str | None = "top",
    sandbox_id: str | None = "sb-1",
    session_id: str | None = SESSION_ID,
) -> _Ctx:
    """构造一份会话状态；``project`` / ``sandbox_id`` 为 None 表示该键缺失。"""
    state: dict = {}
    if project is not None:
        state["_project"] = project
    if sandbox_id is not None:
        state["_session_extra_data"] = {"sandbox_id": sandbox_id}
    return _Ctx(state, session_id)


def _registration(
    job_id: str, session_id: str = SESSION_ID
) -> MailboxEnvelope:
    """构造平台投递到指定会话的注册通知。"""
    return MailboxEnvelope(
        message_id=f"job:{job_id}:registered",
        envelope_type=EnvelopeType.message,
        session_id=session_id,
        content="已注册异步任务",
        payload={"job_id": job_id},
    )


class _FakeJobs:
    """替身异步任务资源：记录调用，按预设返回或抛错。"""

    def __init__(self, result=None, error: Exception | None = None) -> None:
        self._result = result
        self._error = error
        self.calls: list[tuple[str, str]] = []

    async def get_async_job_result(self, job_id: str, group_name: str):
        self.calls.append((job_id, group_name))
        if self._error is not None:
            raise self._error
        return self._result


class _FakeClient:
    def __init__(self, jobs: _FakeJobs) -> None:
        self.async_jobs = jobs


class _SandboxHarness:
    """安装平台客户端与沙箱替身，并暴露双方的记录。"""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.jobs = _FakeJobs()
        self.client_constructions = 0
        self.session = _FakeSandboxSession()
        self._monkeypatch = monkeypatch

    def install(
        self,
        result: AsyncJobResultResponse | None = None,
        error: Exception | None = None,
        *,
        session_error: Exception | None = None,
        mkdir_exit_code: int = 0,
        write_error: Exception | None = None,
    ) -> None:
        self.jobs = _FakeJobs(result, error)
        jobs = self.jobs

        def _factory():
            self.client_constructions += 1
            return _FakeClient(jobs)

        self._monkeypatch.setattr(
            "webapi.provider.get_default_webapi_client", _factory
        )

        self.session = _FakeSandboxSession(
            mkdir_exit_code=mkdir_exit_code, write_error=write_error
        )
        session = self.session

        async def _for_run_context(run_context, config_key=None):
            if session_error is not None:
                raise session_error
            return session

        self._monkeypatch.setattr(AsyncSandboxSession, "for_run_context", _for_run_context)


class _FakeExecution:
    def __init__(self, exit_code: int) -> None:
        self.exit_code = exit_code


class _FakeCommands:
    def __init__(self, owner: "_FakeSandboxSession") -> None:
        self._owner = owner

    async def run(self, command: str):
        self._owner.commands_run.append(command)
        return _FakeExecution(self._owner.mkdir_exit_code)


class _FakeFiles:
    def __init__(self, owner: "_FakeSandboxSession") -> None:
        self._owner = owner

    async def write_file(self, path: str, data: str, **kwargs) -> None:
        if self._owner.write_error is not None:
            raise self._owner.write_error
        self._owner.written[path] = data


class _FakeSandboxSession:
    """替身异步沙箱会话：记录 mkdir 命令与写入的文件内容。"""

    def __init__(self, *, mkdir_exit_code: int = 0, write_error=None) -> None:
        self.mkdir_exit_code = mkdir_exit_code
        self.write_error = write_error
        self.commands_run: list[str] = []
        self.written: dict[str, str] = {}
        self.commands = _FakeCommands(self)
        self.files = _FakeFiles(self)

    async def __aenter__(self) -> "_FakeSandboxSession":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        return False


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch):
    from sandbox_testkit import install_sandbox_configs

    install_sandbox_configs(monkeypatch)
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    assert mailbox_store.configure_engine(engine)
    try:
        asyncio.run(mailbox_store.enqueue(_registration(JOB_ID)))
        yield _SandboxHarness(monkeypatch)
    finally:
        mailbox_store.configure_engine(None)
        engine.dispose()


def _result(
    *,
    status: str,
    content: str = "",
    artifacts: list[str] | None = None,
    version: int | None = None,
) -> AsyncJobResultResponse:
    return AsyncJobResultResponse(
        job_id=JOB_ID,
        session_id="conv-8f2c41d9",
        status=status,
        result_content=content,
        result_artifacts=artifacts,
        result_version=version,
    )


def _call(toolkit: AsyncJobTools, job_id: str, ctx: _Ctx) -> str:
    return asyncio.run(toolkit.get_async_job_result(job_id, ctx))


# ---------------------------------------------------------------------------
# 5.1 项目组解析与前置拦截
# ---------------------------------------------------------------------------


def test_project_from_session_state(harness: _SandboxHarness) -> None:
    """项目组从会话状态推导并传给平台，不由 LLM 传参。"""
    harness.install(_result(status="running"))
    _call(AsyncJobTools(), JOB_ID, _ctx(project="top"))
    assert harness.jobs.calls == [(JOB_ID, "top")]


@pytest.mark.parametrize("project", [None, "", "   "])
def test_missing_project_blocks_before_request(
    harness: _SandboxHarness, project
) -> None:
    """项目组缺失/空白 → 前置拦截，且**不发起任何平台调用**。"""
    harness.install(_result(status="running"))
    text = _call(AsyncJobTools(), JOB_ID, _ctx(project=project))
    assert "无法从当前会话获取所属项目组" in text
    assert "任务状态未查询" in text
    assert harness.jobs.calls == []
    assert harness.client_constructions == 0


def test_blank_job_id_is_rejected(harness: _SandboxHarness) -> None:
    """空 job_id 前置拦截，不发请求。"""
    harness.install(_result(status="running"))
    text = _call(AsyncJobTools(), "   ", _ctx())
    assert "未提供有效的 job_id" in text
    assert harness.jobs.calls == []


@pytest.mark.parametrize("session_id", [None, "", "   "])
def test_missing_session_blocks_request(harness: _SandboxHarness, session_id) -> None:
    """缺少会话标识时不能绕过归属检查。"""
    harness.install()
    text = _call(AsyncJobTools(), JOB_ID, _ctx(session_id=session_id))
    assert "无法获取当前会话标识" in text
    assert harness.client_constructions == 0


def test_session_without_registered_jobs_blocks_request(
    harness: _SandboxHarness,
) -> None:
    """其他会话的注册记录不能使当前会话获得查询资格。"""
    harness.install()
    text = _call(AsyncJobTools(), JOB_ID, _ctx(session_id="empty-session"))
    assert "当前会话没有关联的异步任务" in text
    assert "不应调用" in text
    assert harness.client_constructions == 0


@pytest.mark.parametrize("job_id", ["remote-run-1", "other-session-job"])
def test_unrelated_job_blocks_request(harness: _SandboxHarness, job_id: str) -> None:
    """会话已有任务时，远程运行标识和其他会话的任务仍然被拒绝。"""
    asyncio.run(
        mailbox_store.enqueue(_registration("other-session-job", "other-session"))
    )
    harness.install()
    text = _call(AsyncJobTools(), job_id, _ctx())
    assert "不属于当前会话" in text
    assert harness.client_constructions == 0


@pytest.mark.parametrize("suffix", ["", ":loop"])
def test_registered_jobs_survive_runs_and_consumption(
    harness: _SandboxHarness, suffix: str
) -> None:
    """前轮已处理和本轮新注册的任务均可查询，兼容直连与编排会话标识。"""

    async def _prepare():
        await mailbox_store.claim(session_id=SESSION_ID, run_id="previous-run")
        await mailbox_store.mark_processed(
            message_ids=[f"job:{JOB_ID}:registered"], run_id="previous-run"
        )
        await mailbox_store.enqueue(_registration("new-job"))

    asyncio.run(_prepare())
    harness.install(_result(status="running"))
    toolkit = AsyncJobTools()
    context = _ctx(session_id=f"{SESSION_ID}{suffix}")
    _call(toolkit, JOB_ID, context)
    _call(toolkit, "new-job", context)
    assert harness.jobs.calls == [(JOB_ID, "top"), ("new-job", "top")]
    assert asyncio.run(mailbox_store.session_stats(SESSION_ID)).pending == 1


def test_registration_arriving_after_first_call_is_visible(
    harness: _SandboxHarness,
) -> None:
    """同轮运行中刚入库的注册通知立即生效，不依赖模型消费或缓存刷新。"""
    harness.install(_result(status="running"))
    toolkit = AsyncJobTools()
    context = _ctx(session_id="new-session")
    assert "没有关联的异步任务" in _call(toolkit, "late-job", context)
    asyncio.run(mailbox_store.enqueue(_registration("late-job", "new-session")))
    _call(toolkit, "late-job", context)
    assert harness.jobs.calls == [("late-job", "top")]


@pytest.mark.parametrize(
    "error",
    [mailbox_store.MailboxUnavailableError("disabled"), SQLAlchemyError("db down")],
)
def test_registration_lookup_failure_blocks_request_without_claiming_no_jobs(
    harness: _SandboxHarness, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """无法读取登记记录时停止查询，不误报会话没有任务。"""

    async def _fail(session_id):
        raise error

    monkeypatch.setattr(mailbox_store, "registered_job_ids", _fail)
    harness.install()
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "无法核实任务归属" in text
    assert "没有关联的异步任务" not in text
    assert harness.client_constructions == 0


# ---------------------------------------------------------------------------
# 5.2 / 5.8 非终态与未知状态
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["registered", "running"])
def test_non_terminal_reports_no_result(
    harness: _SandboxHarness, status: str
) -> None:
    """非终态：明确"仍在执行/没有结果可读"，不产出结果段、不落盘。"""
    harness.install(_result(status=status, content=""))
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert f"当前状态：{status}" in text
    assert "仍在执行" in text
    assert "当前没有结果可读" in text
    # 不能出现"结果段"或"已落盘"这类会被读成有结果的表述
    assert "执行结果：" not in text
    assert "已写入沙箱文件" not in text
    assert harness.session.written == {}
    assert harness.session.commands_run == []


def test_unknown_status_is_not_treated_as_success(harness: _SandboxHarness) -> None:
    """未知状态原样回显，且空内容不被当作成功结果。"""
    harness.install(_result(status="paused", content=""))
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "paused" in text
    assert "未被识别为成功终态" in text
    assert "不能认为任务已成功完成" in text
    assert "执行结果：" not in text
    assert harness.session.written == {}


def test_unknown_status_with_content_is_marked_advisory(
    harness: _SandboxHarness,
) -> None:
    """未知状态带回正文时呈现但标注"不代表任务成功"。"""
    harness.install(_result(status="failed", content="第 3 步失败"))
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "failed" in text
    assert "仅供参考，不代表任务成功" in text
    assert "第 3 步失败" in text


# ---------------------------------------------------------------------------
# 5.3 / 5.4 成功终态：短结果直返、超长结果落盘
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "length", [0, 1, _RESULT_TRUNCATE_THRESHOLD - 1, _RESULT_TRUNCATE_THRESHOLD]
)
def test_short_result_is_returned_whole(
    harness: _SandboxHarness, length: int
) -> None:
    """长度 ≤ 5000（含恰好 5000 的边界）→ 完整返回、不创建文件。"""
    content = "A" * length
    harness.install(_result(status="succeeded", content=content))
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "执行结果：" in text
    assert content in text
    assert "结果已截断" not in text
    assert harness.session.written == {}
    assert harness.session.commands_run == []


def test_long_result_is_persisted_and_truncated(
    harness: _SandboxHarness,
) -> None:
    """长度 > 5000 → 全文落盘，返回截断片段 + 路径 + 沙箱读文件提示。"""
    content = "B" * (_RESULT_TRUNCATE_THRESHOLD + 1234)
    harness.install(_result(status="succeeded", content=content))
    text = _call(AsyncJobTools(), JOB_ID, _ctx())

    # 落盘的是**全文**，不是截断内容
    assert list(harness.session.written) == [EXPECTED_PATH]
    assert harness.session.written[EXPECTED_PATH] == content
    # 目录用 mkdir -p 创建（不用 files.create_directories）
    assert harness.session.commands_run == ['mkdir -p -- "/workspace/.tmp"']
    # 返回文本：截断片段 + 路径 + 读文件提示
    assert content[:_RESULT_TRUNCATE_THRESHOLD] in text
    assert content not in text
    assert "结果已截断" in text
    assert EXPECTED_PATH in text
    assert "sandbox_read" in text


def test_other_response_fields_are_not_returned(harness: _SandboxHarness) -> None:
    """返回文本只含状态与执行结果：会话标识、结果版本、产物引用都不返回。"""
    harness.install(
        _result(
            status="succeeded",
            content="任务完成：回归用例 42/42 通过",
            artifacts=["https://example.com/report.html"],
            version=1,
        )
    )
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "任务完成：回归用例 42/42 通过" in text
    # 平台响应里的其余字段一律不进入模型可见文本
    assert "conv-8f2c41d9" not in text
    assert "所属会话" not in text
    assert "结果版本" not in text
    assert "https://example.com/report.html" not in text
    assert "结果产物" not in text


# ---------------------------------------------------------------------------
# 5.5 沙箱不可用 / 写入失败的降级
# ---------------------------------------------------------------------------


def test_no_sandbox_degrades_without_path(harness: _SandboxHarness) -> None:
    """会话无沙箱 → 仍返回截断结果，说明未落盘，且**不含任何文件路径**。"""
    content = "C" * (_RESULT_TRUNCATE_THRESHOLD + 10)
    harness.install(_result(status="succeeded", content=content))
    text = _call(AsyncJobTools(), JOB_ID, _ctx(sandbox_id=None))

    assert content[:_RESULT_TRUNCATE_THRESHOLD] in text
    assert "未能写入沙箱" in text
    assert "无法读取完整内容" in text
    assert "/workspace/.tmp" not in text
    assert "sandbox_read" not in text
    assert harness.session.written == {}


def test_sandbox_connect_failure_degrades(harness: _SandboxHarness) -> None:
    """沙箱连接抛异常 → 降级返回，工具不抛异常。"""
    content = "D" * (_RESULT_TRUNCATE_THRESHOLD + 10)
    harness.install(
        _result(status="succeeded", content=content),
        session_error=RuntimeError("connect refused"),
    )
    text = _call(AsyncJobTools(), JOB_ID, _ctx())

    assert content[:_RESULT_TRUNCATE_THRESHOLD] in text
    assert "未能写入沙箱" in text
    assert "/workspace/.tmp" not in text


def test_sandbox_write_failure_degrades(harness: _SandboxHarness) -> None:
    """写文件抛异常 → 降级返回，工具不抛异常。"""
    content = "E" * (_RESULT_TRUNCATE_THRESHOLD + 10)
    harness.install(
        _result(status="succeeded", content=content),
        write_error=OSError("disk full"),
    )
    text = _call(AsyncJobTools(), JOB_ID, _ctx())

    assert content[:_RESULT_TRUNCATE_THRESHOLD] in text
    assert "未能写入沙箱" in text
    assert "disk full" in text
    assert "/workspace/.tmp" not in text
    assert harness.session.written == {}


def test_sandbox_mkdir_failure_degrades(harness: _SandboxHarness) -> None:
    """mkdir 返回非 0 → 视为落盘失败，不再写文件。"""
    content = "F" * (_RESULT_TRUNCATE_THRESHOLD + 10)
    harness.install(
        _result(status="succeeded", content=content), mkdir_exit_code=1
    )
    text = _call(AsyncJobTools(), JOB_ID, _ctx())

    assert "未能写入沙箱" in text
    assert harness.session.written == {}


# ---------------------------------------------------------------------------
# 5.6 平台异常
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("connection reset"),
        ValueError("响应不是合法 JSON"),
    ],
)
def test_platform_failure_is_reported_honestly(
    harness: _SandboxHarness, error: Exception
) -> None:
    """平台调用异常 → 明确说明查询失败、状态未获取到，不谎报成功。"""
    harness.install(error=error)
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "[查询异步任务失败]" in text
    assert "任务状态未获取到" in text
    assert "请勿据此判断任务已完成" in text
    assert str(error) not in text
    assert text.strip() != ""


@pytest.mark.parametrize(
    ("status_code", "expected"),
    [
        (404, "平台未找到该异步任务"),
        (401, "平台未允许访问"),
        (403, "平台未允许访问"),
        (500, "平台查询请求未成功"),
    ],
)
def test_http_failure_is_translated(
    harness: _SandboxHarness,
    status_code: int,
    expected: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HTTP 错误转换为具体说明，404 不记为接口异常，不暴露请求原文。"""
    request = httpx.Request("GET", "https://private-platform.test/result")
    response = httpx.Response(status_code, request=request)
    error = httpx.HTTPStatusError(
        "private error detail", request=request, response=response
    )
    warnings = []
    monkeypatch.setattr(
        async_job_tools, "log_warning", lambda *args: warnings.append(args)
    )
    harness.install(error=error)
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert expected in text
    assert f"HTTP {status_code}" in text
    assert "private" not in text
    assert "数字员工不稳定" in text
    if status_code == 404:
        assert warnings == []


@pytest.mark.parametrize("error_type", [httpx.ReadTimeout, httpx.ConnectError])
def test_network_failure_is_translated(harness: _SandboxHarness, error_type) -> None:
    """连接失败或超时不暴露底层异常文本，也不推断任务终态。"""
    harness.install(error=error_type("private connection detail"))
    text = _call(AsyncJobTools(), JOB_ID, _ctx())
    assert "无法连接平台或查询请求超时" in text
    assert "任务状态未获取到" in text
    assert "private" not in text


# ---------------------------------------------------------------------------
# 5.7 job_id 路径清洗
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "job_id",
    ["../../../etc/passwd", "a/b/c", "..", ".", "job\u0000id", "任务-1"],
)
def test_job_id_is_sanitized_in_result_path(
    harness: _SandboxHarness, job_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """含路径分隔符/穿越片段的 job_id 被清洗，落盘路径不越出临时目录。"""

    async def _registered_ids(session_id):
        return {job_id}

    monkeypatch.setattr(mailbox_store, "registered_job_ids", _registered_ids)
    content = "G" * (_RESULT_TRUNCATE_THRESHOLD + 5)
    harness.install(_result(status="succeeded", content=content))
    _call(AsyncJobTools(), job_id, _ctx())

    assert len(harness.session.written) == 1
    path = next(iter(harness.session.written))
    assert path.startswith("/workspace/.tmp/job-result-")
    assert path.endswith(".txt")
    assert ".." not in path.split("/")[-1].replace("job-result-", "", 1).rstrip(".txt")
    # 除固定前缀外不得出现额外路径层级
    assert path.count("/") == 3
    # 查询本身仍用原始 job_id（清洗只作用于文件名）
    assert harness.jobs.calls == [(job_id, "top")]


# ---------------------------------------------------------------------------
# 5.9 挂载位置
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def main_agent():
    """构造一次主 Agent 实例（沙箱环境变量已在导入期兜底）。"""
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    return LoopOrchestrationAgent(db=None, id="main-agent")


def _toolkit_index(tools, name: str) -> int:
    for index, tool in enumerate(tools):
        if getattr(tool, "name", None) == name:
            return index
    raise AssertionError(f"工具集 {name} 未挂载：{[getattr(t, 'name', None) for t in tools]}")


def test_toolkit_is_mounted_before_removable_tools(main_agent) -> None:
    """工具集挂载在移除型能力工具之前（否则关闭能力时会被尾部截断一并移除）。"""
    tools = main_agent.tools
    async_jobs_index = _toolkit_index(tools, "async_job_tools")
    control_flow_index = _toolkit_index(tools, "user_control_flow_tools")
    feedback_index = _toolkit_index(tools, "user_feedback_tools")
    assert async_jobs_index < control_flow_index
    assert async_jobs_index < feedback_index


def test_tool_is_registered_as_async(main_agent) -> None:
    """主 Agent 的工具集中存在该异步工具，且业务参数只有 job_id。"""
    toolkit = main_agent.tools[_toolkit_index(main_agent.tools, "async_job_tools")]
    functions = toolkit.get_async_functions()
    assert "get_async_job_result" in functions
    function = functions["get_async_job_result"]
    function.process_entrypoint()
    properties = function.parameters.get("properties", {})
    assert "job_id" in properties
    # group_name 由系统填入：不得出现在暴露给 LLM 的参数里
    assert "group_name" not in properties


def test_model_visible_text_omits_system_injected_params() -> None:
    """进入模型上下文的两处文本都只描述模型可见的入参。

    ``group_name`` 由会话状态推导、``run_context`` 由 agno 注入，两者都不在暴露给模型的参数
    schema 里。写进提示词只会白占主 Agent 的上下文预算，并诱导模型去传一个不存在的参数。
    模型能看到的两处文本是：工具集 ``instructions``，以及 agno 从 docstring 抽取的
    ``description``（只取 short + long description，``Args:`` 段不参与）。
    """
    toolkit = AsyncJobTools()
    function = toolkit.get_async_functions()["get_async_job_result"]
    function.process_entrypoint()

    instructions = async_job_tools._ASYNC_JOB_INSTRUCTIONS  # noqa: SLF001 - 契约文本即被测对象
    for text in (instructions, function.description or ""):
        assert "group_name" not in text, text
        assert "run_context" not in text, text
        assert "平台" in text
        assert "正常执行结果" in text
        assert "remote_run_id" in text
        assert "没有平台" in text
        assert "派发返回" not in text
    assert "job_id" in instructions
    # 参数 schema 里只有 job_id（系统注入的参数不出现）
    assert "job_id" in (function.parameters.get("properties") or {})


def test_hitl_capability_disabled_keeps_the_tool(main_agent) -> None:
    """关闭 hitl（移除型能力，按列表尾部整块截断）后该工具仍在列表中。

    直接调 ``_apply_capability_tools`` 而不是伪造会话态：截断发生在这里，只有走这条
    路径才能真正验证"新增工具没被放在会被截断的尾部"。
    """
    full_names = [getattr(tool, "name", None) for tool in main_agent.tools]
    assert "async_job_tools" in full_names

    main_agent._apply_capability_tools({"hitl": False, "multimodal": True})  # noqa: SLF001

    names = [getattr(tool, "name", None) for tool in main_agent.tools]
    assert "user_control_flow_tools" not in names, "hitl 关闭后该工具集应被移除"
    assert "async_job_tools" in names, "新增工具被放到了被截断的尾部"
    # 先复原，避免影响同一 module 作用域内的其它用例
    main_agent._apply_capability_tools({"hitl": True, "multimodal": True})  # noqa: SLF001
    assert [getattr(tool, "name", None) for tool in main_agent.tools] == full_names
