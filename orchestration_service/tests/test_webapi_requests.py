# coding=utf-8
"""``webapi`` 的端点请求形状回归。

为什么需要：拆分把 18 个端点从单文件搬到资源类后，**13/18 个方法在既有测试里没有任何
执行覆盖**（调用方测试一律 mock 掉客户端，只覆盖调用方契约）。这意味着"转发接错资源
方法""端点路径写错""请求体形态退化（如把 dict 换成 JSON 字符串）"都不会有用例变红。
本用例在**唯一出网缝**（``WebPlatformTransport.request``）上把每个端点的
（方法, 路径, 查询参数, 请求体/表单, 鉴权）钉住。

另外两条不变量：
- 所有出网都必须经过传输缝——打桩后把 ``httpx.AsyncClient`` 换成会爆炸的替身，
  任何端点若绕过传输层直连 httpx 都会立刻失败；
- 直链下载走同一个缝（``absolute=True`` / ``auth=False``），因此只打桩 ``request``
  就能覆盖下载路径。
"""

from __future__ import annotations

import asyncio
import json
import tempfile
from contextlib import asynccontextmanager
from typing import Any, Callable, NamedTuple

import httpx
import pytest

from webapi import WebApiClient
from webapi.models.automated_tasks import AutomatedTaskCreateRequest
from webapi.transport import WebPlatformTransport
from schema.task import TaskStatusDetail

RECORDED: list[dict[str, Any]] = []
_SESSION = "sess-1"
_FILE_URL = "https://file.test/a.bin"
_SKILL_NAME = "demo"

class _Response:
    def __init__(self, payload: Any, content: bytes = b"", status_code: int = 200) -> None:
        self._payload = payload
        self.content = content
        self.status_code = status_code

    def raise_for_status(self) -> None:
        return None

    def json(self) -> Any:
        return self._payload


def _payload_for(url: str) -> Any:
    """按端点给出能被模型校验通过的假响应。"""
    path = url.split("?")[0]
    if path.endswith("/agent/chat-session/skills"):
        return []
    if path.endswith("/api/skills/batch-detail"):
        return {"total": 0, "items": []}
    if path.endswith(("/agent/chat-session/bm_docsets", "/agent/chat-session/bm_chat")):
        return []
    if path.endswith("/agent/session/data"):
        return {
            "session_id": _SESSION,
            "skills": [],
            "bm_docsets": [],
            "attachments": [],
        }
    if path.endswith("/agent/orchestration/digital-worker"):
        return []
    if path.endswith("/api/model-pricing"):
        return []
    if path.endswith("/agent/s3-browser/download"):
        return {
            "files": [
                {"path": "p", "url": _FILE_URL, "size": 3, "filename": "a.bin"}
            ],
            "total_count": 1,
            "total_size": 3,
        }
    if path.endswith("/agent/automated-tasks-api"):
        return {"id": 7}
    if path.endswith("/agent/context-messages/consume"):
        return []  # 无待处理干预：合法的空数组（形状不符会由资源层告警）
    return {}


@asynccontextmanager
async def recording_request(
    self: WebPlatformTransport,
    url: str,
    method: str = "GET",
    params: Any = None,
    jsondata: Any = None,
    formdata: Any = None,
    files: Any = None,
    auth_token: str | None = None,
    *,
    absolute: bool = False,
    auth: bool = True,
    retry: bool | None = None,
    timeout: Any = None,
    expected_statuses: Any = None,
):
    """替身传输缝：记录调用并返回可解析的假响应。

    ``retry`` 一并记录：写端点是否"显式声明幂等"是重试引入后可回滚性的一部分（声明幂等
    的端点会被重放，未声明的不会），因此必须在端点形状回归里钉住。
    ``timeout`` 记录端点自带的超时预算（None 表示沿用传输层统一配置）。
    ``expected_statuses`` 同样记录：它决定"预期状态码"是否被排除在失败日志之外。
    """
    RECORDED.append(
        {
            "method": method,
            "url": url,
            "params": params,
            "json": jsondata,
            "data": formdata,
            "files": _files_repr(files),
            "auth_token": auth_token,
            "absolute": absolute,
            "auth": auth,
            "retry": retry,
            "timeout": timeout,
            "expected_statuses": expected_statuses,
        }
    )
    content = b"bin" if absolute else b""
    yield _Response(_payload_for(url), content=content)


def _files_repr(files: Any) -> Any:
    if not files:
        return None
    out = {}
    for key, value in files.items():
        name, handle = value[0], value[1]
        out[key] = (name, handle.read() if hasattr(handle, "read") else handle)
    return out


class Expect(NamedTuple):
    """对单次出网调用的期望（body/data 支持子集断言，避免与 DTO 字段耦合）。

    ``retry`` 是调用方传给传输层的幂等声明：None 表示未显式声明（GET/HEAD 按幂等自动
    重试，其余方法不重试），True/False 表示端点自己声明了可不可重放。
    ``timeout`` 是端点自己收紧的超时预算：None 表示沿用传输层统一配置。
    """

    url: str
    method: str = "GET"
    params: Any = None
    body_subset: dict | None = None
    data_subset: dict | None = None
    files: Any = None
    absolute: bool = False
    auth: bool = True
    auth_token: str | None = None
    retry: bool | None = None
    # 端点显式声明的单次尝试超时预算；None 表示沿用传输层统一配置
    timeout: Any = None
    # 调用方声明的"预期结果"状态码：命中时不记失败日志
    expected_statuses: Any = None


class Case(NamedTuple):
    case_id: str
    resource_call: Callable[[WebApiClient], Any]
    expected: list[Expect]


class _Sandbox:
    """记录沙箱内命令的替身（``install_into_sandbox`` 不走 HTTP）。"""

    def __init__(self) -> None:
        self.commands = self
        self.ran: list[str] = []

    async def run(self, command: str) -> None:
        self.ran.append(command)


def _automated_task() -> AutomatedTaskCreateRequest:
    return AutomatedTaskCreateRequest(
        name="n", prompt="p", group_name="g", source_session_id=_SESSION
    )


def _activity() -> TaskStatusDetail:
    return TaskStatusDetail(running_agents=[], agents=[])


SANDBOX_A = _Sandbox()
_SKILLS_INFO = [{"skill_id": "s1", "skill_name": _SKILL_NAME, "url": "https://f/x.zip"}]

CASES: list[Case] = [
    Case(
        "query_skills",
        lambda c: c.skills.query_skills(["s1"]),
        [Expect("/api/skills/batch-detail", "POST", body_subset={"skills_id": ["s1"]}, retry=True)],
    ),
    Case(
        "query_knowledge_bases",
        lambda c: c.knowledge.query_knowledge_bases(_SESSION),
        [Expect(f"/agent/chat-session/bm_docsets?session_id={_SESSION}")],
    ),
    Case(
        "query_knowledges",
        lambda c: c.knowledge.query_knowledges(_SESSION, ["d-1"], "q"),
        [
            Expect(
                "/agent/chat-session/bm_chat",
                "POST",
                body_subset={
                    "session_id": _SESSION,
                    "input": "q",
                    "docset_id": ["d-1"],
                },
                retry=True,
            )
        ],
    ),
    Case(
        "get_session_extra_data",
        lambda c: c.session.get_session_extra_data(_SESSION),
        [Expect(f"/agent/session/data?session_id={_SESSION}")],
    ),
    Case(
        "save_session_title",
        lambda c: c.session.save_session_title(_SESSION, "t"),
        [
            Expect(
                "/agent/chat-session/title",
                "POST",
                body_subset={"session_id": _SESSION, "title": "t"},
                retry=True,
                # 403 表示标题已被第三方指定：预期结果，不进失败日志
                expected_statuses=frozenset({403}),
            )
        ],
    ),
    Case(
        "create_session",
        lambda c: c.session.create_session("g", "m", ["a"], "tok", "webhook"),
        [
            Expect(
                "/agent/trigger",
                "POST",
                data_subset={
                    "group_name": "g",
                    "message": "m",
                    "digital_workers": json.dumps(["a"]),
                    "trigger": "webhook",
                },
                auth_token="tok",
                # 非幂等：读超时后重放会重复建会话并重复起 run
                retry=False,
            )
        ],
    ),
    Case(
        "session_notify_new_run",
        lambda c: c.session.notify_new_run(_SESSION, "run-9"),
        [
            Expect(
                "/agent/session/new-run",
                "POST",
                body_subset={"session_id": _SESSION, "run_id": "run-9"},
                # retry=True：显式声明幂等——同一 (session_id, run_id) 的重复通知表达同一
                # 事实，重放不产生新的业务含义；丢一次通知平台就不知道这一轮在跑
                retry=True,
            )
        ],
    ),
    Case(
        "get_raw_digital_worker_records",
        lambda c: c.workers.get_raw_digital_worker_records(),
        [Expect("/agent/orchestration/digital-worker")],
    ),
    Case(
        "get_all_online_agents",
        lambda c: c.workers.get_all_online_agents(),
        [Expect("/agent/orchestration/digital-worker")],
    ),
    Case(
        "skill_digital_worker_create_callback",
        lambda c: c.workers.skill_digital_worker_create_callback("w", "success", "u", "sb"),
        [
            Expect(
                "/agent/skill-digital-worker/callback",
                "POST",
                body_subset={
                    "digital_worker_id": "w",
                    "status": "success",
                    "agent_url": "u",
                    "sandbox_id": "sb",
                    "reason": "",
                },
                retry=True,
            )
        ],
    ),
    Case(
        "save_task_activity",
        lambda c: c.activity.save_task_activity(_SESSION, "error", _activity(), "why", timestamp=7),
        [
            Expect(
                "/agent/chat-session/activity",
                "POST",
                body_subset={
                    "session_id": _SESSION,
                    # 后端用 failed 标记失败：error 必须被映射
                    "status": "failed",
                    "reason": "why",
                    "timestamp": 7,
                },
                # retry=False：调用方（workflow.task_activity）自带 3 次重试，传输层不叠加
                retry=False,
            )
        ],
    ),
    Case(
        "create_automated_task",
        lambda c: c.automated_tasks.create_automated_task(_automated_task()),
        [
            Expect(
                "/agent/automated-tasks-api",
                "POST",
                body_subset={
                    "name": "n",
                    "prompt": "p",
                    "group_name": "g",
                    "source_session_id": _SESSION,
                    "model": "auto",
                    "scope": "private",
                },
                # 非幂等：读超时后重放会重复创建定时任务
                retry=False,
            )
        ],
    ),
    Case(
        "consume_context_messages",
        lambda c: c.context_messages.consume(
            session_id=_SESSION, run_id="run-9", agent_id="main-agent"
        ),
        [
            Expect(
                "/agent/context-messages/consume",
                params={
                    "session_id": _SESSION,
                    "run_id": "run-9",
                    "agent_id": "main-agent",
                },
                # consume-once：响应丢失后重放只会拿到空数组，干预就此静默丢失
                retry=False,
                # 端点自带更紧的预算：它在模型流式响应的安全点上被同步调用
                timeout=httpx.Timeout(2.0),
            )
        ],
    ),
    Case(
        "list_workspace_files",
        lambda c: c.workspace.list_workspace_files(_SESSION, "p", True),
        [
            Expect(
                "/agent/s3-browser/download",
                params={
                    "mode": "url",
                    "session_id": _SESSION,
                    "path": "p",
                    "root": "group",
                },
            )
        ],
    ),
    Case(
        "download_file_from_workspace",
        lambda c: c.workspace.download_file_from_workspace(_SESSION, "p"),
        [
            Expect(
                "/agent/s3-browser/download",
                params={"mode": "url", "session_id": _SESSION, "path": "p"},
            ),
            # 直链下载：绝对地址、不带平台鉴权头，但走同一个传输缝
            Expect(_FILE_URL, absolute=True, auth=False),
        ],
    ),
    Case(
        "upload_file_to_workspace",
        lambda c: c.workspace.upload_file_to_workspace(_SESSION, "p", "f.txt", b"content"),
        [
            Expect(
                "/agent/s3-browser/upload",
                "POST",
                body_subset={"session_id": _SESSION, "path": "p"},
                files={"file": ("f.txt", b"content")},
                # 非幂等且文件句柄不会回绕：重试会送出空文件
                retry=False,
            )
        ],
    ),
    Case(
        "fetch_skills_async",
        lambda c: c.skill_installer.install_to_directory(_SESSION, __import__("pathlib").Path(".")),
        [Expect(f"/agent/chat-session/skills?session_id={_SESSION}")],
    ),
    Case(
        "download_skills_in_sandbox",
        lambda c: c.skill_installer.install_into_sandbox([], SANDBOX_A),
        [],  # 沙箱内 curl，不出网
    ),
]

# 所有用例的 payload 校验都不得出现 JSON 字符串（历史事故：传 model_dump_json() 会被
# httpx 再序列化一次，后端按对象解析 422）
_JSON_STRING_ENDPOINTS = ("/agent/automated-tasks-api",)


@pytest.fixture(autouse=True)
def _patch_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    RECORDED.clear()
    monkeypatch.setattr(WebPlatformTransport, "request", recording_request)
    monkeypatch.setenv("WEB_PLATFORM_TOKEN", "env-token")
    # 工作区文件端点会经 tempfile 造临时目录；直接用系统临时目录本身做替身，
    # 避免依赖「新建子目录可写」这一环境细节，测试因此在受限沙箱里也可复现。
    monkeypatch.setattr(tempfile, "TemporaryDirectory", _flat_temp_dir)


class _flat_temp_dir:
    """替身 ``tempfile.TemporaryDirectory``：返回系统临时目录本身，不做子目录管理。"""

    def __init__(self, prefix: str = "", delete: bool = True, **kwargs: Any) -> None:
        self._prefix = prefix

    def __enter__(self) -> str:
        return tempfile.gettempdir()

    def __exit__(self, *exc: Any) -> bool:
        return False


def _run_case(case: Case, client: Any) -> None:
    asyncio.get_event_loop_policy()
    asyncio.run(_invoke(case, client))


async def _invoke(case: Case, client: Any) -> None:
    await case.resource_call(client)


@pytest.mark.parametrize("case", CASES, ids=[c.case_id for c in CASES])
def test_resource_api_request_shape(case: Case) -> None:
    """资源 API 的每个端点：方法/路径/参数/请求体/鉴权形状被钉住。"""
    _run_case(case, WebApiClient())
    _assert_calls(case)


def _assert_calls(case: Case) -> None:
    assert len(RECORDED) == len(case.expected), (
        f"{case.case_id}: 出网次数不符，实际={RECORDED}"
    )
    for record, expected in zip(RECORDED, case.expected):
        assert record["method"] == expected.method, f"{case.case_id}: {record}"
        assert record["url"] == expected.url, f"{case.case_id}: {record}"
        assert record["params"] == expected.params, f"{case.case_id}: {record}"
        assert record["absolute"] is expected.absolute, f"{case.case_id}: {record}"
        assert record["auth"] is expected.auth, f"{case.case_id}: {record}"
        assert record["auth_token"] == expected.auth_token, f"{case.case_id}: {record}"
        assert record["retry"] is expected.retry, f"{case.case_id}: {record}"
        # 超时预算用相等比较（httpx.Timeout 实现了值相等），None 表示沿用统一配置
        assert record["timeout"] == expected.timeout, f"{case.case_id}: {record}"
        assert record["expected_statuses"] == expected.expected_statuses, (
            f"{case.case_id}: {record}"
        )
        if expected.body_subset is not None:
            assert isinstance(record["json"], dict), f"{case.case_id}: 请求体不是对象 {record}"
            for key, value in expected.body_subset.items():
                assert record["json"].get(key) == value, f"{case.case_id}: {key} {record['json']}"
        if expected.data_subset is not None:
            for key, value in expected.data_subset.items():
                assert record["data"].get(key) == value, f"{case.case_id}: {key} {record['data']}"
        if expected.files is not None:
            assert record["files"] == expected.files, f"{case.case_id}: {record}"


def test_task_body_is_json_object() -> None:
    """定时任务请求体必须是对象（历史事故：model_dump_json 字符串导致 422）。"""
    asyncio.run(WebApiClient().automated_tasks.create_automated_task(_automated_task()))
    bodies = [r for r in RECORDED if r["url"].endswith(_JSON_STRING_ENDPOINTS)]
    assert len(bodies) == 1
    for record in bodies:
        assert isinstance(record["json"], dict)


def test_notify_new_run_body_has_only_session_and_run_id() -> None:
    """通知请求体只有 session_id 与 run_id：触发来源只进服务端日志，不进请求体。"""
    asyncio.run(WebApiClient().session.notify_new_run(_SESSION, "run-9"))

    assert RECORDED[0]["json"] == {"session_id": _SESSION, "run_id": "run-9"}


def test_auth_token_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    """鉴权：显式 token 覆盖环境变量；环境变量为空时不带 Authorization 头。"""
    monkeypatch.setenv("WEB_PLATFORM_TOKEN", "env-token")
    transport = WebPlatformTransport()

    assert transport.resolve_token() == "env-token"
    assert transport.resolve_token("explicit") == "explicit"
    monkeypatch.setenv("WEB_PLATFORM_TOKEN", "")
    assert transport.resolve_token() == ""
    assert transport.resolve_token("explicit") == "explicit"


def test_timeout_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    """超时：connect/pool 走 HTTP_CONNECT_TIMEOUT，read/write 走 HTTP_TIMEOUT。"""
    monkeypatch.setenv("HTTP_CONNECT_TIMEOUT", "3")
    monkeypatch.setenv("HTTP_TIMEOUT", "10")
    timeout = WebPlatformTransport().timeout()
    assert (timeout.connect, timeout.read, timeout.write, timeout.pool) == (3.0, 10.0, 10.0, 3.0)


def test_base_url_only_comes_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """平台地址唯一事实源是环境变量：无内置默认域名，末尾斜杠归一化。"""
    monkeypatch.setenv("WEB_PLATFORM_BASE_URL", " https://platform.example.com/ ")
    assert WebPlatformTransport().base_url == "https://platform.example.com"

    # 未配置（或配成空白）即配置错误：抛错而不是静默打到某个内置默认域名上
    for missing in ("", "   "):
        monkeypatch.setenv("WEB_PLATFORM_BASE_URL", missing)
        with pytest.raises(RuntimeError):
            _ = WebPlatformTransport().base_url
    monkeypatch.delenv("WEB_PLATFORM_BASE_URL")
    with pytest.raises(RuntimeError):
        _ = WebPlatformTransport().base_url

    # 显式传入仍然优先（测试替身 / 自定义部署用），且同样归一化末尾斜杠
    assert WebPlatformTransport(base_url="https://local.test/").base_url == "https://local.test"


@pytest.mark.parametrize("case", CASES, ids=[c.case_id for c in CASES])
def test_no_endpoint_bypasses_transport_seam(case: Case, monkeypatch: pytest.MonkeyPatch) -> None:
    """所有出网都必须经过传输缝：绕过它直连 httpx 会在这里爆掉。"""

    class _Boom:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise AssertionError(f"{case.case_id}: 端点绕过 WebPlatformTransport 直连 httpx")

    monkeypatch.setattr(httpx, "AsyncClient", _Boom)
    _run_case(case, WebApiClient())


def test_sandbox_install_runs_curl_command_not_http() -> None:
    """沙箱预置走沙箱内 curl（不出网），命令形态与迁移前逐字一致。"""
    sandbox = _Sandbox()
    asyncio.run(
        WebApiClient().skill_installer.install_into_sandbox(_SKILLS_INFO, sandbox)
    )
    assert sandbox.ran, "未执行沙箱命令"
    command = sandbox.ran[0]
    assert command.startswith('mkdir -p "/workspace/.skills/demo"')
    assert 'curl -sSL -o "/workspace/.skills/demo/demo.zip" "https://f/x.zip"' in command
    assert "chmod -R 777" in command
    assert RECORDED == []
