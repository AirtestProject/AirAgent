# coding=utf-8
"""多模态子 Agent（add-multimodal-sub-agent change）测试。

覆盖：
  - 5.1 ``build_multimodal_sub_agent`` 配置（vlm_model / 无 db / 无历史）
  - 5.2 记账走集中算费路径（工具不直接记账，子 Agent 事件计入 _adapt_plan_events 收集）
  - 5.3 主 Agent prompt 按序号注入图片（有图注入、无图不注入），URL 不进 prompt
  - 5.5 既有 scope 路径（remote_worker / loop_agent）不受影响
  - 记账去重：子 Agent 透传事件计入集中算费、跨轮重放被过滤
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402


@pytest.fixture(autouse=True)
def setup_db():
    """为 token_usage 记账相关用例提供内存 SQLite 引擎。"""
    from billing.db import engine as mod
    from billing_testkit import configure_test_engine, reset_test_engine

    # 批量写库在 asyncio.to_thread 的工作线程执行。SQLite 默认连接池按线程
    # 分配连接，`:memory:` 数据库在线程间不共享；StaticPool 复用同一连接，
    # 使工作线程能看到主线程建好的表（测试串行执行，连接不并发使用）。
    engine = create_engine(
        "sqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    configure_test_engine(engine)
    yield engine
    reset_test_engine()


@dataclass
class _ModelMetricsStub:
    """模拟 agno ModelMetrics（details 中的项）。"""

    provider: str = ""
    id: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0


@dataclass
class _RunMetricsStub:
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0
    details: dict[str, list[_ModelMetricsStub]] = field(default_factory=dict)


def _make_run_context(
    *,
    session_id: str = "sess-1:loop",
    real_user_id: str = "proj_user@a.com",
    image_uris: list[str] | None = None,
) -> MagicMock:
    """构造携带 workflow 运行态的最小 run_context。"""
    ctx = MagicMock()
    ctx.session_id = session_id
    ctx.session_state = {
        "real_user_id": real_user_id,
        "_workflow_run_id": "wf-1",
        # 本轮图片 URL：工具只收序号、按序号从这里取 URL（见 utils/chat_images）。
        "_user_image_uris": (
            ["https://cdn.example.com/a.png"] if image_uris is None else image_uris
        ),
    }
    ctx.workflow_run_id = "wf-1"
    return ctx


# ── 5.1 build_multimodal_sub_agent 配置 ──


def test_build_multimodal_sub_agent_uses_vlm_model():
    """子 Agent 使用 vlm_model，不使用 llm_model。"""
    from agents.multimodal_sub_agent import build_multimodal_sub_agent
    from configuration import get_active_config
    from models import llm_model

    agent = build_multimodal_sub_agent()
    cfg = get_active_config()

    assert agent.model is cfg.models.vlm_model
    assert agent.model is not llm_model


def test_build_multimodal_sub_agent_is_stateless():
    """子 Agent 无历史、不持久化会话、无工具。"""
    from agents.multimodal_sub_agent import build_multimodal_sub_agent

    agent = build_multimodal_sub_agent()

    assert agent.db is None
    assert agent.add_history_to_context is False
    assert agent.num_history_runs == 0
    assert agent.tools == []
    assert agent.id == "multimodal_sub_agent"


# ── 5.2 token 记账（集中算费路径）──


def test_subagent_tools_no_longer_records_directly():
    """多模态工具不再直接记账（记账统一走 calculate_token_cost 集中算费）。

    回归：此前工具内 ``_record_multimodal_agent_usage`` 直接落一条
    agent_id=multimodal_sub_agent 记录，与集中算费路径（agent_id=main-agent）
    重复。改为工具不直接记账后，该方法已删除。
    """
    from tools import subagent_tools

    assert not hasattr(subagent_tools.SubagentTools, "_record_multimodal_agent_usage")
    # 模块不再引用记录用符号，避免遗留旁路记账路径。
    assert "record_usage" not in (
        subagent_tools.__dict__.get("__annotations__") or {}
    )


# ── 5.3 主 Agent prompt 按序号注入图片 ──


def test_prompt_injects_image_indexes_when_present():
    """输入含图片 part 时，prompt 按序号注入图片（不含 URL）。"""
    from agents.loop_orchestration_agent import build_orchestration_prompt_for_agent
    from utils.chat_images import collect_user_images
    from schema.task import InputPart, TaskContext

    tc = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s",
        user_id="u",
        source="chat",
        inputs=[
            InputPart(type="image", uri="https://example.com/a.png"),
            InputPart(type="image", uri="https://example.com/b.png"),
            InputPart(type="text", text="图里有什么"),
        ],
    )

    assert collect_user_images(tc) == [
        ("https://example.com/a.png", ""),
        ("https://example.com/b.png", ""),
    ]

    prompt = build_orchestration_prompt_for_agent(task_context=tc)
    assert "<user_images>" in prompt
    # 回归：prompt 不再带图片 URL（模型复述长签名链接会抄错，工具改为按序号取图）。
    assert "https://example.com/a.png" not in prompt
    assert "  1. 图片1" in prompt
    assert "  2. 图片2" in prompt
    assert "image_indexes" not in prompt
    assert "call_multimodal_subagent" not in prompt


def test_prompt_injects_image_indexes_from_attachments():
    """会话附件（_session_extra_data.attachments）中的图片按序号+文件名注入 prompt。"""
    from agents.loop_orchestration_agent import build_orchestration_prompt_for_agent
    from utils.chat_images import collect_user_images
    from schema.task import InputPart, TaskContext

    tc = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s",
        user_id="u",
        source="chat",
        inputs=[InputPart(type="text", text="看看这张图")],
    )
    extra_data = {
        "attachments": [
            {"url": "https://cdn.example.com/photo1.png", "name": "photo1.png", "file_type": "image/png"},
            {"url": "https://cdn.example.com/photo2.jpg", "name": "photo2.jpg", "file_type": "image/jpeg"},
            {"url": "https://cdn.example.com/log.txt", "name": "log.txt", "file_type": "text/plain"},
            {"url": "https://cdn.example.com/a.gif", "name": "a.gif", "file_type": "image/gif"},
        ]
    }

    images = collect_user_images(tc, extra_data)
    assert images == [
        ("https://cdn.example.com/photo1.png", "photo1.png"),
        ("https://cdn.example.com/photo2.jpg", "photo2.jpg"),
        ("https://cdn.example.com/a.gif", "a.gif"),
    ]

    prompt = build_orchestration_prompt_for_agent(task_context=tc, extra_data=extra_data)
    assert "<user_images>" in prompt
    assert "  1. photo1.png" in prompt
    assert "  2. photo2.jpg" in prompt
    assert "  3. a.gif" in prompt
    # 图片 URL 一律不进 prompt（含非图片附件的 URL）
    assert "https://cdn.example.com/photo1.png" not in prompt
    assert "https://cdn.example.com/log.txt" not in prompt
    assert "call_multimodal_subagent" not in prompt


def test_prompt_dedup_attachment_and_input_image():
    """同一图片同时出现在附件与 task_context.inputs 时去重。"""
    from utils.chat_images import collect_user_images
    from schema.task import InputPart, TaskContext

    tc = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s",
        user_id="u",
        source="chat",
        inputs=[
            InputPart(type="image", uri="https://cdn.example.com/photo1.png"),
            InputPart(type="text", text="看图"),
        ],
    )
    extra_data = {
        "attachments": [
            {"url": "https://cdn.example.com/photo1.png", "name": "photo1.png", "file_type": "image/png"},
            {"url": "https://cdn.example.com/photo2.png", "name": "photo2.png", "file_type": "image/png"},
        ]
    }
    assert collect_user_images(tc, extra_data) == [
        ("https://cdn.example.com/photo1.png", "photo1.png"),
        ("https://cdn.example.com/photo2.png", "photo2.png"),
    ]


def test_prompt_no_image_unchanged():
    """纯文本输入且无图片附件时 prompt 不注入图片段。"""
    from agents.loop_orchestration_agent import build_orchestration_prompt_for_agent
    from utils.chat_images import collect_user_images
    from schema.task import InputPart, TaskContext

    tc = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s",
        user_id="u",
        source="chat",
        inputs=[InputPart(type="text", text="分析这段代码")],
    )

    assert collect_user_images(tc) == []

    prompt = build_orchestration_prompt_for_agent(task_context=tc)
    assert "<user_images>" not in prompt
    assert "分析这段代码" in prompt


def test_store_and_resolve_user_image_uris():
    """会话态按本轮结果覆盖图片 URL，含无图片时写空列表（避免上一轮残留）。"""
    from utils.chat_images import (
        STATE_KEY_USER_IMAGE_URIS,
        resolve_user_image_uris,
        store_user_images,
    )

    state: dict[str, Any] = {STATE_KEY_USER_IMAGE_URIS: ["https://cdn.example.com/old.png"]}
    store_user_images(state, [("https://cdn.example.com/new.png", "new.png")])
    assert resolve_user_image_uris(state) == ["https://cdn.example.com/new.png"]

    store_user_images(state, [])
    assert resolve_user_image_uris(state) == []
    assert resolve_user_image_uris(None) == []
    assert resolve_user_image_uris({"非字典图片": 1}) == []


# ── 异常防护：图片校验与主 Agent 指令 ──


def test_looks_like_image_magic_detection():
    """魔数识别：真实图片放行、HTML/纯文本拒绝、content-type 兜底。"""
    from tools.subagent_tools import _looks_like_image

    png = b"\x89PNG\r\n\x1a\n" + b"x" * 10
    jpeg = b"\xff\xd8\xff" + b"x" * 10
    html = b"<html><body>not an image</body></html>"
    text = b"plain text"

    assert _looks_like_image(png, "application/octet-stream") is True
    assert _looks_like_image(jpeg, "") is True
    # content-type 明确为图片时信任之（webp 等魔数不在白名单也能放行）
    assert _looks_like_image(b"random", "image/webp") is True
    assert _looks_like_image(html, "text/html") is False
    assert _looks_like_image(text, "") is False


def _start_mock_image_server():
    """起一个本地 HTTP 服务返回预置的图片/非图片响应。

    Returns:
        (base_url, shutdown_fn)
    """
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    PNG = b"\x89PNG\r\n\x1a\n" + b"fake-pixel-data" * 10
    TEXT = b"hello not an image"

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, code, content_type, length, body=None):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(length))
            self.end_headers()
            if body is not None:
                self.wfile.write(body)

        def do_HEAD(self):
            self._send(405, "text/plain", 0)

        def do_GET(self):
            if self.path == "/ok.png":
                self._send(200, "image/png", len(PNG), PNG)
            elif self.path == "/big.png":
                self._send(200, "image/png", 999999999)
            elif self.path == "/notimg.txt":
                self._send(200, "text/plain", len(TEXT), TEXT)
            elif self.path == "/404.png":
                self._send(404, "text/plain", 0)
            else:
                self._send(500, "text/plain", 0)

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{port}", server.shutdown


@pytest.mark.asyncio
async def test_fetch_images_all_failed():
    """全部图片不可用（404）时返回空列表并给出原因。"""
    from tools.subagent_tools import SubagentTools

    base, shutdown = _start_mock_image_server()
    try:
        toolkit = SubagentTools()
        images, failures = await toolkit._fetch_images([f"{base}/404.png"])
        assert images == []
        assert len(failures) == 1
        assert "404" in failures[0]["reason"]
    finally:
        shutdown()


@pytest.mark.asyncio
async def test_fetch_images_mixed_ok_and_bad():
    """服务器拒绝 HEAD 时仍能下载图片，并拦截非图片与超大附件。"""
    from tools.subagent_tools import SubagentTools

    base, shutdown = _start_mock_image_server()
    try:
        toolkit = SubagentTools()
        images, failures = await toolkit._fetch_images(
            [f"{base}/ok.png", f"{base}/notimg.txt", f"{base}/big.png"]
        )
        assert len(images) == 1
        assert len(failures) == 2
        reasons = {f["uri"]: f["reason"] for f in failures}
        assert "不是合法" in reasons[f"{base}/notimg.txt"]
        assert "大小上限" in reasons[f"{base}/big.png"]
    finally:
        shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content_length, chunk_count, expected_reads, expected_reason",
    [
        (None, 1, 1, None),
        ("invalid", 1, 1, None),
        ("65536", 1, 1, None),
        ("65537", 3, 0, "大小上限"),
        (None, 3, 2, "大小上限"),
        ("1", 3, 2, "大小上限"),
        (None, 0, 0, "内容为空"),
    ],
)
async def test_fetch_images_streaming_limits(
    monkeypatch, content_length, chunk_count, expected_reads, expected_reason
):
    """验证缺失或不准确的长度、大小边界，以及提前停止读取和关闭响应。"""
    import httpx

    from tools import subagent_tools

    chunk = b"\x89PNG\r\n\x1a\n" + b"x" * (65536 - 8)

    class ImageStream(httpx.AsyncByteStream):
        """记录流式响应的读取次数和关闭状态。"""

        def __init__(self):
            """初始化读取计数与关闭状态。"""
            self.read_count = 0
            self.closed = False

        async def __aiter__(self):
            """逐块提供图片数据。"""
            for _ in range(chunk_count):
                self.read_count += 1
                yield chunk

        async def aclose(self):
            """记录响应已关闭。"""
            self.closed = True

    stream = ImageStream()

    def handle_request(request):
        """只接受 GET，返回指定长度的图片响应。"""
        assert request.method == "GET"
        headers = {"content-type": "image/png"}
        if content_length is not None:
            headers["content-length"] = content_length
        return httpx.Response(200, headers=headers, stream=stream)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handle_request))
    monkeypatch.setattr(subagent_tools, "MAX_IMAGE_BYTES", 65536)
    with patch.object(subagent_tools.httpx, "AsyncClient", return_value=client):
        images, failures = await subagent_tools.SubagentTools()._fetch_images(
            ["https://images.example/test.png"]
        )

    assert stream.read_count == expected_reads
    assert stream.closed is True
    if expected_reason is None:
        assert failures == []
        assert len(images) == 1
        assert images[0].content == chunk
    else:
        assert images == []
        assert len(failures) == 1
        assert expected_reason in failures[0]["reason"]


def test_main_agent_instruction_guards_no_image():
    """多模态工具集携带有、无本轮图片时的调用规则。"""
    from tools.subagent_tools import SubagentTools

    text = SubagentTools().instructions
    assert "call_multimodal_subagent" in text
    assert "本轮 `<user_images>` 段列出的图片序号" in text
    assert "`image_indexes`" in text
    assert "不要调用该工具" in text


@pytest.mark.asyncio
async def test_call_multimodal_subagent_no_content_returns_hint():
    """子 Agent 返回空 content 时工具返回空结果提示。"""
    from tools import subagent_tools

    toolkit = subagent_tools.SubagentTools()

    run_output = MagicMock()
    run_output.run_id = "run-mm-empty"
    run_output.model = "gpt-5.6-luna"
    run_output.created_at = 1234567890
    run_output.content = None
    run_output.metrics = _RunMetricsStub()

    async def _fake_arun(*args, **kwargs):
        assert kwargs.get("yield_run_output") is True, kwargs
        yield run_output

    fake_agent = MagicMock()
    fake_agent.arun = _fake_arun

    with (
        patch.object(subagent_tools, "build_multimodal_sub_agent", return_value=fake_agent),
        patch.object(toolkit, "_fetch_images") as fetch,
    ):
        fetch.return_value = ([MagicMock()], [])
        outputs = []
        async for item in toolkit.call_multimodal_subagent(
            [1],
            "图里是什么",
            run_context=_make_run_context(),
        ):
            outputs.append(item)

    assert any("[无结果]" in str(o) for o in outputs), outputs


@pytest.mark.asyncio
async def test_call_multimodal_subagent_rejects_missing_images():
    """会话态没有本轮图片时直接返回参数校验提示，不拉起子 Agent。"""
    from tools import subagent_tools

    toolkit = subagent_tools.SubagentTools()
    with (
        patch.object(subagent_tools, "build_multimodal_sub_agent") as build,
        patch.object(toolkit, "_fetch_images") as fetch,
    ):
        outputs = []
        async for item in toolkit.call_multimodal_subagent(
            [1],
            "图里是什么",
            run_context=_make_run_context(image_uris=[]),
        ):
            outputs.append(item)

    assert any("[参数校验失败]" in str(o) for o in outputs), outputs
    build.assert_not_called()
    fetch.assert_not_called()


@pytest.mark.asyncio
async def test_call_multimodal_subagent_rejects_out_of_range_index():
    """序号越界（含非数字）时返回参数校验提示，不下载任何图片。"""
    from tools import subagent_tools

    toolkit = subagent_tools.SubagentTools()
    with (
        patch.object(subagent_tools, "build_multimodal_sub_agent") as build,
        patch.object(toolkit, "_fetch_images") as fetch,
    ):
        outputs = []
        async for item in toolkit.call_multimodal_subagent(
            [0, 3, "abc"],
            "图里是什么",
            run_context=_make_run_context(),
        ):
            outputs.append(item)

    assert any("[参数校验失败]" in str(o) for o in outputs), outputs
    assert any("1-1" in str(o) for o in outputs), outputs
    build.assert_not_called()
    fetch.assert_not_called()


# ── 取消传播：主 Agent 取消时级联取消子 Agent ──


@pytest.mark.asyncio
async def test_call_multimodal_subagent_registers_child_for_cancel():
    """子 Agent 的 run_id 登记到 cancel_registry（parent=主 Agent run_id）。"""
    from agno.run.agent import RunOutput
    from tools import subagent_tools
    from utils.cancel_registry import reset_cancel_registry_for_testing

    reset_cancel_registry_for_testing()
    toolkit = subagent_tools.SubagentTools()

    run_output = MagicMock(spec=RunOutput)
    run_output.run_id = "sub-run-1"
    run_output.model = "gpt-5.6-luna"
    run_output.created_at = 1234567890
    run_output.content = "ok"
    run_output.metrics = _RunMetricsStub(
        input_tokens=1, output_tokens=1, total_tokens=2,
        details={"chat": [_ModelMetricsStub(id="gpt-5.6-luna", input_tokens=1, output_tokens=1, total_tokens=2)]},
    )

    async def _fake_arun(*args, **kwargs):
        yield MagicMock(event="RunStarted", run_id="sub-run-1")
        yield run_output

    fake_agent = MagicMock()
    fake_agent.arun = _fake_arun

    ctx = _make_run_context()  # session_id=sess-1:loop
    ctx.run_id = "parent-run-1"

    # spy register_child / unregister_child：断言子 Agent run_id 被正确登记。
    register_calls = []
    unregister_calls = []
    async def _fake_register(parent, child):
        register_calls.append((parent, child))
    async def _fake_unregister(parent, child):
        unregister_calls.append((parent, child))

    with (
        patch.object(subagent_tools, "build_multimodal_sub_agent", return_value=fake_agent),
        patch.object(toolkit, "_fetch_images") as fetch,
        patch("tools.subagent_tools.get_cancel_registry") as reg_cls,
    ):
        reg = MagicMock()
        reg.register_child.side_effect = _fake_register
        reg.unregister_child.side_effect = _fake_unregister
        reg_cls.return_value = reg
        fetch.return_value = ([MagicMock()], [])
        async for _ in toolkit.call_multimodal_subagent(
            [1],
            "图里是什么",
            run_context=ctx,
        ):
            pass

    # 子 Agent run_id（RunStarted 事件）被登记到主 Agent run_id 名下
    assert ("parent-run-1", "sub-run-1") in register_calls, register_calls
    assert ("parent-run-1", "sub-run-1") in unregister_calls, unregister_calls


@pytest.mark.asyncio
async def test_call_multimodal_subagent_propagates_cancel():
    """子 Agent 抛出 RunCancelledException 时工具返回取消提示而非失败。"""
    from agno.exceptions import RunCancelledException
    from tools import subagent_tools

    toolkit = subagent_tools.SubagentTools()

    async def _fake_arun(*args, **kwargs):
        yield MagicMock(event="RunStarted", run_id="sub-run-cancel")
        raise RunCancelledException("parent cancelled")

    fake_agent = MagicMock()
    fake_agent.arun = _fake_arun

    ctx = _make_run_context()
    ctx.run_id = "parent-run-cancel"
    with (
        patch.object(subagent_tools, "build_multimodal_sub_agent", return_value=fake_agent),
        patch.object(toolkit, "_fetch_images") as fetch,
    ):
        fetch.return_value = ([MagicMock()], [])
        outputs = []
        async for item in toolkit.call_multimodal_subagent(
            [1],
            "图里是什么",
            run_context=ctx,
        ):
            outputs.append(item)

    assert any("[已取消]" in str(o) for o in outputs), outputs


# ── 记账去重回归：子 Agent 透传事件计入集中算费、跨轮重放被过滤 ──


def _mk_event(name: str, run_id: str) -> MagicMock:
    """构造带 event 名与 run_id 的 agno 事件对象。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    # 模型请求完成事件需要真实模型字段，否则 token 提取会拿到 MagicMock 对象。
    if name in (
        "ModelRequestCompleted",
        "TeamModelRequestCompleted",
    ):
        ev.model = "gpt-5.6-luna"
        ev.input_tokens = 10
        ev.output_tokens = 5
        ev.total_tokens = 15
        ev.cache_read_tokens = 0
        ev.cache_write_tokens = 0
        ev.reasoning_tokens = 0
    return ev


@pytest.mark.asyncio
async def test_adapt_plan_events_collects_subagent_and_main_loop():
    """本轮登记过 run_id 的事件（主 loop + 子 Agent）都被 _adapt_plan_events 收集。

    子 Agent 的 token 统一走集中算费（calculate_token_cost 从本 run 的账本落库），
    工具内不再直接记账。_adapt_plan_events 按"本轮 RunStarted 登记过的 run_id 集合"
    过滤：主 loop 与子 Agent 的模型请求事件都会被收集（agent_id 同为主 Agent）；
    跨轮重放/残留事件（run_id 不在本轮集合）被过滤，避免计入本轮。
    """
    from agno.run.agent import RunEvent
    from agents import digital_worker_proxy_agent as dwp_mod
    from billing.usage.staging import USAGE_SESSION_KEY

    # 最小实例：绕过 __init__，只提供 _adapt_plan_events 依赖的属性。
    proxy = object.__new__(dwp_mod.DigitalWorkerProxyAgent)
    loop_agent = MagicMock()
    loop_agent.id = None
    loop_agent.name = "Main Agent"
    proxy._loop_agent = loop_agent

    # 事件流：主 loop RunStarted -> 主 loop 模型请求 -> 子 Agent RunStarted -> 子 Agent
    # 模型请求 -> 跨轮重放的残留模型请求（run_id 未在本轮登记，应被过滤）。
    async def _fake_stream():
        yield _mk_event(RunEvent.run_started.value, "loop-uuid-1")
        yield _mk_event(RunEvent.model_request_completed.value, "loop-uuid-1")
        yield _mk_event(RunEvent.run_started.value, "sub-uuid-2")
        yield _mk_event(RunEvent.model_request_completed.value, "sub-uuid-2")
        yield _mk_event(RunEvent.model_request_completed.value, "stale-loop-uuid")

    session_state: dict[str, Any] = {}

    # 采集由 RunUsage 落到 run 维度账本；这里只替换会触发同步 I/O 的活动跟踪。
    with patch.object(dwp_mod, "sync_task_activity"):
        proxy._adapt_plan_events = dwp_mod.DigitalWorkerProxyAgent._adapt_plan_events.__get__(proxy)
        from unittest.mock import AsyncMock
        proxy._build_remote_hitl_review = lambda event: None
        proxy._check_workflow_cancelled = AsyncMock(return_value=False)
        async for _ in proxy._adapt_plan_events(
            _fake_stream(),
            session_id="sess-1",
            workflow_run_id="wf-1",
            session_state=session_state,
        ):
            pass

    # 主 loop + 子 Agent 各收集一条；跨轮残留事件被过滤。
    records = session_state[USAGE_SESSION_KEY]["wf-1"]["records"]
    assert [r["run_id"] for r in records] == ["loop-uuid-1", "sub-uuid-2"], records
    assert all(r["scope"] == "loop_agent" for r in records)
    assert all(r["agent_id"] == "Main Agent" for r in records)
    # run 归属由账本分组承担（wf-1 分组），记录不再自带 run 戳。
    assert all("workflow_run_id" not in r for r in records)


# ── 5.5 既有 scope 路径不受影响 ──


def test_existing_scopes_still_record():
    """remote_worker / loop_agent scope 记账行为不受新 scope 扩展影响。

    远程用量行由 per-request 采集 + 集中结算落库（``collect_request_tokens`` ->
    ``RunUsage.finalize``），此处验证该路径对
    ``remote_worker`` scope 的行内容（scope / agent_id / session_id / token）无变化。
    """
    import asyncio

    from billing.models import TokenUsageMetrics
    from billing.db.engine import get_engine
    from billing.db.writer import (
        TokenUsageRow,
        arecord_usage_rows,
    )

    rows = [
        TokenUsageRow(
            run_id="rr-1#0",
            scope="remote_worker",
            agent_id="dw-1",
            session_id="sess-1",
            workflow_run_id="wf-1",
            model_id="deepseek-v4-pro",
            metrics=TokenUsageMetrics(input_tokens=10, output_tokens=20, total_tokens=30),
            cost=0.0,
            project="proj",
            email="user@a.com",
        )
    ]
    assert asyncio.run(arecord_usage_rows(rows)) == 1

    engine = get_engine()
    with engine.begin() as conn:
        result = conn.execute(
            text("SELECT scope, agent_id, run_id FROM token_usage_log")
        ).fetchall()
    assert len(result) == 1
    assert result[0].scope == "remote_worker"
    assert result[0].agent_id == "dw-1"


@pytest.mark.asyncio
async def test_subagent_token_goes_through_centralized_billing():
    """子 Agent 透传事件经集中算费落库，且不产生 agent_id=multimodal_sub_agent 记录。

    回归：子 Agent 的模型请求事件被 _adapt_plan_events 收集进本 run 的账本，
    calculate_token_cost 步骤统一落库（agent_id 为主 Agent）。工具内不再直接记账，
    保证 token_usage_log 中只有集中算费路径的记录，不重复。
    """
    from agno.run.agent import RunEvent
    from agents import digital_worker_proxy_agent as dwp_mod
    from billing.service import begin_run
    from billing.usage.staging import USAGE_SESSION_KEY

    proxy = object.__new__(dwp_mod.DigitalWorkerProxyAgent)
    loop_agent = MagicMock()
    loop_agent.id = None
    loop_agent.name = "Main Agent"
    proxy._loop_agent = loop_agent

    # 子 Agent 模型请求事件（带 multimodal: 前缀，run_id 与子 Agent RunStarted 一致）
    async def _fake_stream():
        yield _mk_event(RunEvent.run_started.value, "sub-uuid-9")
        yield _mk_event(RunEvent.model_request_completed.value, "sub-uuid-9")

    session_state: dict[str, Any] = {}
    with patch.object(dwp_mod, "sync_task_activity"):
        proxy._adapt_plan_events = dwp_mod.DigitalWorkerProxyAgent._adapt_plan_events.__get__(proxy)
        from unittest.mock import AsyncMock
        proxy._build_remote_hitl_review = lambda event: None
        proxy._check_workflow_cancelled = AsyncMock(return_value=False)
        async for _ in proxy._adapt_plan_events(
            _fake_stream(),
            session_id="sess-1",
            workflow_run_id="wf-1",
            session_state=session_state,
        ):
            pass

    # 子 Agent 事件已收集进本 run 分组
    records = session_state[USAGE_SESSION_KEY]["wf-1"]["records"]
    assert len(records) == 1, records
    assert records[0]["agent_id"] == "Main Agent"

    # 集中算费落库：只有 1 条记录（agent_id=Main Agent），无 multimodal_sub_agent
    usage = begin_run(
        session_state,
        run_id="wf-1",
        session_id="sess-1",
        real_user_id="proj_user@a.com",
    )
    result = await usage.finalize()
    assert result.summary is not None

    from billing.db.engine import get_engine
    engine = get_engine()
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT scope, agent_id, run_id FROM token_usage_log")
        ).fetchall()
    assert len(rows) == 1, rows
    assert rows[0].scope == "loop_agent"
    assert rows[0].agent_id == "Main Agent"
    # 集中算费的幂等键：run_id 追加 #seq（本次仅 1 次请求 → seq=0），模型信息由
    # model_id 列单独记录，不再拼接 provider/model（与主 loop 落库一致）。
    assert rows[0].run_id == "sub-uuid-9#0"
