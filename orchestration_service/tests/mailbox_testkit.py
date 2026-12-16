# coding=utf-8
"""mailbox 模型层注入测试的公共脚手架。

提供三样东西：

1. :class:`MailboxTestModel`：把 ``ResponseStreamMixin`` 与真实的
   ``OpenAILike`` 组合并独立装配邮件钩子，只替换模型与工具的执行，
   其余（``aresponse_stream`` 循环、插入点、守卫）走真实实现；
2. :func:`install_qa_backend`：替换传输层使用的 ``httpx.AsyncClient``，伪造 QA 后端
   ``consume`` 接口并记录请求形状；
3. 若干构造函数（``build_run_output`` / ``new_store_engine`` 等）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx
from agno.models.message import Message
from agno.models.openai.like import OpenAILike
from agno.run.agent import RunOutput
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

import webapi.transport as transport_module
from agent_mailbox.response_stream import MailboxStreamHook
from mixin.response_stream_mixin import ResponseStreamMixin

SESSION_ID = "wf-session"
LOOP_SESSION_ID = f"{SESSION_ID}:loop"
WORKFLOW_RUN_ID = "wf-run-1"
AGENT_RUN_ID = "agent-run-1"
MAIN_AGENT_ID = "main-agent"
WORKER_AGENT_ID = "worker-1"


def new_store_engine():
    """创建测试用 SQLite 内存引擎（线程共享同一连接）。"""
    return create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


def build_run_output(
    *,
    run_mode: Any = "orchestrated",
    agent_id: str = MAIN_AGENT_ID,
    session_id: str = LOOP_SESSION_ID,
    run_id: str = AGENT_RUN_ID,
    extra_session_state: dict | None = None,
) -> RunOutput:
    """构造真实的 agno ``RunOutput``（scope 解析依赖其字段类型）。"""
    session_state: dict[str, Any] = {
        "_workflow_run_id": WORKFLOW_RUN_ID,
        "_session_extra_data": {"run_mode": run_mode} if run_mode is not None else {},
    }
    session_state.update(extra_session_state or {})
    return RunOutput(
        run_id=run_id,
        agent_id=agent_id,
        session_id=session_id,
        session_state=session_state,
    )


@dataclass
class _StubFunction:
    """函数调用替身：只承载 HITL 守卫关心的三个标记。"""

    requires_confirmation: bool = False
    external_execution: bool = False
    requires_user_input: bool = False


@dataclass
class _StubFunctionCall:
    function: _StubFunction


@dataclass
class MailboxTestModel(ResponseStreamMixin, OpenAILike):
    """只为测试而存在的模型：真实走 ``aresponse_stream``，脚本化模型与工具行为。

    脚本 ``script`` 是一个列表，第 N 次模型调用取第 N 个元素；元素形如
    ``{"tool_calls": True}``（本轮发起工具调用）或 ``{}``（本轮直接给出回答）。
    脚本用尽后一律给出普通回答（收敛循环）。
    """

    id: str = "mailbox-test-model"
    response_stream_hook_factories = (MailboxStreamHook,)

    def __post_init__(self) -> None:
        super().__post_init__()
        # 场景脚本与观测点（普通实例属性，不参与 dataclass 字段集）。
        self.script: list[dict[str, Any]] = []
        self.calls = 0
        self.messages_seen: list[list[str]] = []
        self.after_tool_results_calls = 0
        self.after_tool_results_raises = False
        self.emit_tool_result = True
        self.stop_after_tool_call = False
        self.hitl_flags: dict[str, bool] = {}
        # 每次模型调用前触发（参数为已发生的调用序号）：用于模拟"run 启动后、T0
        # 已排空之后"邮件才到达"运行中投递"场景。同步或 async 可调用均可。
        self.on_call: Any = None

    async def _aprocess_model_response(
        self,
        *,
        messages,
        assistant_message,
        model_response,
        response_format,
        tools,
        tool_choice,
        run_response,
        compress_tool_results,
    ) -> None:
        """按脚本决定本轮是"发起工具调用"还是"直接回答"。"""
        if self.on_call is not None:
            result = self.on_call(self.calls)
            if hasattr(result, "__await__"):
                await result
        self.messages_seen.append(
            [str(getattr(message, "content", "")) for message in messages]
        )
        step = self.script[self.calls] if self.calls < len(self.script) else {}
        self.calls += 1
        assistant_message.content = step.get("content", f"answer-{self.calls}")
        if step.get("tool_calls"):
            assistant_message.tool_calls = [
                {
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "noop", "arguments": "{}"},
                }
            ]

    def get_function_calls_to_run(self, assistant_message, messages, functions):
        """返回一个带当前 HITL 标记的函数调用替身。"""
        return [_StubFunctionCall(_StubFunction(**self.hitl_flags))]

    async def arun_function_calls(
        self,
        function_calls,
        function_call_results,
        current_function_call_count,
        function_call_limit,
        result_store=None,
    ):
        """工具执行替身：按场景决定是否产出 tool result。

        HITL 暂停场景下工具被跳过、不产生 tool result（``messages`` 末尾是
        ``assistant(tool_call)``），这里用 ``emit_tool_result=False`` 建模。

        ``result_store``：agno 3.x 给 `Model.arun_function_calls` 新增的工具结果卸载
        存储，本替身不实现卸载，仅为签名对齐而接收。
        """
        del result_store
        if self.emit_tool_result:
            function_call_results.append(
                Message(
                    role="tool",
                    content="tool-result",
                    tool_call_id="call-1",
                    stop_after_tool_call=self.stop_after_tool_call,
                )
            )
        if False:  # pragma: no cover - 使其成为异步生成器
            yield None

    def format_function_call_results(
        self, messages, function_call_results, compress_tool_results, **kwargs
    ) -> None:
        """直接把 tool result 追加到 messages（真实实现会做格式化/裁剪）。"""
        messages.extend(function_call_results)


async def drive(
    model: MailboxTestModel,
    run_response: RunOutput,
    *,
    messages: list[Message] | None = None,
    after_tool_results=None,
) -> list[Any]:
    """跑完一次 ``aresponse_stream``，返回除 ModelResponse 之外的事件。

    Args:
        model: 测试模型。
        run_response: 运行响应（提供 scope）。
        messages: 初始消息列表。
        after_tool_results: checkpoint 回调。

    Returns:
        list: 产出的自定义事件（``UserSteerMessageEvent`` / ``AgentMailboxDeliveredEvent``）。
    """
    from agno.models.response import ModelResponse

    collected: list[Any] = []
    async for event in model.aresponse_stream(
        messages if messages is not None else [Message(role="user", content="hi")],
        stream_model_response=False,
        run_response=run_response,
        after_tool_results=after_tool_results,
    ):
        if not isinstance(event, ModelResponse):
            collected.append(event)
    return collected


def install_qa_backend(
    monkeypatch,
    *,
    responses: list[list[dict]] | None = None,
    fail: bool = False,
) -> list[dict]:
    """把传输层用的 ``httpx.AsyncClient`` 换成 QA 后端替身，并记录请求形状。

    打桩位置是 ``webapi.transport`` 命名空间里的 ``httpx.AsyncClient``：``consume`` 请求
    经传输层（唯一出网入口）发出，因此这里同时钉住了端点路径、查询参数与超时预算，也顺带
    验出"有人绕过传输层另建 HTTP 客户端"——那种写法拿不到这份替身，会直接打到真实网络。

    替身按 **consume-once** 语义服务：第 N 次调用返回 ``responses[N]``，队列用尽后
    一律返回空数组。这一点必须与真实后端一致——"用尽后重复最后一个响应"会让同一批
    干预正文在测试里被反复拿到，测出一个生产上不存在的重复注入。

    因此用例要按"第几次拉取拿到正文"来安排 ``responses``。steer 拉取由认领到的
    ``steer`` 信封触发（信号驱动），一次 drain 至多拉取一次；例如
    ``[[], [{"content": "干预"}]]`` 表示第一次（T0 认领到信封时）无正文、
    第二次（后续安全点重新认领时）才有。

    Args:
        monkeypatch: pytest 的 monkeypatch。
        responses: 依次返回的响应体列表；用尽后返回空数组（默认全程空）。
        fail: 为 True 时每次调用都抛网络错误。

    Returns:
        list[dict]: 调用记录，每项含 ``method`` / ``url`` / ``params`` / ``headers`` /
            ``timeout``（``httpx.Timeout``）。
    """
    calls: list[dict] = []
    queue = list(responses or [])
    state = {"index": 0}

    class _Response:
        def __init__(self, payload: Any) -> None:
            self._payload = payload
            # 传输层按 status_code 判定重试与失败日志；200 表示一次正常响应
            self.status_code = 200
            self.text = ""

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Any:
            return self._payload

        async def aclose(self) -> None:
            return None

    class _Client:
        def __init__(self, *args, **kwargs) -> None:
            self._kwargs = kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc) -> bool:
            return False

        async def request(
            self, method, url, params=None, data=None, json=None, files=None, headers=None
        ):
            calls.append(
                {
                    "method": method,
                    "url": url,
                    "params": params,
                    "headers": headers,
                    "timeout": self._kwargs.get("timeout"),
                }
            )
            if fail:
                raise httpx.ConnectError("qa backend unreachable")
            index = state["index"]
            state["index"] = index + 1
            if index >= len(queue):
                return _Response([])
            return _Response(queue[index])

    monkeypatch.setattr(transport_module.httpx, "AsyncClient", _Client)
    return calls


def install_empty_qa_backend(monkeypatch) -> list[dict]:
    """安装"无待处理用户干预"的 QA 后端替身，返回调用记录。

    steer 拉取由认领到的 ``steer`` 信封触发；投递了 steer 信封、又不想安排正文的用例
    用它挡住真实网络，避免真的去请求 ``WEB_PLATFORM_BASE_URL``。

    Args:
        monkeypatch: pytest 的 monkeypatch。

    Returns:
        list[dict]: 调用记录（见 :func:`install_qa_backend`）。
    """
    return install_qa_backend(monkeypatch, responses=[])
