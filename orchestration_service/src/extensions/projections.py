"""独立于原请求的出站投影；用于历史查询、远程发送、checkpoint 和新会话分支。

宿主先把框架对象映射为下列有限文档，再把成功返回的副本映射回框架。
投影不修改源对象；异常必须阻止保存或交付，不能回退原始数据。
"""

from copy import deepcopy
from dataclasses import dataclass, field
from enum import StrEnum
from inspect import isawaitable
from typing import Any

from agno.models.message import Message

from extensions.contracts import RunIdentity
from extensions.registry import Registry


class StateProjection(StrEnum):
    """各边界须显式调用；CHECKPOINT 表示本次生成或恢复的候选，不是源历史。"""

    REMOTE = "remote"
    EXPORT = "export"
    FORK = "fork"
    CHECKPOINT = "checkpoint"


@dataclass
class RunDocument:
    """可加工的运行历史；宿主负责提取消息、状态和内嵌员工运行，不提供鉴权对象。"""

    session_state: dict[str, Any] = field(default_factory=dict)
    messages: list[Message] = field(default_factory=list)
    children: list["RunDocument"] = field(default_factory=list)
    key: str | None = None


@dataclass
class SessionDocument:
    """新分支或 checkpoint 候选；未列出的框架指标和普通历史由宿主原样保留。"""

    session_data: dict[str, Any] = field(default_factory=dict)
    runs: list[RunDocument] = field(default_factory=list)


class ProjectionProvider:
    """无请求状态的投影提供者；历史读取也能独立构造并调用。"""

    def data(
        self, value: dict | list, target: StateProjection, identity: RunIdentity,
    ):
        """同步加工并返回状态或 API 结果；未命中返回 None，不得就地修改入参。"""

    async def history(
        self, document: SessionDocument, target: StateProjection, identity: RunIdentity,
    ) -> None:
        """加工保存前的完整候选；能力按 runs/children 遍历私有消息及状态。

        会话分叉与 checkpoint 恢复都经此剔除能力注入、不应继承的消息。
        """

    def applies(self, target: StateProjection) -> bool:
        """声明参与的边界；历史加工可限定为会话分叉，数据加工始终同步。"""
        return True


_providers: Registry[ProjectionProvider] = Registry(
    {"data": False, "history": None}, partial=True,
)
register = _providers.register
unregister = _providers.unregister
registered = _providers.registered
keys = _providers.keys
freeze = _providers.freeze
reset = _providers.reset


async def project_history(
    document: SessionDocument, target: StateProjection, identity: RunIdentity,
) -> SessionDocument:
    """在新副本上加工后返回；全部加工成功后宿主才能保存候选会话。"""
    candidate = deepcopy(document)
    for provider in _applicable(target):
        handler = getattr(provider, "history", None)
        if handler is None:
            continue
        result = handler(candidate, target, identity)
        if isawaitable(result):
            await result
    return candidate


def _applicable(target):
    """同步和异步边界使用同一注册集合与声明顺序。"""
    return tuple(
        provider for provider in registered()
        if getattr(provider, "applies", lambda value: True)(target)
    )


def project_data_sync(value, target=StateProjection.EXPORT, identity=RunIdentity()):
    """同步调用数据投影链；提供者返回新值，未命中时原对象不做复制。"""
    for provider in _applicable(target):
        handler = getattr(provider, "data", None)
        if handler is None:
            continue
        projected = handler(value, target, identity)
        if projected is not None:
            value = projected
    return value


async def project_session(session, target, identity):
    """将宿主独立副本映射为有限文档，全部加工成功后回写并保留框架其他字段。"""
    pairs = {}

    def document(run):
        """只映射声明的状态、消息和内嵌运行，不复制连接或运行指标。"""
        key = str(len(pairs))
        pairs[key] = run
        result = RunDocument(
            key=key,
            session_state=getattr(run, "session_state", None) or {},
            messages=getattr(run, "messages", None) or [],
            children=[
                document(child)
                for child in getattr(run, "step_executor_runs", None) or []
            ],
        )
        return result

    original = SessionDocument(
        session_data=session.session_data or {},
        runs=[document(run) for run in session.runs or []],
    )
    projected = await project_history(original, target, identity)

    def flatten(runs):
        """按与构造相同的后序遍历回写，拒绝擅自删除宿主运行记录。"""
        for run in runs:
            yield from flatten(run.children)
            yield run

    documents = list(flatten(projected.runs))
    if len(documents) != len(pairs) or {item.key for item in documents} != set(pairs):
        raise ValueError("历史投影不能增删宿主运行记录")
    session.session_data = projected.session_data
    for candidate in documents:
        run = pairs[candidate.key]
        if hasattr(run, "session_state"):
            run.session_state = candidate.session_state
        if getattr(run, "messages", None) is not None:
            run.messages = candidate.messages
    return session
