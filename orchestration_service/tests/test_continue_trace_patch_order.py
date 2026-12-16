# coding=utf-8
"""``agno_continue_trace_patch`` 安装顺序与范围的回归测试。

背景：首轮 trace ctx 的写入依赖本补丁的包装位于 ``AgnoInstrumentor`` **内层**。
instrumentor 的 ``aexecute_stream`` 每次 ``anext`` 之后先 detach 再 yield，
若把本补丁装在 instrumentor 之后（外层），``async for`` 拿到事件时
``get_current_span()`` 已是无效 span，``__lf_trace_ctx`` 写不进 metadata，
HITL 续跑会另起一条 trace（曾用 src/tmp/probe_patch_order.py 实测）。

因此本测试锁定三件事：
1. ``patch()`` 先于 ``instrument()`` 时，后台流式 run 把 trace ctx 写进 metadata；
2. 包装层次是 "instrumentor 在外、本补丁在内"；
3. 本补丁不再包装 agent 级 continue（上游 1.0.8+ 已原生包装，重复会多出同名 span）。

OTel 全局 provider 是进程级单例，同进程内其他用例会互相干扰（历史上因此改用
子进程）；这里同样在子进程里执行真实 workflow 并把结果 JSON 回传给父进程断言。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SRC_DIR = os.path.join(_REPO_ROOT, "src")

_E2E_SCRIPT = r'''
# coding=utf-8
import asyncio
import json
import sys

sys.path.insert(0, sys.argv[1])

# 生产顺序：补丁先装（wrap 在内层），再初始化 provider + instrumentor
import agno_continue_trace_patch

agno_continue_trace_patch.patch()

from agno.agent import Agent
from agno.db.base import SessionType
from agno.db.in_memory import InMemoryDb
from agno.models.base import Model
from agno.models.response import ModelResponse
from agno.workflow.step import Step
from agno.workflow.workflow import Workflow
from openinference.instrumentation.agno import AgnoInstrumentor
from opentelemetry import trace as trace_api
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)


class _MemExporter(SpanExporter):
    def __init__(self):
        self.spans = []

    def export(self, spans):
        self.spans.extend(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self):
        pass

    def force_flush(self, timeout_millis=30000):
        return True


provider = TracerProvider()
exporter = _MemExporter()
provider.add_span_processor(SimpleSpanProcessor(exporter))
trace_api.set_tracer_provider(provider)
AgnoInstrumentor().instrument(tracer_provider=provider)


class _FakeModel(Model):
    """极简模型：不发起网络请求，固定返回内容。"""

    def invoke(self, *args, **kwargs):
        return ModelResponse(content="ok")

    async def ainvoke(self, *args, **kwargs):
        return self.invoke(*args, **kwargs)

    def invoke_stream(self, *args, **kwargs):
        yield ModelResponse(content="ok")

    async def ainvoke_stream(self, *args, **kwargs):
        yield ModelResponse(content="ok")

    def _parse_provider_response(self, response, **kwargs):
        return response

    def _parse_provider_response_delta(self, delta, **kwargs):
        return delta


def _wrapper_files(fn):
    """自外向内列出 wrapt 包装器所在的源文件名。"""
    out = []
    while True:
        wrapper = getattr(fn, "_self_wrapper", None)
        if wrapper is None:
            return out
        out.append(wrapper.__code__.co_filename.replace("\\", "/").rsplit("/", 1)[-1])
        fn = getattr(fn, "__wrapped__", None)
        if fn is None:
            return out


SESSION_ID = "probe-continue-trace-order"


async def main():
    db = InMemoryDb()
    wf = Workflow(
        name="orchestration_workflow",
        db=db,
        steps=[Step(name="prepare", agent=Agent(model=_FakeModel(id="fake"), name="prep_agent"))],
    )

    # 与生产 /runs 一致：后台 + 流式
    async for _sse in wf.arun(
        input="hello",
        session_id=SESSION_ID,
        stream=True,
        stream_events=True,
        background=True,
    ):
        pass
    await asyncio.sleep(0.5)

    metadata = {}
    session = db.get_session(session_id=SESSION_ID, session_type=SessionType.WORKFLOW)
    if session is not None and session.runs:
        metadata = session.runs[-1].metadata or {}

    # 幂等：重复安装不得叠加包装器
    chain_before = _wrapper_files(Workflow._aexecute_stream)
    agno_continue_trace_patch.patch()
    chain_after = _wrapper_files(Workflow._aexecute_stream)

    import agno.agent._run as agent_run
    from types import SimpleNamespace
    from openinference.instrumentation.agno import _runs_wrapper

    from agno_continue_trace_patch import _wrap_wf_acontinue_stream

    # 用首轮落库的 traceparent 模拟一次续跑：驱动补丁的 continue 包装器，
    # 验证续跑 span 回首轮 trace、父级就是首轮 workflow 根 span。
    trace_ctx = metadata.get("__lf_trace_ctx") or ""
    paused = SimpleNamespace(
        session_state={},
        metadata={"__lf_trace_ctx": trace_ctx} if trace_ctx else {},
        run_id="resumed-run",
        user_id="user-1",
        step_requirements=[],
    )
    after_first_turn = len(exporter.spans)

    async def _fake_stream(*a, **k):
        yield SimpleNamespace(content="续跑完成")

    stream = _wrap_wf_acontinue_stream(
        _fake_stream,
        wf,
        (),
        {
            "session": SimpleNamespace(session_id=SESSION_ID),
            "workflow_run_response": paused,
        },
    )
    async for _event in stream:
        pass

    continue_spans = [
        s for s in exporter.spans[after_first_turn:] if s.name.endswith(".acontinue_run_stream")
    ]
    continue_span = continue_spans[0] if continue_spans else None
    continue_session_id = (
        dict(continue_span.attributes or {}).get("session.id") if continue_span else None
    )
    continue_parent_id = (
        f"{continue_span.parent.span_id:016x}" if continue_span and continue_span.parent else None
    )

    print("__RESULT__" + json.dumps({
        "spans": [
            {
                "name": s.name,
                "trace_id": f"{s.context.trace_id:032x}",
                "parent_id": f"{s.parent.span_id:016x}" if s.parent else None,
            }
            for s in exporter.spans
        ],
        "metadata_has_ctx": "__lf_trace_ctx" in metadata,
        "aexecute_stream_wrappers": chain_before,
        "wrappers_stable": chain_before == chain_after,
        "agent_continue_wrappers": _wrapper_files(agent_run._acontinue_run),
        "loop_strip": list(_runs_wrapper._run_arguments({"session_id": "s1:loop"})),
        "continue_span_found": continue_span is not None,
        "continue_trace_id": (
            f"{continue_span.context.trace_id:032x}" if continue_span else None
        ),
        "continue_parent_id": continue_parent_id,
        "continue_session_id": continue_session_id,
        "first_turn_trace_id": next(
            (f"{s.context.trace_id:032x}" for s in exporter.spans
             if s.name == "orchestration_workflow._aexecute_stream"),
            None,
        ),
        "first_turn_root_id": next(
            (f"{s.context.span_id:016x}" for s in exporter.spans
             if s.name == "orchestration_workflow._aexecute_stream"),
            None,
        ),
    }, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
'''


_RESULT: dict | None = None


def _run_e2e():
    """在隔离进程里跑真实 workflow，返回结果 JSON（进程内只跑一次，三个用例共用）。

    脚本经 ``python -c`` 传入而不是落盘：部分受限环境（临时目录不可写）下
    连 pytest 的 ``tmp_path`` 都建不出来，子进程只依赖内存 DB，无需临时文件。
    """
    global _RESULT
    if _RESULT is not None:
        return _RESULT

    proc = subprocess.run(
        [sys.executable, "-c", _E2E_SCRIPT, _SRC_DIR],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=_SRC_DIR,
    )
    marker = "__RESULT__"
    for line in reversed(proc.stdout.splitlines()):
        if line.startswith(marker):
            _RESULT = json.loads(line[len(marker):])
            return _RESULT
    raise AssertionError(
        f"e2e 子进程未输出结果（exit={proc.returncode}）\n"
        f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )


def test_first_turn_writes_trace_ctx_and_stays_in_one_trace():
    """补丁先于 instrumentor 安装：trace ctx 落 metadata，所有 span 同一 trace。"""
    result = _run_e2e()

    assert result["metadata_has_ctx"], "首轮 trace ctx 未写入 run metadata，HITL 续跑会断链"
    assert len({span["trace_id"] for span in result["spans"]}) == 1, (
        f"span 落散到多个 trace: {result['spans']}"
    )


def test_wrapper_order_instrumentor_outermost():
    """包装层次：instrumentor 在外层，本补丁在内层（首轮写 ctx 的硬依赖）。"""
    result = _run_e2e()
    wrappers = result["aexecute_stream_wrappers"]

    assert wrappers == ["_workflow_wrapper.py", "agno_continue_trace_patch.py"], (
        f"包装顺序不符合预期（应为 instrumentor 外层、补丁内层）: {wrappers}"
    )
    assert result["wrappers_stable"], "重复调用 patch() 叠加了包装器"
    assert result["loop_strip"] == [["session.id", "s1"]], (
        f"instrumentor 的 session.id 未剥离 :loop 后缀: {result['loop_strip']}"
    )


def test_agent_continue_not_wrapped_by_patch():
    """agent 级 continue 由 instrumentor 原生包装，本补丁不再重复包一层。"""
    result = _run_e2e()

    assert "agno_continue_trace_patch.py" not in result["agent_continue_wrappers"]


def test_continue_span_rejoins_first_turn_trace():
    """续跑 span 回首轮 trace，父级是首轮 workflow 根 span，session.id 已剥后缀。"""
    result = _run_e2e()

    assert result["continue_span_found"], "续跑包装器没有产出 CHAIN span"
    assert result["continue_trace_id"] == result["first_turn_trace_id"], (
        "续跑 span 没有回首轮 trace（HITL 链路又断了）"
    )
    assert result["continue_parent_id"] == result["first_turn_root_id"], (
        "续跑 span 的父级不是首轮 workflow 根 span"
    )
    assert result["continue_session_id"] == "probe-continue-trace-order"
