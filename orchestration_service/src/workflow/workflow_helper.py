"""OrchestrationWorkflow 的通用输入/输出解析辅助函数。

从 ``orchestration_workflow.py`` 抽出的无状态工具集，覆盖四类关注点：
  - workflow run / 用户标识提取（``current_workflow_run_id`` / ``extract_real_user_id``）；
  - workflow 输入规范化（``get_task_context`` / ``extract_user_input``）；
  - step 输出解析为声明模型（``read_step_model`` / ``parse_output_model``）；
  - LLM 输出的文本提取（``extract_text_content``）。

全部函数不依赖 Workflow 实例状态，可独立测试与复用。
"""

from __future__ import annotations

import json
from typing import Any, Mapping, TypeVar
from uuid import uuid4

from agno.workflow.types import StepInput
from pydantic import BaseModel

from schema.task import InputPart, TaskContext

TModel = TypeVar("TModel", bound=BaseModel)


def current_workflow_run_id(workflow_session: Any) -> str | None:
    """从 ``workflow_session.runs`` 取最近一条 run 的 run_id。

    OrchestrationWorkflow 的 step executor 没有直接拿到当前 run_id 的官方 API，
    workflow_session.runs 在 step 执行期间最后一条永远是当前正在跑的 run（agno 框架
    在 run 开始时就 append 了占位 WorkflowRunOutput）。

    Returns:
        当前 workflow run_id；session 缺失或 runs 为空时返回 None。
    """
    if workflow_session is None:
        return None
    runs = getattr(workflow_session, "runs", None) or []
    if not runs:
        return None
    last = runs[-1]
    return getattr(last, "run_id", None)


def extract_real_user_id(state: Any) -> str | None:
    """从 session_state（或其副本）中提取会话级真实用户标识。

    会话发起人标识格式为 ``{项目名}_{邮箱}``，是可见性判定与计费维度的权威来源
    （与 ``get_visibility_user_id`` 同源）。非字符串或空值时视为未提供。

    Args:
        state: session_state 字典（任意类型，非映射时视为未提供）。

    Returns:
        str | None: 用户标识；未提供时返回 None。
    """
    if not isinstance(state, Mapping):
        return None
    value = state.get("real_user_id")
    if isinstance(value, str) and value:
        return value
    return None


def get_task_context(step_input: StepInput) -> TaskContext:
    """把 ``step_input.input`` 规范化为 ``TaskContext``。

    兼容四种输入形态：``TaskContext`` 实例（多轮续跑）、其他 ``BaseModel``、dict、
    纯文本 str（首轮对话）。str 输入会物化 trace_id / request_id 并缓存进
    ``session_data["task_context"]``，使同一会话内多轮 run 的请求标识保持稳定。

    Args:
        step_input: agno 框架传入的步骤输入。

    Returns:
        TaskContext: 规范化后的任务上下文。

    Raises:
        ValueError: 输入类型不受支持时抛出。
    """
    payload = step_input.input
    if isinstance(payload, TaskContext):
        return payload
    if isinstance(payload, BaseModel):
        return TaskContext.model_validate(payload.model_dump(mode="json"))
    if isinstance(payload, dict):
        return TaskContext.model_validate(payload)
    if isinstance(payload, str):
        workflow_session = step_input.workflow_session
        additional_data = step_input.additional_data or {}
        session_data = getattr(workflow_session, "session_data", None) or {}
        task_context_cache = session_data.setdefault("task_context", {})
        trace_id = (
            additional_data.get("trace_id")
            or task_context_cache.get("trace_id")
            or f"trace_{uuid4().hex[:8]}"
        )
        request_id = (
            additional_data.get("request_id")
            or task_context_cache.get("request_id")
            or f"req_{uuid4().hex[:8]}"
        )
        if workflow_session is not None:
            workflow_session.session_data = session_data
        task_context_cache.update(
            {
                "trace_id": trace_id,
                "request_id": request_id,
            }
        )
        user_id = session_data.get("session_state", {}).get('real_user_id', getattr(workflow_session, "user_id", None))
        return TaskContext(
            trace_id=trace_id,
            request_id=request_id,
            session_id=getattr(workflow_session, "session_id", None),
            user_id=user_id,
            source="chat",
            inputs=[InputPart(type="text", text=payload)],
            metadata=additional_data,
        )
    raise ValueError(f"unsupported workflow input type: {type(payload)}")


def extract_user_input(run_input: Any) -> str:
    """从 WorkflowRunOutput.input 中提取用户原始请求文本。

    run_input 可能是以下类型之一：
      - TaskContext 实例（运行时内存中的对象）
      - dict（从存储反序列化后的字典）
      - str（框架直接存储的字符串）
      - None

    Args:
        run_input: 上一轮 run 的 input 字段。

    Returns:
        用户请求文本；提取失败时返回空字符串。
    """
    if run_input is None:
        return ""

    # 运行时内存中的 TaskContext 对象
    if isinstance(run_input, TaskContext):
        texts = [
            part.text.strip()
            for part in run_input.inputs
            if part.type == "text" and part.text
        ]
        return "\n".join(texts)

    # 从存储反序列化后的 dict（TaskContext.model_dump() 的结果）
    if isinstance(run_input, dict):
        inputs = run_input.get("inputs", [])
        texts = []
        for part in inputs:
            if isinstance(part, dict) and part.get("type") == "text":
                text = part.get("text", "")
                if text and text.strip():
                    texts.append(text.strip())
        return "\n".join(texts)

    # 兜底：直接转字符串
    return str(run_input).strip()


def get_visibility_user_id(
    step_input: StepInput,
    task_context: TaskContext,
) -> str | None:
    """优先使用上游透传的真实用户 ID 做智能体可见性判断。"""
    workflow_session = getattr(step_input, "workflow_session", None)
    session_data = getattr(workflow_session, "session_data", None) or {}
    session_state = session_data.get("session_state", {})
    if isinstance(session_state, dict):
        real_user_id = session_state.get("real_user_id")
        if isinstance(real_user_id, str) and real_user_id:
            return real_user_id
    return task_context.user_id


def read_step_model(
    step_input: StepInput,
    step_name: str,
    model_cls: type[TModel],
) -> TModel:
    """读取指定步骤的输出并解析为声明模型；步骤未执行时抛 ValueError。"""
    output = step_input.get_step_output(step_name)
    if output is None:
        raise ValueError(f"missing step output: {step_name}")
    return parse_output_model(output.content, model_cls)


def parse_output_model(run_output: Any, model_cls: type[TModel]) -> TModel:
    """把 step 输出内容解析为指定的 pydantic 模型。

    兼容多种内容形态：模型实例、其他 BaseModel（先 dump 再校验）、dict、
    JSON 字符串（含 markdown 围栏包裹的 JSON）。均不匹配时抛 ValueError。
    """
    content = getattr(run_output, "content", run_output)
    if isinstance(content, model_cls):
        return content
    if isinstance(content, BaseModel):
        return model_cls.model_validate(content.model_dump(mode="json"))
    if isinstance(content, dict):
        return model_cls.model_validate(content)
    if isinstance(content, str):
        if content.startswith('```') and content.endswith('```'):
            start_idx = content.find('{')
            end_idx = content.rfind('}')
            content = content[start_idx:end_idx+1]
        try:
            return model_cls.model_validate_json(content)
        except Exception:  # noqa: BLE001
            loaded = json.loads(content)
            return model_cls.model_validate(loaded)
    raise ValueError(f"unsupported run output content type: {type(content)}")


def extract_text_content(run_output: Any) -> str:
    """从 LLM 输出中提取文本内容。

    处理 agno 框架可能返回的多种类型：
      - str：直接返回
      - 带 .content 属性的对象（RunOutput 等）：递归提取 content
      - dict：尝试取 "content" 键
      - 其他：转为字符串

    Args:
        run_output: LLM 的原始输出。

    Returns:
        提取出的文本内容。
    """
    content = getattr(run_output, "content", run_output)
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, dict):
        return str(content.get("content", content)).strip()
    if content is None:
        return ""
    return str(content).strip()
