# coding=utf-8
"""会话标题生成 Agent：根据对话内容生成简洁的中文会话标题，需保留单号等关键标识。

设计考量：
  - 与 result_format_agent 模式一致，使用无状态轻量 Agent，不挂载工具、不启用历史。
  - 不使用 SessionSummaryManager，原因是其 structured output 格式
    （SessionSummaryResponse）会干扰标题纯文本输出，难以精确控制。
  - 独立 Agent 通过精简的系统提示词直接生成标题文本，可预期性更高。
"""

from __future__ import annotations

from agno.agent import Agent
from agno.run.base import RunStatus
from agno.utils.log import log_warning

from billing.models import TITLE_AGENT_SCOPE
from billing.service import record_run_usage
from configuration import get_active_config
from models import build_title_model


_TITLE_AGENT_ID = "session_title_agent"
_DESCRIPTION = "你是一个会话标题生成器，根据对话内容生成简洁的中文会话标题。"
_NO_TITLE_SENTINEL = "NO_TITLE"
_TITLE_MAX_LENGTH = 255

# 标题长度按"字符权重"计：每个汉字算 2，数字/英文字母/符号算 1，总权重不超过 24。
# 这样既能容纳主题描述（汉字），又能完整保留单号等关键标识（字母+数字），
# 单独用"汉字数"或"字符数"上限都会导致单号被截断或主题被挤压。
_TITLE_MAX_WEIGHT = 24

_INSTRUCTIONS = (
    "生成一个简洁的中文会话标题，能完整反映本次对话的主题或目标。\n"
    "要求：\n"
    f"- 长度上限按字符权重计：每个汉字算 2，数字、英文字母、符号各算 1，总权重不超过 {_TITLE_MAX_WEIGHT}\n"
    "- 直接输出标题文本，不加任何引号、标点前缀或解释\n"
    "- 标题应足够清晰，以便用户在列表中能快速识别该会话\n"
    "- 必须保留用户输入中出现的工单号、单号、编号、ID 等关键标识信息（如需求/缺陷编号），"
    "不得省略或改写其字符；在长度上限内优先保证这些标识完整，再精简主题描述\n"
    "- 若同时存在多个关键标识，保留其中最具代表性的即可\n"
    f"- 仅当助手回复存在时：如果助手回复表明任务执行失败、访问超时、发生错误、无有效结果、"
    f"仅表达无法处理或仅让用户稍后重试，输出 `{_NO_TITLE_SENTINEL}`\n"
    f"- 只有在助手回复代表一次正常完成、且存在明确主题时，才生成标题；输出 `{_NO_TITLE_SENTINEL}` 时不要附加任何解释\n"
    "好的标题示例：\n"
    "- #123456 自动化测试\n"
    "- BUG单123456原因分析\n"
    "- 春节活动策划案分析\n"
    "不好的标题：\n"
    "- 内容分析 （过于宽泛）\n"
    "- 对进入测试状态的需求单123456进行自动化测试 （过长）\n"
    "- 自动化测试需求 （缺乏关键信息）\n"
    "- 测试任务超时 （反应了执行结果，而不是任务目标）\n"
)


def _normalize_session_title(title: str) -> str | None:
    """规范化标题文本。

    Args:
        title: 模型生成的原始标题文本。

    Returns:
        清洗后的标题；为空时返回 None。

    说明：模型输出仍需经过长度兜底，避免异常输出越过数据库字段边界。长度上限已在提示词中通过字符权重约束（见
    ``_TITLE_MAX_WEIGHT``），代码仍会在保存前执行 255 字符的最终兜底。
    """
    normalized = title.strip().strip("\"'“”‘’")
    if not normalized:
        return None
    if normalized.upper() == _NO_TITLE_SENTINEL:
        return None
    return normalized[:_TITLE_MAX_LENGTH]


def _title_from_run_result(result: object) -> str | None:
    """只从成功的 Agno 运行结果提取标题，拒绝错误文本。"""
    status = getattr(result, "status", None)
    if status != RunStatus.completed:
        log_warning(f"session_title_generation_not_completed, status={status}")
        return None
    return _normalize_session_title(getattr(result, "content", None) or "")


def build_session_title_agent() -> Agent:
    """构建会话标题生成 Agent。

    Returns:
        无状态的标题生成 Agent 实例，每次调用独立，不携带历史。
    """
    config = get_active_config()
    return Agent(
        name="SessionTitleAgent",
        description=_DESCRIPTION,
        instructions=_INSTRUCTIONS,
        model=build_title_model(),
        structured_outputs=False,
        use_instruction_tags=True,
        retries=0,
        debug_mode=config.debug_mode,
        tools=[],
    )


async def record_title_usage(
    *,
    result: object,
    session_id: str | None,
    workflow_run_id: str | None,
    real_user_id: str | None = None,
) -> None:
    """把标题 Agent 一次 run 的用量交给计费门面记账（run 级粒度、scope=title_agent）。

    本函数只提供业务上下文（scope / agent_id / 发起人维度）与框架 `RunOutput`；
    metrics 提取、代表模型选择、价格预热与落库都在 ``billing`` 包内实现。记账失败
    不抛错，不影响标题生成。
    """
    await record_run_usage(
        result,
        scope=TITLE_AGENT_SCOPE,
        agent_id=_TITLE_AGENT_ID,
        session_id=session_id,
        workflow_run_id=workflow_run_id,
        # project / email 优先用 real_user_id（``{project}_{email}``）拆分，
        # 避免落库时反查被硬编码污染的 ``agno_sessions.user_id``。
        real_user_id=real_user_id,
    )


def _build_direct_worker_context(direct_worker_info: dict | None) -> str:
    """将直连数字员工信息拼成 prompt 上下文片段。

    Args:
        direct_worker_info: 直连数字员工信息，至少包含 ``name``（名称）与
            ``description``（功能描述）字段；为 None 或无有效内容时返回空串。

    Returns:
        拼好的上下文片段；无有效信息时返回空字符串。
    """
    if not direct_worker_info:
        return ""
    name = (direct_worker_info.get("name") or "").strip()
    description = (direct_worker_info.get("description") or "").strip()
    # 名称与功能至少存在其一才有意义，避免拼出"数字员工名称：，功能："
    # 这样的空上下文。
    if not name and not description:
        return ""
    return (
        f"当前直连数字员工名称：{name or '未知'}\n"
        f"当前直连数字员工功能：{description or '未知'}\n"
    )


async def generate_session_title(
    user_input: str,
    assistant_response: str,
    *,
    session_id: str | None = None,
    workflow_run_id: str | None = None,
    real_user_id: str | None = None,
    direct_worker_info: dict | None = None,
) -> str | None:
    """根据用户输入和首轮 LLM 回复生成正式会话标题。

    Args:
        user_input: 用户的原始输入文本。
        assistant_response: 首轮 LLM 回复文本。
        session_id: 父会话 ID，用于 token 开销记账（缺失时跳过记账）。
        workflow_run_id: 关联的 OrchestrationWorkflow run ID，用于按 workflow 维度关联开销。
        real_user_id: 会话发起人标识（格式 ``{project}_{email}``），用于拆分
            project / email 记账维度。
        direct_worker_info: 直连数字员工信息（含名称、功能描述），
            仅在项目直连数字员工时传入，供标题生成参考；非直连场景传入 None。

    Returns:
        生成的标题字符串；若 LLM 判断该轮回复主要是在表达失败、报错、超时
        或未实际完成任务，则返回 None。
    """
    try:
        agent = build_session_title_agent()
        worker_context = _build_direct_worker_context(direct_worker_info)
        prompt = (
            f"{worker_context}"
            f"用户输入：{user_input}\n\n"
            f"助手回复：{assistant_response}"
        )
        # 透传主会话 session_id：标题 Agent 无 db、无状态，但若不传 session_id，
        # agno 的 _initialize_session(None) 会现场生成随机 UUID 并作为本次 run 的
        # session_id，被 AgnoInstrumentor 上报到 langfuse 后会形成一个与主会话完全
        # 无关的 session。传入主会话 session_id 使标题 trace 归入主会话。
        result = await agent.arun(prompt, stream=False, session_id=session_id)
        await record_title_usage(
            result=result,
            session_id=session_id,
            workflow_run_id=workflow_run_id,
            real_user_id=real_user_id,
        )
        return _title_from_run_result(result)
    except Exception:
        return None


async def generate_temporary_session_title(
    user_input: str,
    *,
    session_id: str | None = None,
    workflow_run_id: str | None = None,
    real_user_id: str | None = None,
    direct_worker_info: dict | None = None,
) -> str | None:
    """根据用户输入生成首轮临时会话标题。

    Args:
        user_input: 用户的原始输入文本。
        session_id / workflow_run_id: 同 ``generate_session_title``，用于 token 记账。
        real_user_id: 同 ``generate_session_title``，用于拆分 project / email 记账维度。
        direct_worker_info: 直连数字员工信息（含名称、功能描述），
            仅在项目直连数字员工时传入，供标题生成参考；非直连场景传入 None。

    Returns:
        生成的临时标题；失败时返回 None。
    """
    try:
        agent = build_session_title_agent()
        worker_context = _build_direct_worker_context(direct_worker_info)
        prompt = f"{worker_context}用户输入：{user_input}"
        # 同 generate_session_title：透传主会话 session_id 供 langfuse 归组，
        # 避免首轮临时标题在 langfuse 上产生与主会话无关的随机 session。
        result = await agent.arun(prompt, stream=False, session_id=session_id)
        await record_title_usage(
            result=result,
            session_id=session_id,
            workflow_run_id=workflow_run_id,
            real_user_id=real_user_id,
        )
        return _title_from_run_result(result)
    except Exception:
        return None
