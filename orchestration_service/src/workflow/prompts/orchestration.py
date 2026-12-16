"""Loop 编排 Agent 的共享 prompt 视图。

运行时 system 消息提供可用 Agent 快照、渠道说明和当天日期。由
``append_current_date`` 把日期追加到末条消息，避免增加缓存断点。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from xml.sax.saxutils import escape, quoteattr

from agno.models.message import Message
from agno.utils.log import log_warning

from schema.agent_info import AgentInfo
from schema.task import TaskContext
from workflow.agent_filter import agent_priority


def build_available_agents_message(
    agents: list[AgentInfo],
    *,
    project: str | None = None,
    user_identifier: str | None = None,
) -> Message:
    """构造独立注入的可用智能体消息。

    将可复用、变更频率较低的 ``available_agents`` 从用户输入中拆出，
    作为单独的 system message 注入，提升前缀稳定性与 KV-cache 命中率。

    Args:
        agents: 当前已注册且启用的 agent 列表。
        project: 用户所属项目名，用于标注 ``priority``；None 时该项目档不命中。
        user_identifier: 用户标识（邮箱，含 ``@``），用于标注 ``priority``。

    Returns:
        Message: 注入到 ``additional_input`` 的 system 消息。
    """
    return Message(
        role="system",
        name="available_agents",
        content=_render_agents_xml(
            agents, project=project, user_identifier=user_identifier
        ),
    )


# 日期取业务口径的东8区（与节假日日历、计费分桶一致），不受服务器系统时区影响；
# Asia/Shanghai 无夏令时，固定 UTC+8 与真实时区等价。
_TZ_SHANGHAI = timezone(timedelta(hours=8))


def render_current_date_text(now: datetime | None = None) -> str:
    """渲染当天日期文本（东8区，粒度到日）。

    粒度只到"日"：提示词尾部必须在同一天内逐字稳定，否则同一会话每轮请求都会变化，
    多轮对话无法复用缓存。

    Args:
        now: 可注入的当前时刻（测试用）。缺省取当前 UTC 时间；naive 值按 UTC 解释。

    Returns:
        str: 形如 ``今天是 2026-09-23。`` 的单行文本。
    """
    reference = now or datetime.now(timezone.utc)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=timezone.utc)
    return f"今天是 {reference.astimezone(_TZ_SHANGHAI):%Y-%m-%d}。"


def append_current_date(messages: list[Message], now: datetime | None = None) -> None:
    """把当天日期追加到运行时 system 消息块的最末尾。

    原地修改末条消息的 ``content``：调用方传入的列表是本轮新建的（``arun`` 每轮重建
    ``additional_input``），不存在跨轮复用，因此无需返回值。

    续跑沿用已存储的运行时消息，除非对应的上下文需要重新装配。

    Args:
        messages: 本轮注入的 system 消息列表（按注入顺序，末条即提示词尾部）。
        now: 可注入的当前时刻（测试用），透传给 ``render_current_date_text``。

    Returns:
        None: 无返回值；``messages`` 为空时不做任何事。
    """
    if not messages:
        return
    target = messages[-1]
    content = getattr(target, "content", None)
    if not isinstance(content, str) or not content:
        # 当前所有注入块都是非空纯文本；出现结构化 content（多模态 block 数组）时不下手，
        # 避免破坏其结构，此时仅少一行日期，不影响其它内容。
        log_warning("注入当天日期失败：末条运行时 system 消息的 content 不是非空纯文本")
        return
    target.content = f"{content}\n{render_current_date_text(now)}"


def _render_user_info_xml(task_context: TaskContext) -> str:
    """渲染用户信息 XML。"""
    return "\n".join([
        "<userinfo>",
        f"  <project>{escape(task_context.project or '')}</project>",
        f"  <email>{escape(task_context.user_email)}</email>",
        "</userinfo>",
    ])

def _render_extra_info_xml(extra_data: dict) -> str:
    """渲染额外信息 XML。

    在每个子项前添加简短的语义说明，帮助编排 LLM 理解用户选择的资源的含义，
    从而在编排决策中正确利用这些信息。

    设计考量：
      - 语义说明使用 hint 属性而非独立标签，避免增加过多 token。
      - 知识库部分特别强调"用户期望从中检索信息"，引导 LLM 优先选择
        具备知识库检索能力的 agent。
    """
    lines = ["以下是用户在界面上主动选择/配置的附加资源，编排决策时必须考虑这些资源：", "<extra_info>"]
    has_content = False

    attachments = extra_data.get("attachments") or []
    if attachments:
        has_content = True
        lines.append('  <attachments hint="用户上传的附件，作为本次任务的输入材料。除非用户明确指定，你不应该直接读取附件内容。">')
        for attachment in attachments:
            attachment_name = ""
            if isinstance(attachment, dict):
                attachment_name = str(attachment.get("name", ""))
            if attachment_name:
                lines.append(f"    <file>{escape(attachment_name)}</file>")
        lines.append("  </attachments>")

    docsets = extra_data.get("bm_docsets") or []
    if docsets:
        has_content = True
        lines.append(
            '  <knowledge_bases hint="用户指定的知识库，用户期望在本次任务中查询或使用这些知识库中的知识，'
            '应优先考虑具备知识库检索能力的 agent">'
        )
        for docset in docsets:
            docset_name = ""
            if isinstance(docset, dict):
                docset_name = str(docset.get("name", ""))
            if docset_name:
                lines.append(f"    <knowledge_base>{escape(docset_name)}</knowledge_base>")
        lines.append("  </knowledge_bases>")

    # skills = extra_data.get("skills") or []
    # if skills:
    #     has_content = True
    #     lines.append("  <skills>")
    #     for skill in skills:
    #         skill_name = ""
    #         if isinstance(skill, dict):
    #             skill_name = str(skill.get("skill_name", ""))
    #         if skill_name:
    #             lines.append(f"    <skill>{escape(skill_name)}</skill>")
    #     lines.append("  </skills>")

    # knowledge = extra_data.get("knowledge") or {}
    # if isinstance(knowledge, dict) and knowledge:
    #     personal_workspace = str(knowledge.get("personal_space", ""))
    #     group_workspace = str(knowledge.get("group_space", ""))
    #     if personal_workspace or group_workspace:
    #         has_content = True
    #         lines.append('  <knowledge hint="涉及个人或团队知识工作区时需要的信息">')
    #         lines.append(
    #             f"    <personal_space>{escape(personal_workspace)}</personal_space>"
    #         )
    #         lines.append(f"    <group_space>{escape(group_workspace)}</group_space>")
    #         lines.append("  </knowledge>")

    lines.append("</extra_info>")
    if not has_content:
        return ""
    return "\n".join(lines)


def render_current_plan_xml(plan_detail: str) -> str:
    """渲染当前执行计划 XML 块。

    与 ``<userinfo>`` / ``<extra_info>`` 等运行时上下文块保持同一种结构：语义说明放在
    ``hint`` 属性里（同 ``<attachments hint=...>`` 的做法），块内只承载计划快照正文。

    正文由 ``TaskToolkit.format_plan_detail`` 生成，与 ``task_get_plan_tool`` 的输出
    共用同一份格式化逻辑；此处只负责套 XML 外壳，不再重写步骤字段的渲染规则，避免
    两处规则各自漂移。正文按元素文本转义，防止计划描述里的 ``<`` / ``&`` 破坏块边界。

    Args:
        plan_detail: 计划快照文本，逐行包含 plan_id、目标与各步骤状态。

    Returns:
        str: 形如 ``<current_plan hint="...">...</current_plan>`` 的 XML 块。
    """
    return "\n".join([
        '<current_plan hint="当前会话最新执行计划快照，含各步骤状态与候选 Agent。">',
        escape(plan_detail),
        "</current_plan>",
    ])


def _render_agents_xml(
    agents: list[AgentInfo],
    *,
    project: str | None = None,
    user_identifier: str | None = None,
) -> str:
    """渲染用于编排 prompt 的可用 agent XML 视图（单行属性式）。

    每个 agent 输出一行：``<agent id="..." name="..." priority="...">描述</agent>``。
    相比早期"每字段一对子标签"的多行嵌套，单行属性式把每员工的固定结构开销
    （标签与缩进）降到最低，同时逐行记录的边界依旧清晰，便于 LLM 把描述与
    ``id`` 一一对应；描述作为元素文本而非属性，体积与可读性都更优。

    - ``id`` 即 agent_id：模型须逐字复制进工具调用，执行期按白名单精确匹配；
    - ``name`` 是展示名（仅非空时输出）：用户在对话中用数字员工名称指代员工时，
      编排 LLM 据此把名称对应回同一 ``<agent>`` 的 ``id``；
    - ``priority``（high / normal / low，判定见 ``workflow.agent_filter.agent_priority``）
      只表达"该员工相对当前用户属于哪一档可见范围"，不暴露原始 ``visible_scope``——
      后者含他人邮箱与项目名，且模型据此也无法做出比运行期保底判定更优的选择。
      模型按该属性把候选排成高到低即可。

    选择 XML 是因为带引号的属性与标签边界能可靠切分记录，避免描述文本里出现
    分隔符类字符时产生歧义；这一点比去标签的行式组织更稳。

    Args:
        agents: 当前可用 agent 列表。
        project: 用户所属项目名，用于判定 ``priority``。
        user_identifier: 用户标识（邮箱，含 ``@``），用于判定 ``priority``。

    Returns:
        str: 精简后的 agent XML 文本，仅包含 ENABLED 状态的 agent。
    """
    enabled_agents = [agent for agent in agents if agent.status == 'ENABLED']

    lines = ['<available_agents>']

    if not enabled_agents:
        lines.append('</available_agents>')
        return "\n".join(lines)

    for agent in enabled_agents:
        priority = agent_priority(agent, project, user_identifier)
        # 展示名只在非空时输出：站点未下发（旧响应/本地测试员工）时不产生空属性，
        # 清单语义与引入本字段前一致（仅由子标签改为属性）。
        name_attr = f" name={quoteattr(agent.display_name)}" if agent.display_name else ""
        # 描述折叠为单行：真实数据存在含换行的描述，不折叠会破坏逐行记录的边界，
        # 连续空白同样折叠，对语义无损。id / 展示名交由 quoteattr 转义（属性值里的
        # 引号、换行会转成字符实体，不会截断行），描述作为文本用 escape 转义。
        description = " ".join(agent.description.split())
        lines.append(
            f'<agent id={quoteattr(agent.agent_id)}{name_attr} priority="{priority}">'
            f'{escape(description)}</agent>'
        )

    lines.append('</available_agents>')
    return "\n".join(lines)
