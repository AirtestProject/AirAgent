# coding=utf-8
"""会话信息工具集。

供主 Agent 获取当前会话的运行元信息：
  - ``get_current_session_id``：返回当前会话的 session_id。

设计考量：
  - 独立小模块而非并入现有 Toolkit，保持"计划编排 / 子 Agent 调用"等模块的内聚。
  - session_id 由 agno 框架通过 ``RunContext`` 自动注入（参数类型注解为
    ``RunContext`` 时不进入工具 schema，LLM 无需也无法传参）。
"""

from __future__ import annotations

from agno.run import RunContext
from agno.tools.toolkit import Toolkit
from agno.utils.log import log_warning


class SessionInfoTools(Toolkit):
    """会话信息工具集，供主 Agent（LoopOrchestrationAgent）挂载。"""

    def __init__(self) -> None:
        """初始化工具集并注册工具。"""
        super().__init__(
            name="session_info_tools",
            tools=[self.get_current_session_id],
        )

    def get_current_session_id(self, run_context: RunContext) -> str:
        """获取当前会话的 session_id。

        当任务需要引用当前会话标识（如查询会话附件、调用会带会话参数的接口、
        或用户主动询问会话 ID）时使用本工具。

        Args:
            run_context: agno 运行上下文（框架自动注入，LLM 不可见）。

        Returns:
            str: 当前会话的 session_id；无法获取时返回失败说明文本。
        """
        session_id = getattr(run_context, "session_id", None)
        if not session_id:
            log_warning("get_current_session_id: run_context 中缺少 session_id")
            return "[获取失败] 当前运行上下文中不存在 session_id。"
        return str(session_id).split(':', maxsplit=1)[0]
