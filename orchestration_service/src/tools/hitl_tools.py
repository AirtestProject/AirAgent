"""HITL (Human-in-the-Loop) 工具集。

替代 agno 自带的 ``UserControlFlowTools``，通过强约束的 Pydantic 参数 schema，
显著降低主 Agent 调用 ``get_user_input`` 时传入空字段或 None 字段的概率。

## 设计背景

agno 自带 ``get_user_input`` 的参数声明为 ``list[dict]``，agno 据此生成的
function-calling JSON Schema 极为宽松（仅 ``type=array, items=object``），
没有 ``required`` 字段、没有 ``minLength``、没有 ``enum`` 约束，导致 LLM 经常
传入：

- ``[{}]``
- ``[{"field_name": None, "field_description": None, "field_type": "str"}]``
- ``[]``

仅靠 system prompt 提醒效果有限。

## 防护机制

1. **Schema 层（首要防线）**：用 ``UserInputField`` Pydantic 模型替代裸 dict，
   agno 会把 Pydantic schema 嵌入到 LLM 看到的 function-calling 参数定义中，
   附带 ``required``、``minLength``、``enum`` 等强约束。多数主流模型在看到
   这些约束后会严格遵守。

2. **运行时层（兜底防线）**：函数入口处再次校验，对空数组等 agno 未拦截的
   异常输入返回明确的错误字符串而非抛异常，让 LLM 在下一轮自纠后重试。

## agno 内部机制说明

agno 在 ``agno/models/base.py:2342`` 硬编码检测函数名 ``"get_user_input"``
和参数 ``user_input_fields`` 来触发自动 pause：

```python
if fc.function.name == "get_user_input" and fc.arguments and fc.arguments.get("user_input_fields"):
    ...  # 直接构造 paused_tool_executions，绕过函数体
```

这意味着：
- 当 ``user_input_fields`` 为空数组时，``fc.arguments.get(...)`` 落入 falsy
  分支，agno 不会触发 pause，转而调用本函数 → Pydantic 校验生效；
- 当 ``user_input_fields`` 非空但内部 dict 含 None 值时，agno 直接 pause，
  本函数不会被调用，**只能依赖 schema 层约束**。

为保持下游工作流（``orchestration_workflow._normalize_executor_requirement``）
对工具名 ``get_user_input`` 的兼容性，本工具刻意保持同名。
"""

from __future__ import annotations

from textwrap import dedent
from typing import Literal, Optional

from agno.tools.toolkit import Toolkit
from agno.tools.user_feedback import UserFeedbackTools
from pydantic import BaseModel, Field, field_validator


class UserInputField(BaseModel):
    """``get_user_input`` 工具单个字段的强约束 schema。

    通过 Pydantic v2 的字段约束让 agno 生成的 LLM 工具参数 JSON Schema 带上
    ``required`` 列表、``minLength`` 限制以及 ``field_type`` 的枚举值，
    从源头降低 LLM 传入空值或 None 的概率。
    """

    field_name: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description=(
            "字段名，必须为非空、可读的中文或英文短语；"
            "示例：'目标城市'、'file_path'、'订单编号'"
        ),
    )
    field_type: Literal["str", "int", "float", "bool", "list", "dict"] = Field(
        ...,
        description=(
            "字段的 Python 类型名，仅允许枚举值之一；"
            "字符串使用 'str'、整数使用 'int'、浮点数使用 'float'、"
            "布尔使用 'bool'、列表使用 'list'、对象使用 'dict'"
        ),
    )
    field_description: str = Field(
        ...,
        min_length=5,
        max_length=200,
        description=(
            "字段含义的清晰描述，至少 5 个字符，向用户说明此处应填什么；"
            "示例：'需要查询天气的目标城市的中文名称'"
        ),
    )

    # ------------------------------------------------------------------
    # 校验器
    # ------------------------------------------------------------------

    @field_validator("field_name", "field_description", mode="before")
    @classmethod
    def _reject_none_or_blank(cls, value):
        """显式拒绝 None 与空白字符串。

        Pydantic 默认会把 ``None`` 报成类型错误，提示信息不直观；
        在 ``before`` 阶段统一转换可让错误信息对 LLM 更友好。

        Args:
            value: 待校验的原始值。

        Returns:
            原始值（去除首尾空白）。

        Raises:
            ValueError: 当输入为 None 或纯空白时。
        """
        if value is None:
            raise ValueError(
                "不能为 None；请提供有意义的非空字符串"
            )
        if isinstance(value, str) and not value.strip():
            raise ValueError(
                "不能为空字符串或仅含空白字符；请提供有意义的内容"
            )
        return value


class StructuredUserFeedbackTools(UserFeedbackTools):
    """为主 Agent 提供有限选项的用户确认工具及使用说明。"""

    DEFAULT_INSTRUCTIONS = dedent(
        """\
        用户必须在多个实质不同的方向中选择，或需要确认具体选择时，调用 `ask_user`。
        不要用普通文本列举选项追问。`questions` 至少包含一个问题，每个问题提供 2–4 个选项。
        每个选项提供 1–5 词的 `label`，可附 `description`。`header` 最多 12 个字符，
        `question` 必须以问号结尾。单选的选项应互斥，多选的选项可以重叠。
        无法用 2–4 个选项覆盖时，改为请求开放式输入。用户答复后继续，不重复已完成步骤。
        """
    )


class StrictUserControlFlowTools(Toolkit):
    """替代 ``agno.tools.user_control_flow.UserControlFlowTools`` 的严格版本。

    ## 与 agno 原生工具的差异

    - 参数 schema 由裸 ``list[dict]`` 升级为 ``list[UserInputField]``，
      LLM 看到的 JSON Schema 带 ``required``/``minLength``/``enum`` 约束。
    - 函数入口处对空数组等异常输入返回明确错误字符串，触发 LLM 自纠重试。
    - 工具名保持为 ``get_user_input``，与 agno 内部 pause 检测和下游工作流
      兼容，无需改动 ``orchestration_workflow`` 等消费方。
    """

    DEFAULT_INSTRUCTIONS = dedent(
        """\
        只有缺少关键执行信息且无法从上下文推断时，才调用 `get_user_input` 获取开放式信息。
        收到用户答复后，基于恢复的完整上下文继续，不重复已完成步骤。

        ## 强制规则
        1. 当需要用户填写信息时，**绝对不要**用文本回复来追问用户。
           错误：回复"请问你想了解哪个城市？" → 正确：调用 `get_user_input` 传入字段
        2. `user_input_fields` **绝不能**为空数组 `[]`，至少需要 1 个字段。
        3. 每个字段对象必须**完整提供** 3 个键，且任何值都不允许为 null：
           - `field_name`：非空字段名（1-64 字符）
           - `field_type`：仅允许 "str" / "int" / "float" / "bool" / "list" / "dict"
           - `field_description`：≥ 5 个字符的清晰描述，告诉用户该填什么
        4. 正确格式示例：
           [{"field_name": "目标城市", "field_type": "str",
             "field_description": "需要查询天气的城市中文名称"}]
        5. **不要捏造信息**；如果你没有某个信息，必须通过本工具向用户获取。
        6. **仅包含继续执行所必需的字段**，不要重复询问已有信息。

        ## 触发条件
        - 缺少完成任务的必要信息（URL、文件路径、明确参数等）
        - 子任务结果指出需要用户补充输入
        - 用户意图不明确且需要开放式信息补充（不是有限选项类）
        """
    )

    def __init__(
        self,
        instructions: Optional[str] = None,
        add_instructions: bool = True,
        **kwargs,
    ) -> None:
        """初始化严格版 HITL 控制流工具集。

        Args:
            instructions: 自定义工具说明；为 None 时使用 ``DEFAULT_INSTRUCTIONS``。
            add_instructions: 是否将 ``instructions`` 拼接到 Agent 的 system
                prompt 中（透传给 ``Toolkit`` 基类）。
            **kwargs: 透传给 ``Toolkit`` 基类的其他参数。
        """
        # 保留与原工具相同的 toolkit 名称和工具函数名，便于下游识别
        super().__init__(
            name="user_control_flow_tools",
            instructions=instructions or self.DEFAULT_INSTRUCTIONS,
            add_instructions=add_instructions,
            tools=[self.get_user_input],
            **kwargs,
        )

    def get_user_input(self, user_input_fields: list[UserInputField]) -> str:
        """中断执行向用户索取开放式输入。

        当当前任务缺少继续执行所必需的开放式信息（URL、文件路径、自由文本等）
        且无法从上下文推断时调用本工具。对于"在 2-4 个选项中选择"这类有限
        本工具只处理开放式输入。

        ## 调用约束（LLM 必读）
        - ``user_input_fields`` 必须**至少包含 1 个元素**（数组本身不可为空）；
        - 每个元素必须完整提供 ``field_name``/``field_type``/``field_description``，
          任何值都不允许为 null 或空字符串；
        - ``field_name`` 至少 1 字符，``field_description`` 至少 5 字符；
        - ``field_type`` 仅允许 "str" / "int" / "float" / "bool" / "list" / "dict"；
        - 仅包含真正缺失的字段，不要重复索取已知信息。

        Args:
            user_input_fields: 需要用户填写的字段列表，每项必须为合法的
                ``UserInputField``。

        Returns:
            占位字符串。pause 与等待用户输入由 agno 框架在外层接管；当本函数
            真正被调用时（即 agno 的自动 pause 检查未触发，例如传入空数组）
            返回一段错误说明，引导 LLM 在下一轮自纠后重新调用。
        """
        ## 实现说明（开发者注释）
        # 参数声明保留为 ``list[UserInputField]``（而非 ``Annotated[..., Field(min_length=1)]``）
        # 是因为 agno 的 ``get_json_schema`` 不识别外层 ``Annotated`` 中的 ``min_length``，
        # 无法生成 ``minItems`` 约束。空数组防护改为通过 docstring + 入口函数 ERROR
        # 返回值实现。Pydantic ``UserInputField`` 模型的字段级约束（required/minLength/
        # enum）会被 agno 嵌入到 LLM 看到的 JSON Schema 中，是阻止 ``[{}]`` 与
        # ``[{field_name: None, ...}]`` 这类异常输入的关键防线。


        # ── 兜底校验：仅在 agno 自动 pause 未触发时才会执行到此处 ──
        # agno 在 fc.arguments.get("user_input_fields") 为 falsy 时会跳过
        # pause 直接调用本函数，此时返回明确错误而非抛异常，让 LLM 看到工具
        # 结果后自然重试（抛异常会触发 retry 机制但 LLM 拿不到具体原因）。
        if not user_input_fields:
            return (
                "ERROR: user_input_fields 不能为空数组。请重新调用本工具，"
                "至少提供 1 个字段。正确示例："
                '[{"field_name": "目标城市", "field_type": "str", '
                '"field_description": "需要查询天气的城市中文名称"}]'
            )

        # 正常路径下本行不会被执行（已被 agno 的 pause 逻辑接管），
        # 保留返回值以兼容 agno 的 ToolExecution 结果序列化。
        return "User input received"
