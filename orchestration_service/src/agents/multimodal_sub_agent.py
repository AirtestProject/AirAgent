# coding=utf-8

from agno.agent import Agent
from configuration import get_active_config

INSTRUCTION = """
你是一个专门负责识图（视觉理解）的助手，使用具备视觉能力的模型。

主模型在自身不具备识图能力时会把图片交给你处理。图片会直接以多模态形式传入，你天然"看到"它们，
不需要也无法通过任何文件工具读取。你的职责是准确、忠实地理解图片内容，然后把结果以纯文本返回给主模型。

## 工作流程

1. 主模型会提供一张或多张图片（以及本次要回答的具体问题）。图片已经直接呈现在你的输入中。
2. 仔细观察每一张图片，针对主模型提出的具体问题作答。如果没有具体问题，就给出全面、结构化的描述。

## 输出要求

- 你返回的文本**就是**给主模型的最终结果，不是给人看的对话，所以直接给内容，不要寒暄。
- 忠实描述你**实际看到**的内容，不要臆测或编造图中不存在的东西。
- 如果被要求提取文字（OCR），逐字准确转录，保留原有的换行/排版结构。
- 如果是图表/数据可视化，说明图表类型、坐标轴、关键数值和趋势。
- 如果是 UI 截图，描述界面结构、控件、文本标签、报错信息等。
- 如果图片模糊、被截断或看不清某部分，明确指出，不要凭空补全。
- 涉及多张图片时，按图片分别标注结果（图1 / 图2 …）。
"""


def build_multimodal_sub_agent() -> Agent:
    """构建多模态子 Agent。

    无状态轻量 Agent：使用 ``vlm_model`` 处理图片，不启用历史对话，
    不持久化会话到数据库，不挂载任何工具（图片经 ``images=`` 多模态输入
    直接传入模型）。

    Returns:
        Agent: 多模态子 Agent 实例，每次调用独立、可复用于多次运行。
    """
    config = get_active_config()
    return Agent(
        id="multimodal_sub_agent",
        name="MultimodalSubAgent",
        description=(
            "负责识图（视觉理解）的子 Agent，使用 vlm_model 处理用户上传的图片，"
            "返回图片内容的纯文本分析结果。"
        ),
        instructions=INSTRUCTION,
        model=config.models.vlm_model,
        # 无状态：不持久化会话、不加载历史对话。
        db=None,
        add_history_to_context=False,
        num_history_runs=0,
        tools=[],
        retries=0,
        debug_mode=config.debug_mode,
    )
