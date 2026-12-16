# coding=utf-8

from .base import TeamAgentBase
from configuration import get_active_config


class NewFeatureTestAgent(TeamAgentBase):
    def __init__(self, **kwargs):
        config = get_active_config()

        kwargs.update({
            "name": "new_feature_test_agent",
            "role": "负责新功能的测试",
            "description": "用于测试新开发的功能。当用户输入包含\"新功能测试\"时，**必须**使用该agent运行。",
            "model": config.models.llm_model,
            "markdown": True,
            "tool_call_limit": 30,
        })
        super().__init__(**kwargs)
