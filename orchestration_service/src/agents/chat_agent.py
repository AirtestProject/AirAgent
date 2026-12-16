# coding=utf-8

from agno.agent import Agent
from agno.tools.hackernews import HackerNewsTools
from agno.tools.tavily import TavilyTools
from configuration import get_active_config


def build_hackernews_agent() -> Agent:
    config = get_active_config()

    tools = [
        HackerNewsTools(),
    ]
    return Agent(
        id="hackernews_chat_agent",
        name="hackernews_chat_agent",
        role="负责与用户交流HackerNews上的新闻",
        description="你能够阅读和总结HackerNews上的新闻，并根据用户需求进行交流。除非用户要求，你始终使用中文回复。",
        model=config.models.llm_model,
        db=config.db.get_db(),
        tools=tools,
        num_history_runs=5,
        markdown=True,
    )
    


def build_tech_chat_agent() -> Agent:
    config = get_active_config()

    return Agent(
        id="tech_chat_agent",
        name="tech_chat_agent",
        role="人工智能技术专家，负责与用户交流人工智能技术知识",
        description="你是资深的技术专家，能够以非常专业的视角，与用户交流和探讨技术问题。除非用户要求，你始终使用中文回复。",
        model=config.models.llm_model,
        db=config.db.get_db(),
        num_history_runs=5,
        markdown=True
    )

def build_websearch_agent() -> Agent:
    config = get_active_config()

    tools = [
        TavilyTools(),
    ]
    return Agent(
        id="websearch_agent",
        name="websearch_agent",
        role="负责使用搜索引擎获取网络信息",
        description="你能够使用搜索引擎获取内容，并根据用户需求进行交流。除非用户要求，你始终使用中文回复。",
        model=config.models.llm_model,
        db=config.db.get_db(),
        num_history_runs=5,
        markdown=True,
        tools=tools
    )
