# coding=utf-8
"""主 Agent 提示词尾部"今天的日期"注入的回归测试。

覆盖：
- 日期文本口径：东8区（Asia/Shanghai）、粒度到日、同一天内逐字稳定；
- 追加位置：只改末条运行时 system 消息的文本末尾，此前注入块逐字不变；
- 接线：``arun`` 走完装配后，稳定 system prompt 与能力渲染块逐字不变、
  system 消息条数（= Claude/qwen 的 cache_control 断点数）不增加，
  日期随本轮任务输入发送，名单可独立复用。
"""

import os
import re
import sys
from datetime import datetime, timedelta, timezone
from uuid import uuid4

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

os.environ.setdefault("SANDBOX_SERVER", "http://localhost:1")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://localhost:1")

import pytest  # noqa: E402
from agno.models.message import Message  # noqa: E402
from agno.models.openai import OpenAIChat  # noqa: E402
from agno.models.response import ModelResponse, ModelResponseEvent  # noqa: E402

from workflow.prompts.orchestration import (  # noqa: E402
    append_current_date,
    render_current_date_text,
)

_SHANGHAI = timezone(timedelta(hours=8))
# 日期行的稳定特征：只有当天日期，不含星期/时分秒（含时分秒会让同一天的每轮请求都失效）
_DATE_LINE_RE = re.compile(r"今天是 \d{4}-\d{2}-\d{2}。")


def _make_agent():
    """构造离线主 Agent（隔离外部模型、压缩与共享数据库）。"""
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    agent = LoopOrchestrationAgent(db=None, id="main-agent")
    # 构造期传 db=None 会回退到 ``config.db``（本机 Postgres）：本文件只验证提示词装配，
    # 必须硬断开数据库，否则会读写真实会话态（``_feature`` 会跨用例继承，互相污染）。
    agent.db = None
    agent.model = OpenAIChat(id="offline", api_key="offline")
    agent.fallback_config = None
    agent.checkpoint = None
    agent.compress_tool_results = False
    return agent


class TestRenderCurrentDateText:
    """日期文本口径：东8区、粒度到日、日间稳定。"""

    def test_uses_shanghai_timezone(self):
        """UTC 跨日时刻按东8区落到次日（服务器系统时区不参与判定）。"""
        # UTC 2026-09-22 16:00 == 东8区 2026-09-23 00:00
        text = render_current_date_text(
            now=datetime(2026, 9, 22, 16, 0, tzinfo=timezone.utc)
        )
        assert text == "今天是 2026-09-23。"

    def test_shanghai_day_boundary(self):
        """东8区 23:59 仍是当日，00:00 进入次日。"""
        before = render_current_date_text(
            now=datetime(2026, 9, 22, 23, 59, tzinfo=_SHANGHAI)
        )
        after = render_current_date_text(
            now=datetime(2026, 9, 23, 0, 0, tzinfo=_SHANGHAI)
        )
        assert before == "今天是 2026-09-22。"
        assert after == "今天是 2026-09-23。"

    def test_naive_now_is_interpreted_as_utc(self):
        """naive 时刻按 UTC 解释，再换算东8区。"""
        assert render_current_date_text(
            now=datetime(2026, 9, 22, 16, 0)
        ) == render_current_date_text(
            now=datetime(2026, 9, 22, 16, 0, tzinfo=timezone.utc)
        )

    def test_stable_within_same_day(self):
        """同一天内不同时刻（含跨小时）文本逐字相同——缓存前缀稳定的前提。"""
        morning = render_current_date_text(
            now=datetime(2026, 9, 23, 6, 30, tzinfo=_SHANGHAI)
        )
        evening = render_current_date_text(
            now=datetime(2026, 9, 23, 23, 30, tzinfo=_SHANGHAI)
        )
        assert morning == evening
        # 粒度只到日：不出现时分秒
        assert not re.search(r"\d{2}:\d{2}", morning)
        assert _DATE_LINE_RE.fullmatch(morning)

    def test_changes_across_days(self):
        """跨天必然变化（否则模型会把日期当成常量）。"""
        day1 = render_current_date_text(
            now=datetime(2026, 9, 23, 12, 0, tzinfo=_SHANGHAI)
        )
        day2 = render_current_date_text(
            now=datetime(2026, 9, 24, 12, 0, tzinfo=_SHANGHAI)
        )
        assert day1 != day2
        assert "2026-09-24" in day2


class TestAppendCurrentDate:
    """追加位置：只动末条消息的文本末尾。"""

    def test_appends_to_last_message_only(self):
        messages = [
            Message(role="system", name="available_agents", content="<available_agents/>"),
            Message(role="system", name="hitl_guidance", content="指引正文"),
        ]
        append_current_date(
            messages, now=datetime(2026, 9, 23, 12, 0, tzinfo=_SHANGHAI)
        )
        # 此前注入块逐字不变（缓存前缀）
        assert messages[0].content == "<available_agents/>"
        assert messages[1].content.startswith("指引正文\n")
        assert messages[1].content.endswith(
            render_current_date_text(now=datetime(2026, 9, 23, 12, 0, tzinfo=_SHANGHAI))
        )

    def test_empty_list_is_noop(self):
        append_current_date([])

    def test_non_text_content_is_left_untouched(self):
        """结构化 content（block 数组）不下手，避免破坏结构。"""
        blocks = [{"type": "text", "text": "正文"}]
        messages = [Message(role="system", name="hitl_guidance", content=blocks)]
        append_current_date(
            messages, now=datetime(2026, 9, 23, 12, 0, tzinfo=_SHANGHAI)
        )
        assert messages[0].content == blocks


class TestArunWiring:
    """接线：稳定前缀逐字不变、system 消息条数不变、日期只出现在最尾部。"""

    @staticmethod
    async def _run_and_capture(monkeypatch, session_state, agent=None):
        captured = {}

        async def respond(self, messages, **kwargs):
            captured["messages"] = [
                (message.role, message.name, str(message.content)) for message in messages
            ]
            yield ModelResponse(
                content="已收到任务。",
                event=ModelResponseEvent.assistant_response.value,
            )

        monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)
        agent = agent or _make_agent()
        # 会话 id 每次唯一：避免同机重复执行时命中上一次运行留下的会话态
        async for _ in agent.arun(
            "任务",
            session_id=f"sess-prompt-date-{uuid4().hex[:8]}:loop",
            session_state=session_state,
            stream=True,
        ):
            pass
        return captured["messages"]

    @pytest.mark.asyncio
    async def test_default_run_keeps_prefix_and_appends_date_at_tail(self, monkeypatch):
        from agents.loop_orchestration_agent import _build_instructions

        messages = await self._run_and_capture(monkeypatch, {})

        system_messages = [m for m in messages if m[0] == "system"]
        # 稳定 system prompt 逐字不变（agno 会在此基础上包一层 description / 指令标签，
        # 这里只要求稳定指令原文一字不差地存在且不含日期）
        assert _build_instructions() in system_messages[0][2]
        assert not _DATE_LINE_RE.search(system_messages[0][2])
        assert [m[1] for m in system_messages] == [None]
        assert "`get_user_input`" in system_messages[0][2]
        assert "`ask_user`" in system_messages[0][2]
        assert messages[-2][:2] == ("user", "available_agents")
        assert not _DATE_LINE_RE.search(messages[-2][2])
        whole = "\n".join(m[2] for m in messages)
        assert len(_DATE_LINE_RE.findall(whole)) == 1
        assert _DATE_LINE_RE.search(messages[-1][2])

    @pytest.mark.asyncio
    async def test_disabled_capabilities_leave_no_active_prompts(self, monkeypatch):
        """关闭时模型看不到工具指引和图片编号，重新启用后恢复。"""
        from agents.capabilities import CAPABILITY_FEATURE_KEY

        agent = _make_agent()
        for enabled in (False, True):
            messages = await self._run_and_capture(
                monkeypatch,
                {
                    CAPABILITY_FEATURE_KEY: {"hitl": enabled, "multimodal": enabled},
                    "_session_extra_data": {
                        "attachments": [
                            {
                                "name": "截图.png",
                                "file_type": "image/png",
                                "url": "https://example.com/test.png",
                            }
                        ],
                    },
                },
                agent=agent,
            )
            system_messages = [message for message in messages if message[0] == "system"]
            assert [message[1] for message in system_messages] == [None]
            assert messages[-2][:2] == ("user", "available_agents")
            assert _DATE_LINE_RE.search(messages[-1][2])
            text = "\n".join(message[2] for message in messages)
            for token in ("get_user_input", "ask_user", "call_multimodal_subagent", "<user_images>"):
                assert (token in text) == enabled
            assert ("1. 截图.png" in messages[-1][2]) == enabled
            assert "https://example.com/test.png" not in text
