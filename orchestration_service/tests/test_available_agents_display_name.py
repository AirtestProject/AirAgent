# coding=utf-8
"""可用数字员工清单中展示名（``agent_name``）的渲染测试。

背景：``/agent/orchestration/digital-worker`` 新增 ``display_name`` 字段后，
``AgentInfo.display_name`` 会随 ``_session_agents`` 走到编排期。渲染 ``available_agents``
时以 ``name`` 属性输出，使用户在对话中用数字员工名称指定员工时，编排 LLM 能把它
对应回同一 ``<agent>`` 的 ``id``。

覆盖：
- 展示名非空时输出 ``name`` 属性；
- 展示名缺失（空串，旧站点响应 / 本地测试员工）时不输出空属性；
- 展示名为 ``null``/非字符串/纯空白时归一为空串（可选展示信息不得阻塞员工解析）；
- 展示名含 XML 特殊字符时被转义；
- 端到端：接口记录经 ``DigitalWorkerResponse.to_AgentInfo`` 后，清单含展示名。

渲染唯一入口是 ``workflow.prompts.orchestration.build_available_agents_message``：
``utils.render.render_agents_xml`` 同构副本已删除，测试统一走公共门面。
"""

from __future__ import annotations

import pytest

from schema.agent_info import AgentInfo
from webapi.models import DigitalWorkerResponse
from workflow.prompts.orchestration import build_available_agents_message


def _agent(**overrides) -> AgentInfo:
    base = {
        "agent_id": "grp-w1",
        "name": "grp-w1",
        "version": "1.0",
        "endpoint": "http://dw.test/agents/w1",
        "description": "负责生成测试用例",
        "visible_scope": ["public"],
    }
    base.update(overrides)
    return AgentInfo(**base)


def test_display_name_rendered_as_agent_name() -> None:
    """展示名非空时，清单输出 ``name`` 属性。"""
    agents = [_agent(display_name="用例生成专员")]

    rendered = build_available_agents_message(agents).content

    assert 'name="用例生成专员"' in rendered
    assert 'id="grp-w1"' in rendered


def test_missing_display_name_omits_agent_name_tag() -> None:
    """展示名为空时省略 ``name`` 属性，不产生空属性。"""
    agents = [_agent()]

    rendered = build_available_agents_message(agents).content

    assert "agent_name" not in rendered
    assert 'id="grp-w1"' in rendered


@pytest.mark.parametrize("raw", [None, 123, True, [], {}, "", "   ", "\t\n"])
def test_dirty_or_blank_display_name_normalized_to_empty(raw) -> None:
    """``AgentInfo`` 层把非字符串/纯空白展示名归一为空串，且不渲染 ``name`` 属性。

    展示名是可选展示信息：任何脏值都不得让员工解析失败（历史序列化态、follow-up
    配置、agent_store 回源等构造点都会反序列化本模型），渲染时按"未提供"处理。
    """
    agent = _agent(display_name=raw)

    assert agent.display_name == ""
    rendered = build_available_agents_message([agent]).content

    assert "agent_name" not in rendered
    assert 'id="grp-w1"' in rendered


def test_display_name_is_xml_escaped() -> None:
    """展示名可能含特殊字符，必须转义后再注入 XML。"""
    agents = [_agent(display_name="A&B <用例>")]

    rendered = build_available_agents_message(agents).content

    assert 'name="A&amp;B &lt;用例&gt;"' in rendered


def test_disabled_agent_not_rendered() -> None:
    """非 ENABLED 的 agent 不进清单，展示名也随之不输出。"""
    agents = [_agent(display_name="用例生成专员", status="DISABLED")]

    rendered = build_available_agents_message(agents).content

    assert "用例生成专员" not in rendered


def test_worker_record_maps_to_rendered_agent_name() -> None:
    """端到端：接口记录 → ``to_AgentInfo`` → available_agents 清单含展示名。"""
    worker = DigitalWorkerResponse.model_validate({
        "agent_url": "http://dw.test/agents/w1",
        "group_name": "grp",
        "name": "w1",
        "display_name": "用例生成专员",
        "description": "负责生成测试用例",
        "scope": ["public"],
        "is_online": True,
        "auth_enabled": False,
    })

    rendered = build_available_agents_message([worker.to_AgentInfo()]).content

    assert 'id="grp-w1"' in rendered
    assert 'name="用例生成专员"' in rendered
