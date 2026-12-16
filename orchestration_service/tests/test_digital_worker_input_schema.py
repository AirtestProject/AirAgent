# coding=utf-8
"""数字员工输入契约（``input_schema``）的映射与归一单元测试。

覆盖：
- 站点响应携带 ``input_schema`` 时逐字映射到 ``AgentInfo``；
- 站点未声明时（缺字段 / 显式 ``null`` / 空字典）取值为 ``None``；
- 站点下发脏值（字符串 / 列表 / 数字）时降级为 ``None``，不抛错、不牵连同条记录的
  其它字段（``get_all_online_agents`` 逐条容错，一条坏数据不得丢掉整个员工）；
- ``AgentInfo`` 内部态（``to_internal_state``）序列化与回读保留契约。
"""

from webapi.models.digital_worker import DigitalWorkerResponse
from schema.agent_info import AgentInfo

# 站点下发的契约样例（JSON Schema 形态字典）。
_SCHEMA = {
    "type": "object",
    "properties": {"doc_url": {"type": "string"}},
    "required": ["doc_url"],
}


def _raw(**overrides) -> dict:
    """构造一条站点数字员工记录（最小必填集 + 指定字段覆盖）。"""
    raw = {
        "agent_url": "http://example/agents/x",
        "group_name": "g",
        "name": "x",
        "description": "d",
        "scope": ["public"],
        "is_online": True,
        "auth_enabled": False,
    }
    raw.update(overrides)
    return raw


def _raw_agent_info(**overrides) -> dict:
    """构造一份 AgentInfo 序列化态（最小必填集 + 指定字段覆盖）。"""
    raw = {
        "agent_id": "g-x",
        "name": "g-x",
        "description": "d",
        "version": "1.0",
        "endpoint": "http://example/agents/x",
        "visible_scope": ["public"],
    }
    raw.update(overrides)
    return raw


def test_to_agentinfo_maps_input_schema():
    """站点声明契约时逐字映射，不做加工。"""
    resp = DigitalWorkerResponse.model_validate(_raw(input_schema=_SCHEMA))
    info = resp.to_AgentInfo()
    assert info.input_schema == _SCHEMA


def test_missing_input_schema_becomes_none():
    """站点未声明契约的三种形态都取 None（含旧响应缺字段）。"""
    assert DigitalWorkerResponse.model_validate(_raw()).to_AgentInfo().input_schema is None
    assert (
        DigitalWorkerResponse.model_validate(_raw(input_schema=None))
        .to_AgentInfo()
        .input_schema
        is None
    )
    assert (
        DigitalWorkerResponse.model_validate(_raw(input_schema={}))
        .to_AgentInfo()
        .input_schema
        is None
    )


def test_dirty_input_schema_falls_back_none():
    """契约脏值降级 None：不抛错，且不牵连同条记录的其它字段。"""
    for dirty in ("{not a dict}", ["type", "object"], 123, True):
        resp = DigitalWorkerResponse.model_validate(_raw(input_schema=dirty))
        info = resp.to_AgentInfo()
        assert info.input_schema is None
        assert info.agent_id == "g-x"
        assert info.description == "d"


def test_agentinfo_normalizes_empty_and_dirty_directly():
    """直接构造 AgentInfo 时同样归一（序列化态回读该路径）。"""
    assert AgentInfo.model_validate(_raw_agent_info(input_schema={})).input_schema is None
    assert AgentInfo.model_validate(_raw_agent_info(input_schema=None)).input_schema is None
    restored = AgentInfo.model_validate(_raw_agent_info(input_schema=_SCHEMA))
    assert restored.input_schema == _SCHEMA


def test_internal_state_keeps_input_schema():
    """契约随内部态序列化与回读，缺失时保持 None。"""
    info = DigitalWorkerResponse.model_validate(_raw(input_schema=_SCHEMA)).to_AgentInfo()
    state = info.to_internal_state()
    assert state["input_schema"] == _SCHEMA
    assert AgentInfo.model_validate(state).input_schema == _SCHEMA

    without = DigitalWorkerResponse.model_validate(_raw()).to_AgentInfo()
    state_without = without.to_internal_state()
    assert state_without["input_schema"] is None
    assert AgentInfo.model_validate(state_without).input_schema is None
