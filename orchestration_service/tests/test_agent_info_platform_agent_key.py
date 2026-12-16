# coding=utf-8
"""``AgentInfo.platform_agent_key`` 裸名保留的回归（design D2 / tasks 2.1）。

为什么需要：平台协议里的员工身份恰为站点下发的**裸 name**（大小写敏感、不带组前缀、
不经任何 pk），而 ``DigitalWorkerResponse.to_AgentInfo`` 生成的 ``AgentInfo.name`` 是
``{group}-{name}`` 前缀形态——裸名若不在转换时显式留一份，到调用点就永久丢失，届时
只能"从前缀剥回去猜"，而员工名本身就可能含连字符（``prov-worker-a``），猜名会静默
指向错误的员工。故本用例钉住三件事：

- DTO 转换后裸名逐字保留（含连字符与大小写混合）；
- 旧序列化快照（没有该字段）反序列化为空串，普通任务可运行但记忆拒用，**不猜名**；
- 内部态序列化往返不丢该字段。
"""

from __future__ import annotations

from webapi.models.digital_worker import DigitalWorkerResponse
from schema.agent_info import AgentInfo


def _raw_worker(**overrides) -> dict:
    """构造一条站点数字员工记录（最小必填集 + 指定字段覆盖）。"""
    raw = {
        "agent_url": "http://example/agents/prov-worker-a",
        "group_name": "prov",
        "name": "prov-worker-a",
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
        "agent_id": "prov-prov-worker-a",
        "name": "prov-prov-worker-a",
        "description": "d",
        "version": "1.0",
        "endpoint": "http://example/agents/prov-worker-a",
        "visible_scope": ["public"],
    }
    raw.update(overrides)
    return raw


def test_to_agentinfo_keeps_bare_name_verbatim():
    """裸名逐字保留：前缀名进 name，原始裸名进 platform_agent_key。"""
    info = DigitalWorkerResponse.model_validate(_raw_worker()).to_AgentInfo()
    assert info.name == "prov-prov-worker-a"
    assert info.platform_agent_key == "prov-worker-a"


def test_bare_name_is_case_and_hyphen_sensitive():
    """不做 trim / 剥前缀 / 大小写折叠：连字符与大小写逐字一致。"""
    info = DigitalWorkerResponse.model_validate(
        _raw_worker(group_name="Grp", name="ProV-Worker-A")
    ).to_AgentInfo()
    assert info.platform_agent_key == "ProV-Worker-A"
    assert info.platform_agent_key != "prov-worker-a"


def test_bare_name_survives_single_group_name():
    """组前缀为空时 name 即裸名——两条取值相同也不得互相顶替语义。"""
    info = DigitalWorkerResponse.model_validate(
        _raw_worker(group_name="", name="solo-worker")
    ).to_AgentInfo()
    assert info.name == "solo-worker"
    assert info.platform_agent_key == "solo-worker"


def test_legacy_snapshot_without_bare_name_falls_back_to_empty():
    """旧快照缺该字段 → 空串（记忆拒用但任务继续），不得用 display_name / name 顶替。"""
    legacy = _raw_agent_info()
    legacy["display_name"] = "专家员工"
    info = AgentInfo.model_validate(legacy)
    assert info.platform_agent_key == ""
    # name 仍是前缀形态，且没有被误当作裸名
    assert info.name == "prov-prov-worker-a"


def test_internal_state_roundtrip_keeps_bare_name():
    """`to_internal_state` 往返不丢裸名（注册表 / 会话快照依赖该序列化态）。"""
    info = DigitalWorkerResponse.model_validate(_raw_worker()).to_AgentInfo()
    state = info.to_internal_state()
    assert state["platform_agent_key"] == "prov-worker-a"
    assert AgentInfo.model_validate(state).platform_agent_key == "prov-worker-a"
