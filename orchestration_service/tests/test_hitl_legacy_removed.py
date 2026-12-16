# coding=utf-8
"""旧 paused/continue 续跑路径的删除守卫。

数字员工 HITL 统一走 Redis signal 快路径。旧快照续跑入口、paused sentinel、
ProxyAgent 的 ``acontinue_run`` 覆写与注册表遗留方法已确认为不可达后删除，
这里断言它们不会以任何形式回归。
"""

from __future__ import annotations

import agents.digital_worker_proxy_agent as proxy_module
import digital_worker.hitl as hitl
import digital_worker.hitl.registry as registry_module
import digital_worker.hitl.signal_protocol as protocol_module
import digital_worker.types as types_module


def test_legacy_resume_entry_points_are_gone():
    """HITL 子包不再导出旧快照续跑，sentinel 与专用 Lua 协议同时删除。"""
    assert not hasattr(hitl, "resume_remote_hitl_from_snapshot")
    assert not hasattr(types_module, "DigitalWorkerHitlPauseRequest")
    assert not hasattr(protocol_module, "START_LEGACY_CLAIM_LUA")


def test_registry_legacy_methods_are_gone():
    """注册表不再保留仅旧续跑路径使用的方法。"""
    for name in (
        "begin_legacy_claim_lease",
        "pop_resume_payload",
        "_consume_resume_payload",
    ):
        assert not hasattr(registry_module.HitlRegistry, name), name


def test_proxy_agent_no_longer_overrides_continue():
    """直连代理不再覆写 ``acontinue_run``：数字员工不会进入 paused 形态。"""
    assert "acontinue_run" not in proxy_module.DigitalWorkerProxyAgent.__dict__
    for name in (
        "_build_paused_run_output",
        "_extract_hitl_meta_from_paused",
        "_aiter_continue_run_events",
        "_resume_direct_followup",
    ):
        assert not hasattr(proxy_module.DigitalWorkerProxyAgent, name), name
