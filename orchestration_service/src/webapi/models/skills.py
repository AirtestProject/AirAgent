# coding=utf-8
"""技能相关 DTO。"""

from __future__ import annotations

from pydantic import BaseModel


class SkillsResponse(BaseModel):
    skill_id: str
    skill_name: str
    # url/version 缺省为空串：后端拉取技能详情失败（如权限不足 403）时会下发
    # 仅含 error 字段的残缺条目（无 url/version）。此前必填会让
    # DigitalWorkerResponse.model_validate 整批抛错、拖垮 get_all_online_agents
    # 的整批 Agent 同步（与 default_mount 同源的历史坑）。残缺条目照常进 store，
    # 仅在沙箱需预置恢复（需要重新下载 skill）时才显式报错（见
    # sandbox.cloud_agent_sandbox.ensure_available）。
    url: str = ""
    version: str = ""
    # 默认 False：上游数据/旧序列化态可能缺该字段，必填会令 model_validate 抛错，
    # 进而拖垮 get_all_online_agents 的整批 Agent 同步；API 返回时仍用返回值。
    default_mount: bool = False
    # 后端技能详情获取失败时透传的错误说明（如 "获取技能详情失败: HTTP 403"），
    # 正常条目无该字段。恢复预检据此给出可读失败原因。
    error: str = ""


class QuerySkillResponse(BaseModel):
    total: int
    items: list[SkillsResponse]
