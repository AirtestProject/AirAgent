"""来源声明读取、受信工厂加载和应用装配门面。"""

from __future__ import annotations

import importlib
import inspect
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import yaml
from pydantic import BaseModel, ConfigDict, ValidationError, field_validator
from settings import get_settings
from settings.schema import is_empty_config

from webhook_dispatch.contracts import WebhookSource, WebhookSourceSpec

if TYPE_CHECKING:
    from agno.workflow import Workflow
    from fastapi import APIRouter

    from registry.store import InMemoryAgentStore


class _SourcesConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    webhook_sources: list[WebhookSourceSpec]

    @field_validator("webhook_sources", mode="before")
    @classmethod
    def skip_empty_sources(cls, value):
        """应用文件、独立文件和 Python 声明统一跳过空来源占位项。"""
        if value is None:
            return []
        if isinstance(value, list):
            return [item for item in value if not is_empty_config(item)]
        return value


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        """拒绝重复键，避免错误配置被后一个值静默覆盖。"""
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if key in mapping:
                raise ValueError("Webhook 来源 YAML 存在重复键")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


@dataclass(frozen=True)
class WebhookBinding:
    """一个来源对应的工作流和路由，二者共享实例。"""

    id: str
    workflow: Workflow
    router: APIRouter
    requires_user_jwt: bool = True


def _read_sources_file(filename: str) -> dict:
    """读取独立来源 YAML；错误消息包含文件路径且不回显凭据值。"""
    try:
        with Path(filename).open(encoding="utf-8") as stream:
            return yaml.load(stream, Loader=_UniqueKeyLoader)
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        reason = f"非法 YAML（行 {mark.line + 1}）" if mark else "非法 YAML"
        raise ValueError(f"{filename}: {reason}") from None
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise ValueError(f"{filename}: {exc}") from None


def load_webhook_sources(
    configured: list[WebhookSourceSpec] | None = None,
) -> list[tuple[str, WebhookSource]]:
    """读取并加载来源；显式列表优先于环境配置，空列表关闭全部来源。"""
    if configured is None:
        filename = (os.getenv("WEBHOOK_SOURCES_FILE") or "").strip()
        module_name = (os.getenv("WEBHOOK_SOURCES_MODULE") or "").strip()
        if filename and module_name:
            raise ValueError("不能同时配置 WEBHOOK_SOURCES_FILE 和 WEBHOOK_SOURCES_MODULE")
        if filename:
            data = _read_sources_file(filename)
        elif module_name:
            try:
                module = importlib.import_module(module_name)
                data = {"webhook_sources": module.WEBHOOK_SOURCES}
            except (ImportError, AttributeError) as exc:
                raise ValueError(f"{module_name}: {exc}") from None
        else:
            data = {"webhook_sources": get_settings().webhook_sources}
    else:
        data = {"webhook_sources": configured}
    try:
        specs = _SourcesConfig.model_validate(data).webhook_sources
    except ValidationError as exc:
        details = "; ".join(
            f"{'.'.join(map(str, error['loc']))}: {error['msg']}"
            for error in exc.errors(include_input=False, include_context=False)
        )
        raise ValueError(f"Webhook 来源配置校验失败: {details}") from None

    identifiers = [spec.id for spec in specs]
    if len(set(identifiers)) != len(identifiers):
        raise ValueError("Webhook 来源 id 重复")
    for spec in specs:
        module_name, separator, attribute = spec.factory.partition(":")
        if not separator or not module_name or not attribute.isidentifier():
            raise ValueError(f"Webhook 来源 {spec.id} 的工厂必须为 module:function")

    sources = []
    for spec in specs:
        if not spec.enabled:
            continue
        try:
            module_name, attribute = spec.factory.split(":")
            factory = getattr(importlib.import_module(module_name), attribute)
            if inspect.iscoroutinefunction(factory):
                raise TypeError("来源工厂必须同步构造，异步操作应放在 prepare")
            source = factory(**spec.options)
            if not isinstance(source, WebhookSource):
                raise TypeError("工厂必须返回 WebhookSource")
            if not inspect.iscoroutinefunction(getattr(source.adapter, "prepare", None)):
                raise TypeError("来源必须提供异步 prepare 方法")
            if source.decision_model not in {"flash_llm_model", "llm_model"}:
                raise ValueError("来源的决策模型无效")
            if not isinstance(source.requires_user_jwt, bool):
                raise TypeError("来源的用户 JWT 策略必须是布尔值")
            for value in (
                source.instructions, source.decision_agent_id,
                source.decision_agent_name,
            ):
                if not isinstance(value, str):
                    raise TypeError("来源的指引和决策标识必须是字符串")
            if source.workflow_name is not None and (
                not isinstance(source.workflow_name, str)
                or not source.workflow_name.strip()
            ):
                raise ValueError("来源的工作流名称必须是非空字符串")
            sources.append((spec.id, source))
        except Exception as exc:
            raise ValueError(
                f"Webhook 来源 {spec.id} 加载失败，入口 {spec.factory}"
            ) from exc
    return sources


def build_webhook_bindings(
    sources: list[tuple[str, WebhookSource]],
    *,
    agent_store: InMemoryAgentStore,
    db,
) -> list[WebhookBinding]:
    """以共享数据库和员工存储构造来源绑定，不启动后台任务。"""
    from webhook_dispatch.router import get_webhook_router
    from webhook_dispatch.workflow import build_webhook_dispatch_workflow

    bindings = []
    workflow_ids = set()
    for source_id, source in sources:
        workflow = build_webhook_dispatch_workflow(
            source_id=source_id, source=source, agent_store=agent_store, db=db,
        )
        workflow.set_id()
        if workflow.id in workflow_ids:
            raise ValueError(f"Webhook 来源 {source_id} 的工作流 id 重复")
        workflow_ids.add(workflow.id)
        router = get_webhook_router(source_id, source.adapter, workflow)
        bindings.append(WebhookBinding(
            id=source_id,
            workflow=workflow,
            router=router,
            requires_user_jwt=source.requires_user_jwt,
        ))
        # 注册成功后输出一条启动日志。这里用 uvicorn 的 logger 而非 agno 的
        # log_info：agentos_main 在 ENV=prod 时把 agno logger 级别设为 ERROR，
        # 启动期 agno 的 INFO 日志会被静默丢弃，运维看不到注册结果。
        logging.getLogger("uvicorn.error").info(
            "已注册 Webhook 来源 id=%s path=%s", source_id, router.routes[0].path,
        )
    return bindings
