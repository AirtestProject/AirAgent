# coding=utf-8
"""平台 API 客户端的资源化组装。"""

from __future__ import annotations

from webapi.provisioning.skill_installer import SkillInstaller
from webapi.resources.activity import ActivityResource
from webapi.resources.async_jobs import AsyncJobsResource
from webapi.resources.automated_tasks import AutomatedTasksResource
from webapi.resources.context_messages import ContextMessagesResource
from webapi.resources.knowledge import KnowledgeResource
from extensions.resources import create as create_extension_resource
from webapi.resources.pricing import PricingResource
from webapi.resources.session import SessionResource
from webapi.resources.skills import SkillsResource
from webapi.resources.workers import WorkersResource
from webapi.resources.workspace import WorkspaceResource
from webapi.transport import WebPlatformTransport


class WebApiClient:
    """平台 API 客户端。

    按端点域资源化组织：``client.skills.query_skills(...)``、
    ``client.workspace.list_workspace_files(...)``。

    约定：**新增端点请加在对应资源类上**，不要在本类上增加扁平方法——
    本类只负责组装资源。未在此组装的私有端点域由扩展安装入口注册到
    :mod:`extensions.resources`，首次访问属性时构造。

    Args:
        transport: 注入的传输层（便于测试替换与自定义 base_url / token）；
            为 None 时按环境变量自建。
    """

    def __init__(self, transport: WebPlatformTransport | None = None) -> None:
        # 构造期注入：各资源持有同一份 transport 引用，运行期替换 self.transport
        # 不会影响已组装资源，故对外只暴露只读 property，避免"改了却没生效"。
        self._transport = transport or WebPlatformTransport()
        self.skills = SkillsResource(self._transport)
        self.skill_installer = SkillInstaller(self.skills, self._transport)
        self.knowledge = KnowledgeResource(self._transport)
        self.session = SessionResource(self._transport)
        self.workers = WorkersResource(self._transport)
        self.pricing = PricingResource(self._transport)
        self.activity = ActivityResource(self._transport)
        self.automated_tasks = AutomatedTasksResource(self._transport)
        self.async_jobs = AsyncJobsResource(self._transport)
        # 用户干预（steer）正文的拉取消费：正文事实源在平台，由模型层安全点触发回源。
        self.context_messages = ContextMessagesResource(self._transport)
        self.workspace = WorkspaceResource(self._transport)
        self._extension_resources = {}

    def __getattr__(self, name):
        """延迟构造已显式注册的私有资源，未安装属性按标准语义报错。"""
        if name.startswith("_"):
            raise AttributeError(name)
        if name not in self._extension_resources:
            self._extension_resources[name] = create_extension_resource(name, self._transport)
        return self._extension_resources[name]

    @property
    def transport(self) -> WebPlatformTransport:
        """本次客户端使用的传输层（只读；仅在构造期注入）。"""
        return self._transport
