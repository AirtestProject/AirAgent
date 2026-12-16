# coding=utf-8
"""数字员工端点资源。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal

from agno.utils.log import log_error, log_warning

from webapi.models.digital_worker import DigitalWorkerResponse
from webapi.response_parsing import describe_api_failure
from webapi.transport import WebPlatformTransport
from schema.agent_info import AgentInfo


class WorkersResource:
    """数字员工端点（员工清单同步与沙箱创建回调）。

    两类端点语义不同但同属"数字员工生命周期"，且各自只有一个端点，故合并在同一
    资源里（拆成两个 25 行模块 + 两次组装不划算）；若其中一类长出更多端点，
    再按语义拆分。
    """

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def get_raw_digital_worker_records(self) -> list[Any]:
        """获取数字员工原始记录（含已下线员工），逐条不做模型校验。

        与 ``get_all_online_agents`` 打同一个 ``/agent/orchestration/digital-worker``
        接口，但只保证"HTTP 成功 + 响应是 list"，每一行的解析交给调用方。

        为什么需要这层"未校验视图"：``DigitalWorkerResponse.model_validate`` 有必填
        字段（如 auth_enabled），解析失败的行会被跳过——对同步在线员工而言这是期望
        行为（脏数据不该拖垮整批同步），但对"按引用关系判孤儿沙箱"的清理脚本是危险
        的：被跳过的那行可能正持有一个沙箱，按"没有员工引用"处理就会误删在职员工的
        沙箱。故清理侧改为自己按行做 fail-closed 解析（见
        ``sandbox.skill_worker_orphan_sweeper``），遇到无法解释的行直接中止清扫。
        """
        query_url = "/agent/orchestration/digital-worker"
        async with self._transport.request(query_url) as response:
            response.raise_for_status()
            data = response.json()
        if not isinstance(data, list):
            log_error(
                "数字员工列表接口响应形状不符：endpoint=%s 期望 list，实际 %s",
                query_url,
                type(data).__name__,
            )
            raise ValueError(f"数字员工列表接口响应不是 list: {type(data).__name__}")
        return data

    async def get_all_online_agents(self) -> list[AgentInfo]:
        """获取所有在线的agent

        逐条校验、跳过脏数据：单个员工数据非法（如后端异常返回缺必填字段、或
        scope 违反 AgentInfo 业务校验）只丢该员工并告警，不再让一条坏数据整体上抛、
        拖垮 ``AgentSyncScheduler`` 的整批同步——整批失败会使 store 冻结在旧快照，
        期间所有员工的上/下线都同步不进来（skill 员工 skills 残缺字段曾以
        ValidationError 形式触发过该模式）。
        """
        agents: list[AgentInfo] = []
        for item in await self.get_raw_digital_worker_records():
            try:
                agent = DigitalWorkerResponse.model_validate(item)
                # to_AgentInfo 也在容错范围内：AgentInfo.visible_scope 有业务校验
                # （如 'public' 与其他范围混用、条目重复），会在转换时才抛错——若放
                # 在 try 外，单条此类脏数据仍会整体上抛拖垮整批同步（本方法容错目标）。
                if agent.is_online:
                    if agent.output_schema_invalid:
                        log_warning(
                            f"数字员工输出契约异常，仅关闭自报: name={agent.name} "
                            f"group_name={agent.group_name} field=output_schema",
                        )
                    agents.append(agent.to_AgentInfo())
            except Exception as exc:  # noqa: BLE001 - 单条脏数据跳过，保全整批同步
                # 只带姓名、项目组与**结构化**错误摘要：整条记录（含 signing_key 私钥密文）
                # 绝不能进日志，而 pydantic 的 ``str(ValidationError)`` 会回显输入取值片段，
                # 故此处用 describe_api_failure 的 detail（校验错误只给字段路径）
                label = item if isinstance(item, Mapping) else {}
                log_warning(
                    "跳过非法数字员工数据: name=%s group_name=%s error=%s detail=%s",
                    label.get("name"),
                    label.get("group_name"),
                    type(exc).__name__,
                    describe_api_failure(exc)["detail"],
                )
                continue
        return agents

    # 沙箱创建成功后回调通知后端数字员工的信息
    async def skill_digital_worker_create_callback(
        self,
        digital_worker_id: str,
        status: Literal["success", "failed"],
        agent_url: str,
        sandbox_id: str,
        reason: str = "",
    ) -> None:
        """云端数字员工创建回调"""
        url = "/agent/skill-digital-worker/callback"
        data = {
            "digital_worker_id": digital_worker_id,
            "status": status,
            "agent_url": agent_url,
            "sandbox_id": sandbox_id,
            "reason": reason,
        }
        # retry=True：显式声明幂等——同一 digital_worker_id 的终态通知，重放只是覆盖同一份
        # 状态（不累积计数）。若平台侧改为累积语义需回收
        async with self._transport.request(
            url, "POST", jsondata=data, retry=True
        ) as response:
            response.raise_for_status()
