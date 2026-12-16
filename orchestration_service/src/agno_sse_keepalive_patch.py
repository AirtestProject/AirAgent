# coding=utf-8
"""丢弃远端 AgentOS SSE 流里的保活与信息型帧，消除误报的 ERROR/WARNING 噪声。

## 问题

数字员工所在的远端 AgentOS 在长任务执行期间会周期性推送保活帧，形如::

    data: {"created_at":1793328309,"event":"heartbeat","workflow_id":"pipeline_workflow",...}

线上日志中 ``pipeline_workflow`` 的每个活跃 run 每 30 秒一帧；另有远端
用大小写混写并附 ``event_type`` 的形态推送同一语义::

    data: {"event":"Heartbeat","event_type":"heartbeat","session_id":"...",...}

此外远端工作流会在流上推送会话元数据帧::

    data: {"event":"WorkflowSessionInfo","session_id":"...","user_id":"...",...}

这些帧都不属于 agno 事件模型：``WORKFLOW_RUN_EVENT_TYPE_REGISTRY`` 里没有对应
条目，于是 ``workflow_run_output_event_from_dict`` 抛
``ValueError: Unknown workflow event type: ...``。

``AgentOSClient._parse_sse_events`` 对该 ``ValueError`` 只 ``continue``，事件流本身
不会中断（帧被丢弃），但它用 ``logger.exception`` 打印**完整堆栈**且级别是 ERROR。
长任务跑几小时就刷出上百条看似故障的 ERROR，真正的错误被淹没。

agent 流另有形态相同的保活帧::

    data: {"event":"RunKeepAlive","agent_id":"remote-agent",...}

它走的不是 agno 的事件工厂，而是本项目的兜底工厂（``agno_monkey_patch``）：未知
类型降级为 ``CustomEvent`` 并打一条带整份载荷的 WARNING（每 4～12 秒一帧，单 run
可达数百条）。降级后的事件还会继续流入业务管道——推给 SSE 订阅端、写进
``agno_runs.run_data``（``RunKeepAlive`` 不在 ``EventStorageFilterMixin`` 的跳过
集合里），既无业务价值又放大存储与回放开销。因此这里按"可忽略帧"直接丢弃，不再
降级成 ``CustomEvent``。

## 做法

包一层 ``AgentOSClient._parse_sse_events``：事件进入 ``event_parser`` 之前，把
``event`` / ``event_type`` 命中可忽略类型的字典替换成模块级哨兵；原方法 yield
出来后丢弃该哨兵。

这样做的原因：

- 不复制 agno 的逐行 SSE 解析逻辑，agno 小版本改动（行号、解析细节）不会让补丁失效；
- 只丢弃明确列出的可忽略类型（保活 + 信息型元数据，原行为也是丢弃只是带堆栈），
  其它未知事件仍走 agno 原逻辑（仍是 ERROR + 堆栈），不会把"远端新增了真实事件
  类型"这类问题一起吞掉；
- 可忽略帧仍会被读取，底层连接活动与读超时行为不变，只是不再做事件反序列化；
- 可忽略帧静默丢弃（连 debug 都不逐帧打）：安装时一条 INFO 已说明忽略范围，逐帧
  日志在秒级保活频率下本身就是噪声。

``_parse_sse_events`` 是 agent / team / workflow 三类远程流共用的唯一解析入口，
一处包装即全覆盖。
"""

from __future__ import annotations

from typing import Any, AsyncIterator, Callable, Dict

from agno.utils.log import logger

# 远端可忽略帧的事件类型（取值统一小写比较；同时检查 ``event`` 与 ``event_type``
# 两个键，覆盖 ``{"event":"Heartbeat","event_type":"heartbeat"}`` 这类混写形态）：
# - heartbeat：工作流保活帧，只用于保持连接活跃，不属于 agno 事件模型；
# - runkeepalive：agent 流保活帧，原先会被兜底工厂降级成 ``CustomEvent`` 并打
#   WARNING（还会计入 run_data），这里一并丢弃；
# - workflowsessioninfo：远端工作流推送的会话元数据（session_id / user_id 等），
#   纯信息型载荷，agno 事件模型同样没有对应类型，原行为也是丢弃。
# 远端若再引入其它可忽略帧（如 ping），在此补充即可，不要把未知事件整体放行。
_QUIET_EVENT_TYPES = frozenset({"heartbeat", "runkeepalive", "workflowsessioninfo"})

# 解析器返回值哨兵：表示"这一帧是可忽略帧，应丢弃"。模块级单例保证身份比较稳定，
# 不与真实事件对象（包括值为 None 的情况）混淆。
_SKIP = object()


def _is_quiet_event(event_dict: Any) -> bool:
    """判断一帧远端 SSE 事件是否属于可忽略类型。

    Args:
        event_dict: SSE ``data:`` 行反序列化出的字典。

    Returns:
        bool: ``event`` 或 ``event_type`` 任一键（不区分大小写）命中
        ``_QUIET_EVENT_TYPES`` 时为 True；畸形载荷（非字典、字段非字符串）为 False，
        交回 agno 原逻辑按未知事件处理。
    """
    if not isinstance(event_dict, dict):
        return False
    for key in ("event", "event_type"):
        value = event_dict.get(key)
        if isinstance(value, str) and value.strip().lower() in _QUIET_EVENT_TYPES:
            return True
    return False


def install() -> None:
    """安装补丁（幂等；由 ``agno_monkey_patch.patch()`` 启动时调用一次）。"""
    from agno.client.os import AgentOSClient

    # agno 未来若重构掉该私有方法，补丁降级为告警而不是让应用启动失败。
    original = getattr(AgentOSClient, "_parse_sse_events", None)
    if original is None:
        logger.warning(
            "AgentOSClient 缺少 _parse_sse_events，跳过远端 SSE 保活事件过滤补丁"
        )
        return
    if getattr(original, "_sse_keepalive_patched", False):
        return

    async def patched_parse_sse_events(
        self: Any,
        raw_stream: AsyncIterator[str],
        event_parser: Callable[[Dict[str, Any]], Any],
        *args: Any,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """在 agno 原解析器外面加一层保活帧过滤，其余行为完全透传。"""

        def parser_with_keepalive_filter(event_dict: Dict[str, Any]) -> Any:
            # 先做类型判断再匹配，避免畸形载荷在集合查找时抛 TypeError
            # （agno 原逻辑此时会走 ValueError 分支被吞掉）。
            if _is_quiet_event(event_dict):
                # 静默丢弃：保活帧按秒级频率到达，逐帧打日志（哪怕 debug）本身就是
                # 噪声源；补丁安装时会打一条 INFO 说明已忽略的类型，足够定位。
                return _SKIP
            return event_parser(event_dict)

        async for event in original(
            self, raw_stream, parser_with_keepalive_filter, *args, **kwargs
        ):
            if event is _SKIP:
                continue
            yield event

    patched_parse_sse_events._sse_keepalive_patched = True  # type: ignore[attr-defined]
    AgentOSClient._parse_sse_events = patched_parse_sse_events  # type: ignore[method-assign]
    logger.info(
        "Patched AgentOSClient._parse_sse_events: "
        "忽略远端 SSE 保活/信息帧（heartbeat, RunKeepAlive, WorkflowSessionInfo）"
    )
