"""执行准备扩展：运行元数据及附加收尾步骤。

宿主提供可信事实并消费返回值；适配器不能修改员工可见范围、身份或鉴权。
注册对象不保存请求状态。
"""

from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from agno.utils.log import log_warning
from agno.workflow import Step

from extensions.contracts import RunIdentity
from extensions.registry import Registry


@dataclass(frozen=True, slots=True)
class ExecutionContext:
    """当前任务的只读事实引用。"""

    identity: RunIdentity = field(default_factory=RunIdentity)
    session_state: Mapping[str, Any] = field(default_factory=dict)


class ExecutionExtension:
    """无状态执行策略；继承默认实现，只覆盖能力需要的介入点。"""

    def metadata(self, ctx: ExecutionContext) -> Mapping[str, Any]:
        """返回并入会话准备步骤输出的业务标识；只读，不写回会话数据。"""
        return {}

    def steps(self) -> Sequence[Step]:
        """工作流构造时追加的收尾步骤，位于费用汇总之后、最终输出之前。"""
        return ()


_extensions: Registry[ExecutionExtension] = Registry({"metadata": False, "steps": False})
register = _extensions.register
unregister = _extensions.unregister
registered = _extensions.registered
keys = _extensions.keys
freeze = _extensions.freeze
reset = _extensions.reset


def collect_metadata(ctx: ExecutionContext) -> dict[str, Any]:
    """按注册顺序合并元数据；元数据只用于展示，单个扩展失败只告警并跳过。"""
    metadata: dict[str, Any] = {}
    for extension in registered():
        try:
            metadata.update(extension.metadata(ctx))
        except Exception as exc:
            log_warning(f"扩展运行元数据收集失败：{type(extension).__name__} {type(exc).__name__}")
    return metadata


def collect_steps() -> list[Step]:
    """装配扩展收尾步骤；类型或名称错误属于配置错误，在工作流构造时暴露。"""
    steps = [step for extension in registered() for step in extension.steps()]
    if any(not isinstance(step, Step) for step in steps):
        raise TypeError("扩展工作流步骤必须为 Step")
    names = [step.name for step in steps]
    if len(names) != len(set(names)):
        raise ValueError("扩展工作流步骤名称重复")
    return steps
