"""应用构建前显式安装可选能力；未配置时公共内核使用空扩展集合。"""

from importlib import import_module

from agno.utils.log import log_info

from settings import get_settings


def install_configured_extensions(*, read_only: bool = False) -> None:
    """按声明顺序安装；只读应用仅注册读取能力，配置错误使启动失败。"""
    for entry in get_settings().extension_installers:
        entry = entry.strip()
        module, separator, name = entry.partition(":")
        if not separator or not module or not name.isidentifier():
            raise ValueError("扩展安装入口必须为 module:function")
        installer = getattr(import_module(module), name)
        if read_only:
            installer(read_only=True)
        else:
            installer()
    # 漏配扩展不会报错，只会静默缺失能力，故固定输出装配清单便于核对。
    log_info(f"扩展装配完成：{describe_extensions() or '未安装任何扩展'}")


def describe_extensions() -> str:
    """按扩展点列出已注册的键，如 ``workers=memory,l3; lifecycle=l3``。"""
    from extensions import events, execution, lifecycle, main_agent_tools, projections, workers

    points = {
        "execution": execution,
        "main_agent_tools": main_agent_tools,
        "workers": workers, "projections": projections, "events": events,
        "lifecycle": lifecycle,
    }
    return "; ".join(
        f"{name}={','.join(module.keys())}"
        for name, module in points.items() if module.keys()
    )


def freeze_extensions() -> None:
    """开始接收请求前固定所有处理链，运行期禁止增加或注销处理器。"""
    from extensions import (
        events, execution, lifecycle, main_agent_tools, projections, resources, workers,
    )
    from mixin.response_stream_mixin import ResponseStreamMixin

    for module in (events, execution, lifecycle, main_agent_tools, projections, resources, workers):
        module.freeze()
    ResponseStreamMixin.freeze_hooks()
