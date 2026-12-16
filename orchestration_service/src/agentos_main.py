# coding=utf-8
# agentOS入口

from __future__ import annotations

from dotenv import load_dotenv
load_dotenv()

import logging
from os import getenv
from typing import TYPE_CHECKING

# monkey patch agno框架的一些问题
from agno_monkey_patch import patch
patch()

from configuration import Configuration, RunMode, use_config

if TYPE_CHECKING:
    from agno.os import AgentOS
    from fastapi import FastAPI


def _build_app(config: Configuration) -> tuple[AgentOS, FastAPI]:
    """按运行模式选择装配模块并构造应用。

    三种模式的装配细节分别内聚在 ``full_app`` / ``session_readonly_app`` /
    ``fault_test_app``，本入口只做模式判定：只读模式不会导入 ``full_app``，也就
    不会触达任何编排启动项；故障注入模式同理只导入自己的装配模块。

    Args:
        config: 当前生效配置。

    Returns:
        ``(agent_os, app)``：前者供 ``serve`` 使用，后者即 ASGI 应用。
    """
    if config.run_mode == RunMode.SESSION_READ_ONLY:
        from session_readonly_app import build_session_readonly_app

        return build_session_readonly_app(config)

    if config.run_mode == RunMode.FAULT_TEST:
        from fault_test_app import build_fault_test_app

        return build_fault_test_app(config)

    from full_app import build_full_app

    return build_full_app(config)


runtime_env = getenv("ENV", "prod")

if runtime_env == "prod":
    # AgentOS生产环境下，设置logger级别为ERROR，
    # 避免因为使用流式输出，中间过程会因为output_schema验证失败而输出过多的WARNING日志
    logging.getLogger("agno").setLevel(logging.ERROR)

config = use_config(runtime_env)
config.is_async = True


agent_os, app = _build_app(config)


if __name__ == "__main__":
    agent_os.serve(
        app="agentos_main:app", 
        host="0.0.0.0",
        port=8003,
    )
