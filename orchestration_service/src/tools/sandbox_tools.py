"""SandboxBashTool - 在 OpenSandbox 远程沙箱中执行 Shell 命令。"""

from typing import Optional
from datetime import timedelta

from agno.run import RunContext
from agno.tools import Toolkit
from opensandbox.models.execd import RunCommandOpts

from sandbox.sandbox_session import AsyncSandboxSession
from sandbox.availability import get_run_sandbox_availability
from sandbox._shutil import format_execution, friendly_error

DEFAULT_TIMEOUT_MS = 120_000
DEFAULT_WORKDIR = "/workspace"


class SandboxToolKit(Toolkit):
    def __init__(self):
        tools = [
            (self.sandbox_bash, "sandbox_bash"),
        ]
        super().__init__(
            name="sandbox_tools",
            async_tools=tools,
            instructions=(
                "沙箱处于独立网络环境，`sandbox_bash` 中的 curl、ping 等网络探测命令通常会失败。"
                "其结果不能证明接口或 URL 不可访问，不得用 `sandbox_bash` 复测子 Agent 的连通性错误。"
            ),
            add_instructions=True,
        )

    async def sandbox_bash(
        self,
        command: str,
        description: str,
        workdir: Optional[str] = None,
        timeout: Optional[int] = None,
        merge_stderr: bool = False,
        run_context: Optional[RunContext] = None,
    ) -> str:
        """在沙箱 Shell 中执行命令并返回输出。

        命令在远程沙箱里以 bash -c 形式运行（沙箱永远是 Linux）。
        适用于 git、pip、npm、构建命令等终端操作。
        不要用此工具进行文件读写——请使用 sandbox_read / sandbox_write / sandbox_edit。
        不要用此工具执行 skill 脚本（如 .skills/ 目录下的脚本）——必须改用
        get_skill_script(execute=True)：只有那条路径会注入 skill 声明的沙箱环境变量
        （如鉴权 token），用本工具执行 skill 脚本会因缺少环境变量而失败。
        不要用此工具探测数字员工接口或 URL 的连通性（如 curl、ping）：沙箱处于独立网络环境，
        探测通常都会失败，不能据此判断目标是否可达；连通性以相应工具调用返回的错误信息为准。
        当执行pip命令时，**必须**加上 `--break-system-packages` 参数将python包安装到系统目录。

        Args:
            command (str): 要执行的 Shell 命令。
            description (str): 用动词开头的简短描述（5-10 字），如
                "list workspace files" / "run unit tests"，便于工具调用日志阅读。
            workdir (str): 命令执行的工作目录，默认 /workspace。
            timeout (int): 超时时间，单位毫秒，默认 120000（2 分钟）。
            merge_stderr (bool): 把 stderr 重定向并入 stdout，输出顺序更接近实际终端
                显示（适合需要看 make / pytest 等程序按时间顺序输出的场景）。默认 False，
                stderr 单独标记在 [stderr] 后面。
        """
        availability = get_run_sandbox_availability(run_context)
        if not availability.enabled:
            return availability.reason
        timeout_sec = (timeout or DEFAULT_TIMEOUT_MS) / 1000.0
        cwd = workdir or DEFAULT_WORKDIR

        if merge_stderr:
            command = f"({command}) 2>&1"

        try:
            async with await AsyncSandboxSession.for_run_context(run_context) as session:
                opts = RunCommandOpts(
                    working_directory=cwd,
                    timeout=timedelta(seconds=timeout_sec),
                )
                execution = await session.commands.run(command, opts=opts)
        except Exception as e:
            return friendly_error("execute command", e)

        return format_execution(execution)
