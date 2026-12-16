"""共享的小工具与常量。集中放这里避免 6 个工具各自 copy-paste 维护漂移。"""

from typing import Iterable


def sh_quote(s: str) -> str:
    """POSIX shell 单引号转义。"""
    return "'" + s.replace("'", "'\"'\"'") + "'"


# glob/grep 默认跳过的噪声目录
NOISE_DIRS = frozenset(
    {
        "node_modules",
        ".git",
        "__pycache__",
        ".venv",
        "venv",
        "dist",
        "build",
        "target",
        ".tox",
        ".mypy_cache",
        ".pytest_cache",
        "vendor",
        ".next",
        ".nuxt",
    }
)


BINARY_EXTS = frozenset(
    {
        ".exe",
        ".dll",
        ".so",
        ".dylib",
        ".bin",
        ".obj",
        ".o",
        ".pyc",
        ".pyo",
        ".class",
        ".jar",
        ".war",
        ".zip",
        ".tar",
        ".gz",
        ".bz2",
        ".7z",
        ".rar",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".bmp",
        ".ico",
        ".mp3",
        ".mp4",
        ".avi",
        ".mov",
        ".wav",
        ".pdf",
        ".doc",
        ".docx",
        ".xls",
        ".xlsx",
        ".woff",
        ".woff2",
        ".ttf",
        ".eot",
    }
)


TEXT_EXTENSIONS = frozenset(
    {
        ".py",
        ".js",
        ".ts",
        ".tsx",
        ".jsx",
        ".java",
        ".c",
        ".cpp",
        ".h",
        ".hpp",
        ".cs",
        ".go",
        ".rs",
        ".rb",
        ".php",
        ".swift",
        ".kt",
        ".lua",
        ".sh",
        ".bash",
        ".zsh",
        ".fish",
        ".ps1",
        ".bat",
        ".cmd",
        ".json",
        ".yaml",
        ".yml",
        ".toml",
        ".ini",
        ".cfg",
        ".conf",
        ".xml",
        ".html",
        ".htm",
        ".css",
        ".scss",
        ".less",
        ".md",
        ".rst",
        ".txt",
        ".log",
        ".csv",
        ".tsv",
        ".sql",
        ".graphql",
        ".proto",
        ".dockerfile",
        ".env",
        ".gitignore",
        ".editorconfig",
        ".vue",
        ".svelte",
        ".astro",
        ".r",
        ".m",
        ".mm",
        ".svg",
    }
)


MAX_OUTPUT_LINES = 2000
MAX_OUTPUT_BYTES = 51200  # 50KB


def join_messages(messages) -> str:
    """把 OpenSandbox 的 List[OutputMessage] 拼成多行字符串。

    OpenSandbox SDK 把 stdout/stderr 按"一行一条 OutputMessage"切分，且
    OutputMessage.text **不含末尾换行**。必须用 "\\n".join 而不是 "".join，
    否则多行输出会被首尾相接成一行（典型受害者：ls 列目录、find 输出）。
    """
    if not messages:
        return ""
    return "\n".join(m.text for m in messages)


def format_execution(execution) -> str:
    """把 OpenSandbox Execution 转成纯文本输出。

    - stdout 在前，stderr 在后（带 [stderr] 标记）
    - 非 0 退出码前置 [Exit code: N]
    - error 字段（执行前/中报错）追加 [error] 信息
    - 输出超过 MAX_OUTPUT_LINES / MAX_OUTPUT_BYTES 截断
    """
    stdout = join_messages(execution.logs.stdout)
    stderr = join_messages(execution.logs.stderr)

    parts = []
    if stdout:
        parts.append(stdout)
    if stderr:
        parts.append(f"[stderr]\n{stderr}")
    output = "\n".join(parts) if parts else "(no output)"

    exit_code = execution.exit_code
    if exit_code is not None and exit_code != 0:
        output = f"[Exit code: {exit_code}]\n{output}"

    if execution.error is not None:
        err = execution.error
        output += f"\n[error] {err.name}: {err.value}"

    return _truncate_output(output)


def _truncate_output(output: str) -> str:
    lines = output.split("\n")
    if (
        len(lines) > MAX_OUTPUT_LINES
        or len(output.encode("utf-8", errors="replace")) > MAX_OUTPUT_BYTES
    ):
        kept = lines[:MAX_OUTPUT_LINES]
        truncated = "\n".join(kept)
        if len(truncated.encode("utf-8", errors="replace")) > MAX_OUTPUT_BYTES:
            truncated = truncated[:MAX_OUTPUT_BYTES].rsplit("\n", 1)[0]
        return truncated + f"\n\n... [output truncated, {len(lines)} total lines]"
    return output


def path_has_noise_segment(fpath: str, noise: Iterable[str] = NOISE_DIRS) -> bool:
    """判断绝对/相对路径里是否含噪声目录段。"""
    parts = fpath.split("/")
    return any(p in noise for p in parts)


def friendly_error(action: str, exc: BaseException, *, path: str = "") -> str:
    """把 SDK / 网络 / 文件系统异常翻译成给 agent 看的清晰错误。

    action: 当前在做什么，比如 "read"、"write"、"list"
    path:   涉及的路径（可选，会带在错误后面）
    """
    from sandbox.availability import SandboxDisabledError

    if isinstance(exc, SandboxDisabledError):
        return str(exc)
    msg = str(exc)
    suffix = f": {path}" if path else ""

    # 顺序很重要：先匹配更具体的信号
    if "file not found" in msg.lower() or "not exist" in msg.lower():
        return f"Error: File not found{suffix}"
    if "permission" in msg.lower() and "denied" in msg.lower():
        return f"Error: Permission denied{suffix}"
    if "operation not supported" in msg.lower():
        # geesefs / S3 后端不支持的操作；给 agent 明确提示别再试
        op = "operation"
        for kw in ("chmod", "chown", "symlink", "hardlink"):
            if kw in msg.lower():
                op = kw
                break
        return f"Error: {op} not supported on this filesystem{suffix} (S3-backed mount)"
    if "peer closed connection" in msg.lower() or "connection reset" in msg.lower():
        return f"Error: Sandbox network glitch during {action}, please retry{suffix}"
    if "timeout" in msg.lower() or "timed out" in msg.lower():
        return f"Error: {action} timed out{suffix}"

    short = msg.replace("Unexpected SDK error occurred: ", "").strip()
    if len(short) > 200:
        short = short[:200] + "..."
    return f"Error during {action}{suffix}: {short}"
