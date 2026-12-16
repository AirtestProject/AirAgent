# coding=utf-8

from __future__ import annotations

import mimetypes

import httpx
from agno.run import RunContext
from agno.tools.toolkit import Toolkit

from webapi import get_webapi_client
from webapi.models import WorkspaceFileData

_MAX_LIST_OUTPUT_CHARS = 8000
_MAX_READ_FILE_CHARS = 4000
_BINARY_SAMPLE_BYTES = 8192

_TEXT_MIME_TYPES = frozenset(
    {
        "application/json",
        "application/ld+json",
        "application/javascript",
        "application/x-javascript",
        "application/xml",
        "application/yaml",
        "application/x-yaml",
        "application/toml",
        "application/x-toml",
    }
)

_TEXT_FILE_SUFFIXES = frozenset(
    {
        ".cfg",
        ".conf",
        ".csv",
        ".env",
        ".ini",
        ".json",
        ".jsonl",
        ".log",
        ".md",
        ".py",
        ".rst",
        ".sql",
        ".toml",
        ".tsv",
        ".txt",
        ".xml",
        ".yaml",
        ".yml",
    }
)

_BINARY_FILE_SUFFIXES = frozenset(
    {
        ".7z",
        ".avi",
        ".bmp",
        ".doc",
        ".docx",
        ".gif",
        ".gz",
        ".jpeg",
        ".jpg",
        ".mov",
        ".mp3",
        ".mp4",
        ".ods",
        ".odt",
        ".pdf",
        ".png",
        ".ppt",
        ".pptx",
        ".rar",
        ".tar",
        ".webp",
        ".xls",
        ".xlsx",
        ".zip",
    }
)


class WorkspaceToolKit(Toolkit):
    """工作区文件访问工具集。"""

    def __init__(self) -> None:
        """初始化工作区工具并注册异步方法。

        Returns:
            None
        """
        self.client = get_webapi_client()
        tools = [
            (self.workspace_list_files, "workspace_list_files"),
            (self.workspace_read_file, "workspace_read_file"),
        ]
        super().__init__(
            name="workspace_tools",
            async_tools=tools,
            instructions=(
                "查询组或团队工作区文件时，使用 `workspace_list_files` 或 `workspace_read_file` 并设置 "
                "`query_group_workspace=True`。这两个工具不能查询知识库，也不要用于读取用户上传的附件。"
                "无法区分用户要查文件还是知识库时，不得臆测。"
            ),
            add_instructions=True,
        )

    async def workspace_list_files(
        self,
        run_context: RunContext,
        path: str,
        query_group_workspace: bool = False,
        include_download_url: bool = False,
    ) -> str:
        """获取工作区指定目录下的所有文件信息。

        Args:
            path: 需要查询的工作区目录路径。如果路径是一个目录，结尾需要加上'/'字符；如果需要查询根目录，该字段传入'/'。
            query_group_workspace: 是否查询群组工作区。False 时查询个人工作区。
            include_download_url: 是否在返回结果中包含下载链接。默认为 False

        Returns:
            str: Markdown 表格格式的文件信息列表。
        """
        normalized_path = path.strip()
        if not normalized_path:
            return "查询失败：请提供需要查询的工作区目录路径。"

        # 根目录特殊处理
        if normalized_path == "/":
            normalized_path = ""

        if not run_context.session_id:
            return "查询失败：当前运行上下文缺少 session_id，无法访问工作区。"

        try:
            files = await self.client.workspace.list_workspace_files(
                session_id=run_context.session_id,
                path=normalized_path,
                query_group_workspace=query_group_workspace,
            )
        except httpx.TimeoutException:
            return "查询工作区文件超时，请稍后重试。"
        except Exception as exc:  # noqa: BLE001
            output = f"查询工作区文件失败：{exc}"
        else:
            output = self._format_workspace_files(files, include_download_url)

        if len(output) <= _MAX_LIST_OUTPUT_CHARS:
            return output
        notice = (
            f"\n\n[输出内容已截断，最多返回 {_MAX_LIST_OUTPUT_CHARS} 个字符。"
            "要查看沙箱中的文件，可改用 `sandbox_bash` 执行 `ls -la /workspace`。]"
        )
        return output[: _MAX_LIST_OUTPUT_CHARS - len(notice)] + notice

    async def workspace_read_file(
        self,
        run_context: RunContext,
        file_path: str,
        query_group_workspace: bool = False,
    ) -> str:
        """读取**工作区目录**中的文件内容。

        必须先用 `workspace_list_files` 列出工作区内容，确认目标文件存在于工作区中，再调用本工具。
        不要凭对话中的文件名直接调用本工具，会话附件、用户信息中提及的外部文件都不在工作区，不能使用本工具读取。

        Args:
            file_path: 需要读取的工作区文件路径。
            query_group_workspace: 是否阅读组工作区的文件。False 时使用个人工作区。

        Returns:
            str: 文件内容。
        """
        normalized_path = file_path.strip()
        if not normalized_path or normalized_path == "/" or normalized_path.endswith('/'):
            return "读取失败：请提供需要读取的工作区文件路径，而不是空路径或目录路径。"

        if self._is_known_binary_file(normalized_path):
            return "不支持阅读该文件内容：仅支持文本格式文件。"

        try:
            local_file = await self.client.workspace.download_file_from_workspace(
                session_id=run_context.session_id,
                path=normalized_path,
                group_workspace=query_group_workspace,
            )
            file_bytes = local_file.read_bytes()
        except httpx.TimeoutException:
            return "读取工作区文件超时，请稍后重试。"
        except FileNotFoundError as exc:
            return f"读取失败：{exc}"
        except Exception as exc:  # noqa: BLE001
            return f"读取工作区文件失败：{exc}"

        content = self._decode_text_file(file_bytes)
        if content is None:
            return "不支持阅读该文件内容：仅支持文本格式文件。"

        return self._truncate_file_content(content)

    @staticmethod
    def _format_workspace_files(
        files: list[WorkspaceFileData],
        include_download_url: bool = True,
    ) -> str:
        """将工作区文件信息格式化为 Markdown 表格。

        Args:
            files: 工作区文件信息列表。
            include_download_url: 是否在返回结果中包含下载链接列。默认为 True。

        Returns:
            str: Markdown 表格文本。
        """
        if not files:
            return "指定目录下没有文件。"

        if include_download_url:
            lines = [
                "| 文件名 | 路径 | 大小（字节） | 下载链接 |",
                "| --- | --- | ---: | --- |",
            ]
            for file_data in files:
                lines.append(
                    "| "
                    f"{WorkspaceToolKit._escape_markdown_table_cell(file_data.filename)} | "
                    f"{WorkspaceToolKit._escape_markdown_table_cell(file_data.path)} | "
                    f"{file_data.size} | "
                    f"{WorkspaceToolKit._escape_markdown_table_cell(file_data.url or '')} |"
                )
        else:
            lines = [
                "| 文件名 | 路径 | 大小（字节） |",
                "| --- | --- | ---: |",
            ]
            for file_data in files:
                lines.append(
                    "| "
                    f"{WorkspaceToolKit._escape_markdown_table_cell(file_data.filename)} | "
                    f"{WorkspaceToolKit._escape_markdown_table_cell(file_data.path)} | "
                    f"{file_data.size} |"
                )
        return "\n".join(lines)

    @staticmethod
    def _escape_markdown_table_cell(value: str) -> str:
        """转义 Markdown 表格单元格中的特殊字符。

        Args:
            value: 原始单元格文本。

        Returns:
            str: 转义后的单元格文本。
        """
        return value.replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ")

    @staticmethod
    def _is_known_binary_file(file_path: str) -> bool:
        """根据文件名判断是否是明确不支持的二进制格式。

        Args:
            file_path: 工作区文件路径。

        Returns:
            bool: True 表示文件格式明确不是文本文件。
        """
        suffix = (
            "." + file_path.rsplit(".", maxsplit=1)[-1].lower()
            if "." in file_path
            else ""
        )
        if suffix in _TEXT_FILE_SUFFIXES:
            return False
        if suffix in _BINARY_FILE_SUFFIXES:
            return True

        mime_type, _ = mimetypes.guess_type(file_path)
        if mime_type is None:
            return False
        if mime_type.startswith("text/") or mime_type in _TEXT_MIME_TYPES:
            return False
        return mime_type.split("/", maxsplit=1)[0] in {"image", "audio", "video"}

    @staticmethod
    def _decode_text_file(file_bytes: bytes) -> str | None:
        """将文件字节解码为文本，二进制文件返回 None。

        Args:
            file_bytes: 文件原始字节。

        Returns:
            str | None: 解码后的文本；如果文件不是 UTF-8 文本则返回 None。
        """
        if b"\x00" in file_bytes[:_BINARY_SAMPLE_BYTES]:
            return None

        try:
            return file_bytes.decode("utf-8-sig")
        except UnicodeDecodeError:
            return None

    @staticmethod
    def _truncate_file_content(content: str) -> str:
        """截断过长的文件内容以控制工具返回大小。

        Args:
            content: 原始文件内容。

        Returns:
            str: 原始内容或截断后的内容。
        """
        if len(content) <= _MAX_READ_FILE_CHARS:
            return content
        return (
            content[:_MAX_READ_FILE_CHARS]
            + f"\n...[文件内容已截断，仅显示前 {_MAX_READ_FILE_CHARS} 个字符]"
        )
