# coding=utf-8
"""工作区文件端点资源。"""

from __future__ import annotations

import tempfile
from pathlib import Path

from webapi.models.workspace import WorkspaceFileData, WorkspaceFileResponse
from webapi.response_parsing import parse_model
from webapi.transport import WebPlatformTransport


class WorkspaceResource:
    """工作区端点（``/agent/s3-browser/*``）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def list_workspace_files(
        self, session_id: str, path: str, query_group_workspace: bool = False
    ) -> list[WorkspaceFileData]:
        """获取指定目录下的文件列表"""
        url = "/agent/s3-browser/download"
        data = {"mode": "url", "session_id": session_id}
        if path:
            data["path"] = path
        if query_group_workspace:
            data["root"] = "group"
        async with self._transport.request(url, "GET", params=data) as response:
            response.raise_for_status()
            retdata = response.json()
            try:
                # 形态探测：目录列表与单文件两种响应形状都合法，故首个不匹配不算错误
                resp = WorkspaceFileResponse.model_validate(retdata)
                return resp.files
            except Exception:
                return [parse_model(retdata, WorkspaceFileData, endpoint=url)]

    async def download_file_from_workspace(
        self, session_id: str, path: str, group_workspace: bool = False
    ) -> Path:
        """下载指定路径下的文件到本地目录，并返回文件路径。"""
        files = await self.list_workspace_files(session_id, path, group_workspace)
        if not files:
            raise FileNotFoundError(f"指定目录下没有文件：{path}")

        file = files[0]
        with tempfile.TemporaryDirectory(prefix=f"workspace_{session_id}_", delete=False) as tmp_dir:
            safe_filename = Path(file.filename).name or "workspace_file"
            file_path = Path(tmp_dir) / safe_filename
            file_path.write_bytes(await self._transport.download(file.url))
            return file_path

    async def upload_file_to_workspace(
        self, session_id: str, path: str, file_name: str, file_content: bytes
    ) -> None:
        """将文件内容保存到指定路径下"""
        url = "/agent/s3-browser/upload"
        data = {
            "session_id": session_id,
            "path": path,
        }
        with tempfile.TemporaryDirectory(prefix=f"upload_{session_id}_") as tmp_dir:
            file_path = Path(tmp_dir) / file_name
            file_path.write_bytes(file_content)
            # retry=False：上传是无幂等键的写操作，重放可能在平台侧产生重复上传
            # （非 seekable 数据流也无法重放），故显式关闭
            async with self._transport.request(
                url,
                "POST",
                jsondata=data,
                files={"file": (file_name, file_path.open("rb"))},
                retry=False,
            ) as response:
                response.raise_for_status()
