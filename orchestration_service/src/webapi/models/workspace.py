# coding=utf-8
"""工作区文件相关 DTO。"""

from __future__ import annotations

from pydantic import BaseModel


class WorkspaceFileData(BaseModel):
    path: str = ""
    url: str | None = None
    size: int
    filename: str


class WorkspaceFileResponse(BaseModel):
    files: list[WorkspaceFileData]
    total_count: int
    total_size: int
