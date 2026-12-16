# coding=utf-8
"""知识库相关 DTO。"""

from __future__ import annotations

from pydantic import BaseModel


class KnowledgeBaseResponse(BaseModel):
    env: str
    name: str
    docset_id: str
    # 层级标签可能缺失，声明为可选
    hierarchical_labels: list[str] | None = None
    # 知识库描述，可选字段
    description: str | None = None


class KnowledgeBaseDocumentResponse(BaseModel):
    content: str
    docset_id: str
