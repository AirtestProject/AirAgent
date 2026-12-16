# coding=utf-8
"""知识库端点资源。"""

from __future__ import annotations

from webapi.models.knowledge import (
    KnowledgeBaseDocumentResponse,
    KnowledgeBaseResponse,
)
from webapi.response_parsing import parse_response_models
from webapi.transport import WebPlatformTransport


class KnowledgeResource:
    """知识库端点（``/agent/chat-session/bm_docsets``、``/agent/chat-session/bm_chat``）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def query_knowledge_bases(self, session_id: str) -> list[KnowledgeBaseResponse]:
        """异步查询知识库列表。"""
        knowledge_bases_url = f"/agent/chat-session/bm_docsets?session_id={session_id}"
        async with self._transport.request(knowledge_bases_url) as response:
            response.raise_for_status()
            return parse_response_models(
                response, KnowledgeBaseResponse, endpoint=knowledge_bases_url
            )

    async def query_knowledges(
        self,
        session_id: str,
        knowledge_base_ids: list[str],
        query_str: str,
    ) -> list[KnowledgeBaseDocumentResponse]:
        """异步查询知识库文档。"""
        query_knowledge_url = "/agent/chat-session/bm_chat"
        data = {
            "session_id": session_id,
            "input": query_str,
            "docset_id": knowledge_base_ids,
        }
        # retry=True：显式声明幂等——bm_chat 是"检索"语义（POST 只是传参形态），重放无副作用
        async with self._transport.request(
            query_knowledge_url, "POST", jsondata=data, retry=True
        ) as response:
            response.raise_for_status()
            return parse_response_models(
                response, KnowledgeBaseDocumentResponse, endpoint=query_knowledge_url
            )
