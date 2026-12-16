"""知识库会话相关逻辑：bm_chat。

从 agent/views.py 中抽离，视图层仅保留 DRF action 装饰器与薄封装。
"""
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from rest_framework import status
from rest_framework.response import Response

from agent.models import SessionFunction
from api.platforms.internal import get_bm_url, resolve_bm_project
from api.platforms.proxy import proxy_api_stream_as_json_request

logger = logging.getLogger(__name__)


def handle_bm_chat(request, session, bm_docset_id, input_text):
    """POST /chat-session/bm_chat/ 的业务逻辑。入参已由视图层核验。

    对多个 docset 并发发起 chat 请求，聚合每个 docset 的回复。
    """
    session_id = session.session_id

    # 优先从 SessionFunction 读取 bm_docsets（session.bm_docsets 字段已移除）
    sf_bm_docsets = []
    seen_docset_ids = set()  # 用于记录已经见过的docset_id，避免重复

    for item in SessionFunction.objects.filter(
            session_id=session_id).values_list('bm_docsets', flat=True):
        if item:
            for docset_item in item:
                docset_id = docset_item.get('docset_id')
                if docset_id and docset_id not in seen_docset_ids:
                    sf_bm_docsets.append(docset_item)
                    seen_docset_ids.add(docset_id)
                elif not docset_id:  # 如果没有docset_id，仍然添加
                    sf_bm_docsets.append(docset_item)

    # 预先构建 docset_id -> env 的映射字典，避免重复查找
    docset_env_map = {}
    for docset in sf_bm_docsets:
        docset_id = docset.get('docset_id')
        if docset_id:
            docset_env_map[docset_id] = docset.get('env', 'office')

    project_code = resolve_bm_project(session.group.name)

    def fetch_docset_response(doc_id):
        """为单个 docset_id 获取回复"""
        # 从映射字典中获取对应的 env，如果找不到使用默认值
        env = docset_env_map.get(doc_id, 'office')
        if doc_id not in docset_env_map:
            logger.warning(f"未找到 docset_id {doc_id} 对应的 env，使用默认值 office")

        bm_base_url = get_bm_url(env)
        chat_url = f"{bm_base_url}/@{doc_id}:chat"

        # 设置合理的超时时间（60秒），避免单个请求阻塞太久
        response = proxy_api_stream_as_json_request(
            request,
            url=chat_url,
            method='POST',
            json_data={'input': input_text},
            project=project_code,
            timeout=60,
        )
        return response.data

    # 多个 docset_id 时使用线程池并发请求
    # 限制最大并发数为 10，避免过多并发请求导致资源耗尽
    max_workers = min(len(bm_docset_id), 10)
    results = []
    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_docset = {
                executor.submit(fetch_docset_response, doc_id): doc_id
                for doc_id in bm_docset_id
            }

            for future in as_completed(future_to_docset):
                doc_id = future_to_docset[future]
                try:
                    result = future.result()
                    result.update({'docset_id': doc_id})
                    results.append(result)
                except Exception as e:
                    logger.error(f"获取 docset {doc_id} 回复失败: {str(e)}")
                    results.append({'docset_id': doc_id, 'error': str(e)})
    except Exception as e:
        logger.error(f"获取 docset 回复失败（线程池异常）: {str(e)}")
        return Response(status=status.HTTP_500_INTERNAL_SERVER_ERROR, data={'error': str(e)})
    return Response(results, status=200)
