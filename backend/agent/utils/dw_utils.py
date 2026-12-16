import logging
import uuid

import httpx
from django.conf import settings

from agent.models import DigitalWorker, PlatformSigningKey
from agent.utils import signing
from agent.utils.agno import _build_headers
from api.models import Group

logger = logging.getLogger(__name__)


def fetch_agent_detail(worker, agent_url: str = '') -> dict:
    """按 agent_url 实时拉取数字员工的 agent_detail（GET）。

    优先用传入的 agent_url，缺省回退 worker.agent_url。若 worker 开启鉴权，
    `signing.build_auth_header` 会带上平台签发的 RS256 JWT；未开启或签发失败则不带头。
    拉取失败抛出 httpx 异常，由调用方决定处理方式（此函数不吞异常）。
    """
    url = agent_url or getattr(worker, 'agent_url', '') or ''
    headers = signing.build_auth_header(worker) if worker else {}
    resp = httpx.get(url, headers=headers, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    _tag_input_schema_order(data)
    return data


def _tag_input_schema_order(data: dict) -> None:
    """给 input_schema.properties 每个字段打 index，锁定源顺序。

    JSONField 底层是 postgres jsonb，会重排 object 的 key，导致落库后
    properties 字段顺序丢失。此处在拉取（resp.json 仍为源顺序）后、落库前
    按声明序打 index，前端据此排序即可不受 jsonb 重排影响。
    """
    if not isinstance(data, dict):
        return
    props = (data.get('input_schema') or {}).get('properties')
    if isinstance(props, dict):
        for i, field in enumerate(props.values()):
            if isinstance(field, dict):
                field['internal_inject_index'] = i


def fetch_agent_detail_by_params(agent_url: str, name: str = '', auth_enabled=False,
                                 group_name: str = '', signing_key_id=None) -> dict:
    """无持久化 worker（新建态）时，用请求参数临时构造签名上下文拉取 agent_detail。

    构造一个**未落库**的 DigitalWorker（仅供 `build_auth_header` 签 JWT，绝不 save）：
    按 group_name 解析所属组、按 signing_key_id 解析显式绑定密钥。开启鉴权时带
    平台签发的 RS256 JWT。拉取失败抛 httpx 异常，由调用方处理。
    """
    group = Group.objects.filter(name=group_name).first() if group_name else None
    signing_key = (PlatformSigningKey.objects.filter(pk=signing_key_id).first()
                   if signing_key_id else None)
    transient = DigitalWorker(
        name=name, agent_url=agent_url, auth_enabled=bool(auth_enabled),
        group=group, signing_key=signing_key)
    return fetch_agent_detail(transient, agent_url)


def forward_skill_digital_worker(digital_worker_id: str, skills: list, group_name: str = '',
                                 access_token: str = '', auth_user: str = '', cli='claudecode') -> dict:
    """处理 skills 并转发 skill digital worker 创建请求到主 Agent。

    Args:
        digital_worker_id: 数字员工 ID (name)
        skills: 用户传入的技能对象列表 [{skill_id, skill_name, ...}]，不含 url
        group_name: 项目组名称，用于 _process_skills_sync
        access_token: HTTP 层透传的 ACCESS_TOKEN
        auth_user: HTTP 层透传的用户名

    Returns:
        {
            "status": "accepted",
            "digital_worker_id": ...,
            "task_id": ...,
            "skills": [...],        # 处理成功带 url 的技能
            "failed_skills": [...], # 处理失败的技能（原始对象）
        }
    """
    from api.platforms.skills import _process_skills_sync

    task_id = str(uuid.uuid4())
    skill_ids = [s.get('skill_id') for s in skills if s.get('skill_id')]

    failed_details = []
    processed_skills = _process_skills_sync(
        skill_ids, group_name=group_name, collect_failed=failed_details,
        access_token=access_token, auth_user=auth_user)
    processed_ids = {s.get('skill_id') for s in processed_skills if s.get('skill_id')}

    failed_by_id = {f.get('skill_id'): f.get('error') for f in failed_details}
    failed_skills = []
    seen_failed = set()
    for s in skills:
        sid = s.get('skill_id')
        if sid and sid not in processed_ids and sid not in seen_failed:
            seen_failed.add(sid)
            failed_skills.append({**s, 'error': failed_by_id.get(sid, '处理失败')})

    try:
        forward_url = f"{settings.AGNO_BASE_URL.rstrip('/')}/api/skill_digital_worker"
        resp = httpx.post(
            forward_url,
            json={'digital_worker_id': digital_worker_id, 'skills': processed_skills, 'cli': cli},
            headers=_build_headers(),
            timeout=30,
        )
        resp.raise_for_status()
    except Exception as exc:
        logger.warning('[SkillDigitalWorker] 转发主 Agent 失败: %s', exc)

    return {
        'status': 'accepted',
        'digital_worker_id': digital_worker_id,
        'task_id': task_id,
        'skills': processed_skills,
        'failed_skills': failed_skills,
    }
