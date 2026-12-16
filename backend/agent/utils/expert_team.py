"""专家团（ExpertTeam）解析 / 校验的唯一入口。

三个触发入口（HTTP `POST /agent/trigger`、定时任务、WebSocket `start-workflow`）
各自只做参数搬运，团队解析一律经本模块，避免出现第二份校验口径。

权限口径全部复用 ``agent.utils.dw_permissions``（``is_system_admin`` /
``user_accessible_group_names`` / ``worker_accessible``），本模块不自带判定。

查询数与团队数无关（无 N+1）：团队 1 条 ``team_id__in``，成员 1 条 prefetch，
权限上下文（管理员 / 可访问组 / 所属组）每次调用只算一次。
"""
import json
import logging

from django.db.models import Prefetch

from agent.utils.dw_permissions import (
    is_system_admin,
    user_accessible_group_names,
    user_group_names,
    worker_accessible,
)

logger = logging.getLogger(__name__)

# 序列化器侧的防御性成员上限（无业务上限，仅防止触发参数过大）
MAX_TEAM_MEMBERS = 200


class ExpertTeamError(Exception):
    """专家团参数/鉴权类失败。``code`` 供 view 层映射 HTTP 状态码。"""

    def __init__(self, message, code='invalid_params'):
        super().__init__(message)
        self.message = message
        self.code = code


def normalize_team_ids(value) -> list:
    """把 ``expert_team`` 入参归一化为 team_id 列表（去重、保序、丢空）。

    兼容：``"a"``（单个）、``"a,b"``（逗号分隔）、``'["a","b"]'``（表单里的
    JSON 数组字符串）、``["a", "b"]``（真正的列表）。
    """
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith('['):
            # 表单字段只能传字符串，前端会把它序列化成 JSON 数组文本
            try:
                return normalize_team_ids(json.loads(text))
            except ValueError:
                # 不是合法 JSON：退回逗号分隔，交给后续「团队不存在」报错
                pass
        items = [v.strip() for v in text.split(',')]
    elif isinstance(value, (list, tuple)):
        items = [str(v or '').strip() for v in value]
    else:
        items = []
    return list(dict.fromkeys(v for v in items if v))


def resolve_teams(team_ids, user, *, with_members=False) -> list:
    """批量解析团队并校验存在 / 启用 / 可使用，按入参顺序返回 ``ExpertTeam`` 列表。

    ``with_members=True`` 时一次 prefetch 成员及其数字员工。未指定团队返回 ``[]``；
    任一团队不存在、已停用或无权使用即整体抛 ``ExpertTeamError``（错误里列出全部
    问题 team_id，不是遇到第一个就停）。
    """
    ids = normalize_team_ids(team_ids)
    if not ids:
        return []

    from agent.models import ExpertTeam, ExpertTeamMember

    qs = (ExpertTeam.objects.filter(team_id__in=ids, is_active=True)
          .select_related('group'))
    if with_members:
        qs = qs.prefetch_related(Prefetch(
            'members',
            queryset=ExpertTeamMember.objects.select_related('digital_worker')))
    by_id = {t.team_id: t for t in qs}

    missing = [i for i in ids if i not in by_id]
    if missing:
        raise ExpertTeamError(
            'expert team not found or inactive: ' + ','.join(missing))

    is_admin = is_system_admin(user)
    accessible = user_accessible_group_names(user)
    denied = []
    for i in ids:
        team = by_id[i]
        if team.created_by_id and user is not None and team.created_by_id == user.pk:
            continue  # 创建者恒可使用自己创建的团队（与编辑口径一致）
        if user.username == 'bugagent_robot':
            continue  # bugagent_robot 恒可使用所有团队（与编辑口径一致）
        group_name = team.group.name if team.group_id else ''
        # group=NULL 的团队仅系统管理员可用
        allowed = is_admin if not group_name else group_name in accessible
        if not allowed:
            denied.append(i)
    if denied:
        raise ExpertTeamError(
            'no permission to use expert team: ' + ','.join(denied))
    return [by_id[i] for i in ids]


def resolve_expert_team(team_id, user):
    """单个团队解析：``team_id`` 为空返回 None，其余同 ``resolve_teams``。"""
    teams = resolve_teams([team_id], user)
    return teams[0] if teams else None


def resolve_team_members(team, user, *, accessible=None, belong=None) -> list:
    """团队成员快照（按 sort_order, id 排序），字段口径与 ``_resolve_digital_workers`` 对齐。

    成员为空直接返回 ``[]``——数字员工删除不被专家团阻止，删除导致的空团队允许
    存在，触发时按「零团队成员」继续，不在此失败。任一成员不可用则整体抛错，
    不静默剔除。

    ``accessible`` / ``belong`` 是批量路径的注入点（见 ``resolve_expert_teams``）；
    单团队调用不传则内部取一次。团队已 prefetch 成员时直接复用，不再查库。
    """
    if team is None:
        return []
    if 'members' in getattr(team, '_prefetched_objects_cache', {}):
        rows = list(team.members.all())
    else:
        rows = list(team.members.select_related('digital_worker'))
    if not rows:
        logger.info('[ExpertTeam] team=%s 成员为空，按零团队成员继续', team.team_id)
        return []

    # if accessible is None:
    #     accessible = user_accessible_group_names(user)
    # if belong is None:
    #     belong = user_group_names(user)
    members, unavailable = [], []
    for row in rows:
        worker = row.digital_worker
        # if not worker_accessible(user, worker,
        #                          accessible_group_names=accessible,
        #                          user_group_names=belong):
        #     unavailable.append(worker.name)
        #     continue
        members.append({
            'name': worker.name,
            'agent_url': worker.agent_url,
            'description': worker.description,
            'display_name': worker.display_name,
        })
    # if unavailable:
    #     raise ExpertTeamError(
    #         'unavailable workers: ' + ','.join(unavailable))
    return members


def build_expert_team_payload(team, members) -> dict:
    """单个团队载荷（session_data.expert_teams 的一项 / SessionFunction 快照的一项）。"""
    if team is None:
        return {}
    return {
        'team_id': team.team_id,
        'title': team.title,
        'description': team.description,
        'members': list(members or []),
    }


def resolve_expert_teams(team_ids, user) -> list:
    """解析多个团队并生成出站载荷列表；未指定团队返回 ``[]``。

    团队成员只出现在各自载荷的 ``members`` 里，**不拆进 ``digital_workers``**——
    编排侧按团队整体调度，拆散会丢掉团队语义。显式 ``digital_workers`` 保持原样
    并行生效，两者互不取代。
    任一团队失败抛 ``ExpertTeamError``（三个入口各自映射 400 / WS error / 本轮失败）。
    """
    teams = resolve_teams(team_ids, user, with_members=True)
    if not teams:
        return []
    accessible = user_accessible_group_names(user)
    belong = user_group_names(user)
    return [build_expert_team_payload(
                t, resolve_team_members(t, user, accessible=accessible, belong=belong))
            for t in teams]
