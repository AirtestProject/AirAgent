"""数字员工可编辑权限判定（统一口径，供 ViewSet / 序列化器 / 扫码发起复用）。

口径来源（历史实现 DigitalWorkerListSerializer.get_is_editable +
DigitalWorkerViewSet._check_editable），规则（短路）：
  1. 系统管理员 → True
  2. 创建者本人 → True
  3. 项目组管理员且 group 匹配 → True
  4. editable_by='project' 且用户在所属项目组 → True
  5. editable_by='specified' 且 username 在 editable_usernames → True
  6. 其余 → False
"""
from api.models import AdminUser, GroupUser


def is_system_admin(user) -> bool:
    """系统管理员判定（``AdminUser`` 命中）——编辑权限口径的唯一入口。"""
    if user is None or not getattr(user, 'is_authenticated', False):
        return False
    return AdminUser.objects.filter(username=user.username).exists()


def is_group_admin(user, *, group_id=None, group_name='') -> bool:
    """项目组管理员判定（``GroupUser.role == 'GA'``）——按 id 或组名二选一。

    与 ``user_can_edit_worker`` 的第 3 级同源：专家团编辑权限复用本函数，
    避免出现第二份口径。
    """
    if user is None or not getattr(user, 'is_authenticated', False):
        return False
    if group_id is None and not group_name:
        return False
    qs = GroupUser.objects.filter(username=user.username, role='GA')
    qs = (qs.filter(group_id=group_id) if group_id is not None
          else qs.filter(group__name=group_name))
    return qs.exists()


def user_can_edit_expert_team(user, team) -> bool:
    """判定 ``user`` 是否可编辑/删除 ``team``（专家团）。

    与 ``ExpertTeamViewSet._check_editable`` 同口径：系统管理员 / 创建者 /
    团队所属组 GA；``group=NULL`` 的团队仅系统管理员可编辑。
    """
    if user is None or not getattr(user, 'is_authenticated', False):
        return False
    if is_system_admin(user):
        return True
    if team.created_by_id and team.created_by_id == user.pk:
        return True
    if team.group_id and is_group_admin(user, group_id=team.group_id):
        return True
    return False


def user_can_edit_worker(user, worker) -> bool:
    """判定 ``user`` 是否可编辑/发起绑定 ``worker``（数字员工）。

    与 ``DigitalWorkerListSerializer.get_is_editable`` 同口径；未登录用户恒 False。
    """
    if user is None or not getattr(user, 'is_authenticated', False):
        return False

    # 1. 系统管理员
    if is_system_admin(user):
        return True

    # 2. 创建者本人
    if worker.created_by_id and worker.created_by_id == user.pk:
        return True

    # 一次查询拿到用户所有项目组及角色
    group_roles = dict(
        GroupUser.objects.filter(username=user.username)
        .values_list('group_id', 'role')
    )

    # 3. 项目组管理员且 group 匹配
    if worker.group_id and group_roles.get(worker.group_id) == 'GA':
        return True

    # 4/5. 额外可编辑人员
    editable_by = getattr(worker, 'editable_by', 'specified')
    if editable_by == 'project':
        if worker.group_id and worker.group_id in group_roles:
            return True
    elif editable_by == 'specified':
        editable_usernames = getattr(worker, 'editable_usernames', None) or []
        if editable_usernames and user.username in editable_usernames:
            return True

    return False


def is_unconstrained_for_user(user, worker) -> bool:
    """判定该员工对 ``user`` **无组约束**（availability 口径的前两级）。

    命中任一即为无组约束：
      1. ``visibility='global'`` 且 ``review_status='approved'``（全平台可见）；
      2. ``user.username ∈ scope_usernames``（用户级授权）。

    **这是 ``user_can_access_worker`` 判序的前两级，用户级授权与组无关**——授权用户
    可在任意组使用该员工，故第三级（``scope_group_names`` 求交）对命中者不适用。
    ``digital_workers`` 的可用性口径（``agent/all_views/dw_views.py`` 的
    ``_get_availability_condition``）在 ``scope_usernames`` 命中分支同样不引用 group，
    三处一致。

    消费方：子机器人私聊触发组解析（IM 接入层）需要「先判无组
    约束、再谈员工组」的同款判据。实现上 MUST 复用本函数而非就地重写，否则日后口径
    漂移（本函数与 ``user_can_access_worker`` 同源，改一处即两处生效）。
    """
    if worker.visibility == 'global' and getattr(worker, 'review_status', '') == 'approved':
        return True
    if not user or not getattr(user, 'is_authenticated', False):
        return False
    return user.username in (getattr(worker, 'scope_usernames', None) or [])


def user_can_access_worker(user, worker, *, user_group_names=None) -> bool:
    """判定用户是否可访问该数字员工（availability 口径，不含在线状态）。

    ``user_group_names`` 是**批量路径的注入点**：调用方已一次性取好用户所属组名时传入，
    本函数就不再逐员工查 ``GroupUser``。单条判定不传，保持原有查询口径不变。
    """
    if is_unconstrained_for_user(user, worker):
        return True
    if not user or not getattr(user, 'is_authenticated', False):
        return False
    scope_names = getattr(worker, 'scope_group_names', None) or []
    if scope_names:
        if user_group_names is None:
            user_groups = set(GroupUser.objects.filter(
                username=user.username).values_list('group__name', flat=True))
        else:
            user_groups = set(user_group_names)
        if user_groups & set(scope_names):
            return True
    return False


def user_group_names(user) -> set:
    """用户所属项目组名集合（**仅 ``GroupUser`` 归属**，不含管理员 / 部门可见性）。

    这是 ``user_can_access_worker`` 里 ``scope_group_names`` 求交所用的那个集合。
    批量判定时先取一次，再注入给每个员工，避免逐员工 ORM 查询。
    """
    if not user or not getattr(user, 'is_authenticated', False):
        return set()
    username = getattr(user, 'username', '') or ''
    if not username:
        return set()
    return set(GroupUser.objects.filter(username=username)
               .values_list('group__name', flat=True))


def worker_visible_group_names(worker) -> set:
    """员工的**可见组**集合（``scope_group_names``；为空回退 ``{group.name}``）。

    为什么不能只取 ``group``：``scope_group_names`` 才是可见性字段——
    ``user_can_access_worker`` 与 ``_get_availability_condition`` 两处可用性口径都只认它、
    **不认 group**；只看 ``group`` 会给出与可见范围矛盾的答案（线上 9 例二者不一致，
    如 ``tttesttt`` 的 ``group='_demo'`` / ``scope=['demo_group']``）。

    **落点说明**：本函数原先在 IM 接入层，抽出到 ``agent.utils``
    是为了让 ``memory`` 侧（提供链的身份核验）能复用同一口径而**不引入 memory→IM 接入层
    的反向依赖**（既有方向是 IM 接入层→memory）。原位置保留同名转发，调用方无需改动。
    """
    if worker is None:
        return set()
    names = {n for n in (getattr(worker, 'scope_group_names', None) or []) if n}
    if names:
        return names
    group = getattr(worker, 'group', None)
    group_name = getattr(group, 'name', None) if group is not None else None
    return {group_name} if group_name else set()


def worker_accessible(user, worker, *, accessible_group_names,
                      user_group_names=None) -> bool:
    """该用户是否可访问该员工：``active`` + 权威可访问性 + **显式**组交集。

    判序**不可颠倒**：

    1. 员工存在且 ``is_active``——仅「存在」或「出现在偏好名单」**不构成授权**；
    2. ``user_can_access_worker``：``global + approved`` / ``scope_usernames`` 授权 /
       ``scope_group_names`` 与用户所属组有交集；
    3. 前两级**与组无关**，命中即通过；**组限定**员工再叠加
       ``worker_visible_group_names(worker) ∩ accessible_group_names``。

    第 3 步为什么不能提前、也不能对无组约束员工做：全局可见员工的
    ``scope_group_names`` 恒为空，若此时回退到 ``worker.group`` 求值，会把员工劫持到
    它并未声明可见的组（线上实测过 ``selfrun`` → ``demo_group`` 这类错配）。

    ``accessible_group_names``（用户可访问的组名集合）**由调用方注入**：取组的入口
    （IM 接入层的 ``list_accessible_groups``）属接入层，核心判据留在本模块，
    这样 ``memory`` 侧复用同一函数时不必反向依赖 IM 接入层。
    ``user_group_names`` 同理只服务批量路径（见 ``user_can_access_worker``）。
    """
    if worker is None or not getattr(worker, 'is_active', False):
        return False
    if not user_can_access_worker(user, worker,
                                  user_group_names=user_group_names):
        return False
    if is_unconstrained_for_user(user, worker):
        return True
    visible = worker_visible_group_names(worker)
    if not visible:
        return False
    return bool(visible & {n for n in (accessible_group_names or ()) if n})


def user_accessible_group_names(user) -> set:
    """用户可访问的项目组名集合（**三层可见口径**，返回名字集合）。

    与 ``api.views.GroupViewSet.get_queryset`` 同口径（改任一处须两处同步）：

    1. 系统管理员（``AdminUser`` 命中）⇒ 全部组；
    2. 二级部门管理员（``DepartmentAdmin`` 按邮箱命中）⇒ 所属部门的组 ∪ 归属组；
    3. 普通用户 ⇒ 归属组。

    **为什么必须三层而非只查归属组**：IM 接入层侧 ``worker_accessible`` 的第 3 步
    注入的是 ``list_accessible_groups``（三层口径）；若记忆提供侧（``memory.provisioning``
    复用本函数）只给归属组，部门 / 系统管理员发起的任务里**组限定**员工会「保存时可
    访问、提供时被拒」——同一判据两处宽度不同。``memory`` 不得反向依赖 IM 接入层，
    故公共实现落在本模块（``agent.utils`` 层）。
    """
    from django.db.models import Q

    from api.models import AdminUser, DepartmentAdmin, Group
    if user is None or not getattr(user, 'is_authenticated', False):
        return set()
    username = getattr(user, 'username', '') or ''
    email = getattr(user, 'email', '') or ''
    if AdminUser.objects.filter(username=username).exists():
        return {n for n in Group.objects.values_list('name', flat=True) if n}
    departments = list(
        DepartmentAdmin.filter_by_email(email).values_list('department', flat=True)
    ) if email else []
    if departments:
        rows = Group.objects.filter(
            Q(department__in=departments) | Q(groupuser__username=username))
    else:
        rows = Group.objects.filter(groupuser__username=username)
    return {n for n in rows.values_list('name', flat=True) if n}


def accessible_workers_for_user(user, *, accessible_group_names,
                                queryset=None) -> list:
    """当前用户可访问的**全集**员工（一次取数、批量判权，查询数不随员工数增长）。

    为什么要它：规范化的唯一命中必须在**合法全集**上判定，不能拿偏好 / 首屏 / 前 50 个
    候选当全集；同时不允许「逐员工额外 ORM 查询」（大名单会退化成 N+1）。

    - ``accessible_group_names``：三层可见口径的组名集合，由调用方注入（IM 接入层
      用 ``list_accessible_groups``，与单条 ``worker_accessible`` 同源）；
    - ``user_group_names`` 只查一次，注入给 ``worker_accessible``——所以本函数对每个
      员工**不产生查询**；
    - 返回顺序固定为 ``(name, pk)``，但调用方仍应显式排序 / 去重。

    默认只取 ``is_active=True``；调用方传入的 queryset 自行负责该过滤。
    """
    if user is None or not getattr(user, 'is_authenticated', False):
        return []
    from agent.models import DigitalWorker

    group_names = {n for n in (accessible_group_names or ()) if n}
    belong = user_group_names(user)
    if queryset is None:
        # 只取判定与卡面需要的字段，避免把 manual / agent_detail 这类大字段整表读进内存。
        rows = (DigitalWorker.objects.filter(is_active=True)
                .select_related('group', 'created_by')
                .only('pk', 'name', 'display_name', 'description', 'group_id',
                      'created_by_id', 'visibility', 'review_status',
                      'scope_group_names', 'scope_usernames', 'is_active',
                      'group__name', 'created_by__last_name',
                      'created_by__username'))
    else:
        rows = queryset
    accessible = [worker for worker in rows
                  if worker_accessible(user, worker,
                                       accessible_group_names=group_names,
                                       user_group_names=belong)]
    return sorted(accessible, key=lambda w: ((getattr(w, 'name', '') or ''), w.pk))
