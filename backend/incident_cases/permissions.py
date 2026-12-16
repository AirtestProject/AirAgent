"""案例库权限：仅本 app 使用，复用 api.permissions.SystemAdminPermission。

HITL / 是否弹入库卡仍由 Feedback Agent 的 FEEDBACK_CASE_REVIEWERS 控制。
正式案例的读、写、审核，以及草稿的读、跳过、删除，要求系统管理员（AdminUser）。
写入草稿（POST /api/incident/drafts）以及更新 user_mark
（PATCH /api/incident/drafts/<id>）只需登录。
"""

from __future__ import annotations

from rest_framework.permissions import IsAuthenticated

from api.models import AdminUser
from api.permissions import SystemAdminPermission


def is_system_admin(user) -> bool:
    if not user or not getattr(user, 'is_authenticated', False):
        return False
    if getattr(user, 'is_superuser', False):
        return True
    return AdminUser.objects.filter(username=user.username).exists()


# 正式案例与草稿审核：登录 + 系统管理员（对齐 AdminUserViewSet 等）
CASE_READ_PERMISSIONS = [IsAuthenticated, SystemAdminPermission]
CASE_WRITE_PERMISSIONS = [IsAuthenticated, SystemAdminPermission]
CASE_REVIEW_PERMISSIONS = CASE_WRITE_PERMISSIONS
# 写入草稿：任意已登录用户
CASE_DRAFT_WRITE_PERMISSIONS = [IsAuthenticated]


# ---- 兼容旧导入名 ----
def case_reviewer_emails() -> set[str]:
    return set()


def case_draft_api_callers() -> set[str]:
    return set()


def is_case_reviewer(user) -> bool:
    return is_system_admin(user)


def is_case_draft_creator(user) -> bool:
    return bool(user and getattr(user, 'is_authenticated', False))


IsCaseReviewer = SystemAdminPermission
IsCaseDraftCreator = IsAuthenticated
IsCaseDraftWriter = IsAuthenticated
IsCaseDraftApiCaller = IsAuthenticated
is_case_draft_writer = is_case_draft_creator
is_case_draft_api_caller = is_case_draft_creator
case_draft_service_usernames = case_draft_api_callers
