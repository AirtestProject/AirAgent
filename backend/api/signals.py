#!/usr/bin/env
# -*- coding: utf-8 -*-
"""doc for artease signals."""
import logging

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.db.models.signals import post_migrate, post_save
from django.dispatch import receiver
from rest_framework.authtoken.models import Token

from api.constants import BUG_AGENT_ROBOT_USERNAME, RESERVED_ROBOT_USERNAMES
from api.models import AdminUser, GroupUser, Group, UserSettings

logger = logging.getLogger(__name__)


def _bind_pending_group_users(user):
    """把按邮箱占位的 GroupUser 改写成登录用户的真实 username。

    开源版允许添加尚未登录过的成员：此时 User 还不存在，先以邮箱占位；
    等其首次登录创建 User 后，用 email 找回占位记录并绑定。
    """
    email = (user.email or '').strip()
    if not email:
        return
    pending = GroupUser.objects.filter(
        username__iexact=email).exclude(username=user.username)
    for row in pending:
        if GroupUser.objects.filter(group_id=row.group_id,
                                    username=user.username).exists():
            row.delete()  # 该组已有正式成员记录，删掉邮箱占位
            continue
        row.username = user.username
        row.save(update_fields=['username'])


@receiver(post_save, sender=settings.AUTH_USER_MODEL)
def create_user_related(sender, instance=None, created=False, **kwargs):
    if not created:
        return

    try:
        with transaction.atomic():
            # 机器人账号不参与「首个登录用户成为管理员」：它们由 migrate 提前建好，
            # 不能自己拿走管理员权限，也不能让真正的人类失去该权限。
            if (instance.username not in RESERVED_ROBOT_USERNAMES
                    and not (sender.objects.exclude(pk=instance.pk)
                             .exclude(username__in=RESERVED_ROBOT_USERNAMES)
                             .exists())):
                AdminUser.objects.get_or_create(username=instance.username)
    except Exception as e:
        logger.error("[Signal] AdminUser creation failed for %s: %s", instance.username, e)

    try:
        Token.objects.create(user=instance)
    except Exception as e:
        logger.error("[Signal] Token creation failed for %s: %s", instance.username, e)

    try:
        # 自动加入 demo 组
        group, _ = Group.objects.get_or_create(name='_demo')
        GroupUser.objects.get_or_create(group_id=group.id, username=instance.username)
    except Exception as e:
        logger.error("[Signal] Demo group join failed for %s: %s", instance.username, e)

    try:
        _bind_pending_group_users(instance)
    except Exception as e:
        logger.error("[Signal] Pending GroupUser bind failed for %s: %s", instance.username, e)

    try:
        # 创建 UserSettings 并写入 dep1-dep4
        dep1, dep2, dep3, dep4 = '', '', '', ''
        email_key = (instance.email or '').strip().lower()
        if email_key:
            data = cache.get('groups_settings:all_qas') or {}
            for item in data.get('data', []):
                im_account = (item.get('im') or '').strip().lower()
                if im_account == email_key:
                    dep1 = item.get('dep1', '')
                    dep2 = item.get('dep2', '')
                    dep3 = item.get('dep3', '')
                    dep4 = item.get('dep4', '')
                    break

        UserSettings.objects.create(
            user=instance, dep1=dep1, dep2=dep2, dep3=dep3, dep4=dep4
        )
        logger.info("[Signal] UserSettings created for %s, dep1=%s", instance.username, dep1)
    except Exception as e:
        logger.error("[Signal] UserSettings creation failed for %s: %s", instance.username, e)


@receiver(post_migrate)
def ensure_robot_users(sender, using='default', **kwargs):
    """migrate 时创建全部保留机器人账号，并按 ``AGENT_TOKEN`` 同步 bugagent_robot。

    - 所有保留账号都建号占名，防止真人抢注 ``api/permissions.py`` 里免组校验的用户名；
      非 bugagent 的账号不需要指定 Token，随机生成、不对外提供。
    - bugagent_robot 的 Token 由 ``AGENT_TOKEN`` 决定（主 Agent 与 Bug Agent 共用）；
      未设置则保持随机 Token。
    ``post_migrate`` 在 ``manage.py migrate`` 结束后触发（容器 entrypoint 每次启动
    都会执行 migrate），改完环境变量重启即可生效。
    """
    if using != 'default' or getattr(sender, 'name', None) != 'api':
        return

    if getattr(settings, 'INTERNAL', False):
        return

    try:
        from django.contrib.auth.models import User

        # 1) 不论是否配置 AGENT_TOKEN，先建号占名
        for username in RESERVED_ROBOT_USERNAMES:
            User.objects.get_or_create(
                username=username,
                defaults={'email': f'{username}@robot.local', 'is_active': True},
            )

        user = User.objects.get(username=BUG_AGENT_ROBOT_USERNAME)
        # 同名账号若是真人（有真实 email），不接管、不改 Token
        robot_email = f'{BUG_AGENT_ROBOT_USERNAME}@robot.local'
        if user.email not in ('', robot_email):
            logger.error(
                "[Robot] 用户名 %s 已被真实用户占用，跳过 Token 同步",
                BUG_AGENT_ROBOT_USERNAME,
            )
            return

        # 机器人不能是系统管理员（空库首次 migrate 时它可能是第一个用户）
        AdminUser.objects.filter(username=BUG_AGENT_ROBOT_USERNAME).delete()

        # 2) 配置了 AGENT_TOKEN 才改 Token：账号已存在，只动 Token，不重建用户
        token = (getattr(settings, 'AGENT_TOKEN', '') or '').strip()
        if not token:
            return
        if len(token) > 40:  # drf Token.key max_length=40
            logger.error(
                "[Robot] AGENT_TOKEN 长度 %s 超过 40，跳过 bugagent_robot Token 同步",
                len(token),
            )
            return
        if (Token.objects.filter(key=token)
                .exclude(user__username=BUG_AGENT_ROBOT_USERNAME).exists()):
            logger.error("[Robot] AGENT_TOKEN 已被其他用户占用，跳过同步")
            return

        Token.objects.filter(user=user).exclude(key=token).delete()
        Token.objects.get_or_create(key=token, defaults={'user': user})
        logger.info("[Robot] %s Token 已按 AGENT_TOKEN 同步", BUG_AGENT_ROBOT_USERNAME)
    except Exception as e:
        logger.error("[Robot] 机器人账号初始化失败: %s", e)
