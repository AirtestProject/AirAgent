import subprocess
import os
import tempfile
import logging
from aiplatform import settings
import requests

logger = logging.getLogger(__name__)



def get_user_access_token(user):
    """获取用户的有效 ACCESS_TOKEN，过期或不存在返回 None
    
    Args:
        user: Django User 对象
    Returns:
        str | None: 有效的 ACCESS_TOKEN 字符串，或 None
    """
    try:
        from api.models import UserAccessToken
        token_obj = UserAccessToken.objects.get(user=user)
        return token_obj.token if token_obj.is_valid else None
    except Exception:
        return None


# 请求 v2 接口生成 v2 token
def get_auth_access_token(ttl=24*60*60):
    base_url = getattr(settings, 'AUTH_BASE_URL', '') or ''
    if not base_url:
        # 未配置认证服务：直接跳过，不发起请求、不报错
        return None, None
    try:
        token_url = '%s/api/v2/%s' % (base_url, 'tokens')
        data = {
            'user': settings.TOP_AUTH_ACCOUNT, 
            'key': settings.TOP_AUTH_KEY, 
            'ttl': ttl,  # token 的有效期，不填的话，默认有效时间是 24 小时，可以根据自行需要调整, 最大不超过 24 小时
        }
        res = requests.post(token_url, json=data)
        if not str(res.status_code).startswith('20'):
            raise Exception('failed to get token from auth: %s' % res.text)

        key_obj = res.json()
        return settings.TOP_AUTH_ACCOUNT,key_obj.get('token')
    except Exception as e:
        logger.debug(f"failed to get token from auth: {e}")
        return None, None