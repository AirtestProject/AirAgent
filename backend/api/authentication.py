"""
自定义认证类
"""
import json
import requests
import logging
from rest_framework import authentication, exceptions
from rest_framework.authentication import TokenAuthentication
from django.contrib.auth.models import User
from django.contrib.auth import login, SESSION_KEY
from django.db import IntegrityError, transaction
from aiplatform import settings
from datetime import datetime, timezone as dt_timezone
logger = logging.getLogger(__name__)


class BearerTokenAuthentication(TokenAuthentication):
    """
    Simple token based authentication.

    Clients should authenticate by passing the token key in the "Authorization"
    HTTP header, prepended with the string "Token ".  For example:

        Authorization: Token very-secure-token
    """

    keyword = 'Bearer'
    model = None


class CookieTokenAuthentication(authentication.BaseAuthentication):
    """
    基于 Cookie 中 ACCESS_TOKEN 的认证方式
    从 cookie 中读取 ACCESS_TOKEN，解析 token 获取用户信息
    """
    
    def authenticate(self, request):
        """
        从 cookie 中读取 ACCESS_TOKEN 并验证
        认证成功后设置 session，以便下次使用 session 认证
        """
        # 获取原始 Django HttpRequest 对象
        django_request = request._request if hasattr(request, '_request') else request
        
        access_token = None
        
        # 方法1: 从 request.COOKIES 读取（标准方式）
        try:
            access_token = django_request.COOKIES.get('ACCESS_TOKEN')
            if access_token:
                logger.debug("Found ACCESS_TOKEN in request.COOKIES")
        except (AttributeError, KeyError) as e:
            logger.debug(f"Could not access COOKIES: {e}")
        
        if not access_token:
            logger.debug("No ACCESS_TOKEN found in any location")
            return None
        
        logger.info(f"Found ACCESS_TOKEN, attempting authentication")
        
        try:
            # 解析 token 获取用户信息
            user = self._get_user_from_token(access_token)
            if user and user.is_active:
                # 设置 session，以便下次可以使用 session 认证
                # 检查 session 中是否已经有用户信息（避免重复设置）
                session_user_id = django_request.session.get(SESSION_KEY)
                if not session_user_id or str(session_user_id) != str(user.pk):
                    # 如果 session 中已有其他用户，login() 会自动 flush session
                    login(django_request, user, backend='django.contrib.auth.backends.ModelBackend')
                    logger.info(f"Session set for user: {user.username}")
                return (user, None)
        except exceptions.AuthenticationFailed:
            # 重新抛出认证失败异常
            raise
        except Exception as e:
            logger.error(f"Cookie token authentication failed: {e}", exc_info=True)
            raise exceptions.AuthenticationFailed(f'Token 验证失败: {str(e)}')
        
        return None
    
    def _get_user_from_token(self, token):
        """
        从 token 中获取用户信息
        如果用户不存在，则从 API 获取并创建
        """
        try:
            # 调用 authorize API 解析 token
            authorize_url = f'{settings.AUTH_BASE_URL}/api/v2/authorize'
            headers = {
                'X-Access-Token': token
            }
            response = requests.post(
                authorize_url,
                headers=headers,
                json={'token': token},
                timeout=10
            )
            
            if response.status_code != 200:
                logger.error(f"Authorize API failed: {response.status_code}, {response.text}")
                raise exceptions.AuthenticationFailed('Token 解析失败')
            
            data = response.json()
            username = data.get('user')
            
            if not username:
                raise exceptions.AuthenticationFailed('Token 中未找到用户信息')
            
            # 处理用户名，移除 @ 符号
            if '@' in username:
                username = username.split('@')[0]
            
            # 查找或创建用户
            user, created = self._get_or_create_user(
                token=token,
                username=username,
                email=data.get('email', ''),
                fullname=data.get('fullname', ''),
            )
            if created:
                user.date_joined = datetime.now()
            else:
                user.last_login = datetime.now()          
            user.save()
            
            # 每次登录时，都同步一下项目信息
            self._sync_user_projects(username, token)
            
            # 持久化用户的 ACCESS_TOKEN 到数据库（传入 authorize 返回的真实过期时间）
            self._save_user_access_token(user, token, data.get('exp'))
            
            return user
            
        except requests.RequestException as e:
            logger.error(f"Request to authorize API failed: {e}")
            raise exceptions.AuthenticationFailed(f'无法连接到认证服务: {str(e)}')
        except Exception as e:
            logger.error(f"Get user from token failed: {e}")
            raise exceptions.AuthenticationFailed(f'获取用户信息失败: {str(e)}')
    
    def _get_or_create_user(self, token, username, email='', fullname=''):
        """
        获取或创建用户
        如果用户不存在，则从 API 获取详细信息并创建
        优化策略：
        1. 先快速检查用户是否存在（避免不必要的 API 调用）
        2. 如果不存在，调用 API 获取详细信息
        3. 使用 get_or_create() 原子操作创建用户（避免竞态条件）
        
        性能分析：
        - 用户已存在：1 次数据库查询（get）
        - 用户不存在：1 次查询（get 失败）+ API 调用 + 1 次查询（get_or_create 内部）
        """
        try:
            # 快速路径：先检查用户是否存在，避免不必要的 API 调用
            # 数据库查询通常比 API 调用快得多
            try:
                user = User.objects.get(username=username)
                return user, False
            except User.DoesNotExist:
                pass
            
            # 用户不存在，从 API 获取详细信息
            user_info = self._fetch_user_info(token, username)
            
            # 使用事务和 get_or_create() 原子操作来创建用户，避免竞态条件
            # get_or_create() 内部会先 SELECT，如果不存在才 INSERT
            # 这样可以安全处理并发创建的情况
            with transaction.atomic():
                user, created = User.objects.get_or_create(
                    username=username,
                    defaults={
                        'email': user_info.get('email', email),
                        'last_name': user_info.get('fullname', fullname),
                        'is_active': True
                    }
                )
                if created:
                    logger.info(f"Created new user: {username}")
                return user, created
            
        except IntegrityError:
            # 虽然 get_or_create() 通常不会抛出 IntegrityError（它内部会处理），
            # 但为了防御性编程，捕获并重新获取用户
            logger.warning(f"User {username} was created concurrently, retrieving existing user")
            user = User.objects.get(username=username)
            return user, False
        except Exception as e:
            logger.error(f"Get or create user failed: {e}")
            raise
    
    def _fetch_user_info(self, token, username):
        """
        从 API 获取用户详细信息
        GET /users/@username
        使用 cookie 中的 access_token
        """
        try:
            # 构建 API URL，支持 @username 格式
            api_username = f'@{username}' if not username.startswith('@') else username
            user_url = f'{settings.AUTH_BASE_URL}/api/v1/users/{api_username}'
            
            # 使用 cookie 中的 access_token 获取用户信息
            headers = {
                'X-Access-Token': token
            }
            
            response = requests.get(
                user_url,
                headers=headers,
                timeout=10
            )
            
            if response.status_code != 200:
                logger.warning(f"Failed to fetch user info from API: {response.status_code}")
                # 如果 API 调用失败，返回空信息
                return {}
            
            data = response.json()
            # 处理不同的响应格式
            if isinstance(data, dict):
                return {
                    'email': data.get('email', ''),
                    'fullname': data.get('fullname', data.get('full_name', '')),
                    'name': data.get('name', username)
                }
            
            return {}
            
        except Exception as e:
            logger.warning(f"Fetch user info failed: {e}, using default values")
            return {}
    
    def _save_user_access_token(self, user, token: str, exp: int = None):
        """
        持久化用户的 ACCESS_TOKEN 到数据库
        - 过期时间优先使用 authorize 响应中的 exp（token 真实过期时间），缺失时退回 SESSION_COOKIE_AGE
        - 性能优化：Token 相同时跳过写入
        - 容错：写入失败不影响认证流程
        """
        try:
            from api.models import UserAccessToken
            from django.utils import timezone
            from datetime import timedelta
            
            # 性能优化：检查 Token 是否相同，相同则跳过写入
            try:
                existing = UserAccessToken.objects.get(user=user)
                if existing.token == token:
                    return  # Token 未变，跳过写入
            except UserAccessToken.DoesNotExist:
                pass
            
            if exp:
                # 使用 authorize 返回的真实过期时间，减去 5 分钟作为安全缓冲，与浏览器 cookie 保持一致
                expires_at = datetime.fromtimestamp(exp, tz=dt_timezone.utc) - timedelta(minutes=5)
            else:
                expires_at = timezone.now() + timedelta(seconds=settings.SESSION_COOKIE_AGE)
            
            # Token 不同或不存在，执行写入
            UserAccessToken.objects.update_or_create(
                user=user,
                defaults={
                    'token': token,
                    'expires_at': expires_at,
                }
            )
            logger.debug(f"Saved access token for user: {user.username}")
        except Exception as e:
            # Token 写入失败不应影响认证流程
            logger.warning(f"Failed to save access token for user {user.username}: {e}")

    def _sync_user_projects(self, username: str, token: str):
        """
        同步用户的项目信息到数据库
        在新用户创建时调用
        """
        if not getattr(settings, 'INTERNAL', False) or not getattr(settings, 'AUTH_BASE_URL', ''):
            return
        try:
            from api.platforms.internals.user_projects import get_user_projects, sync_user_projects_to_db
            
            # 获取用户的项目信息
            projects = get_user_projects(username, token)
            
            if projects:
                # 同步到数据库
                synced_count = sync_user_projects_to_db(username, projects)
                logger.info(f"新用户 {username} 的项目信息同步完成，共同步 {synced_count} 个项目")
            else:
                logger.info(f"新用户 {username} 没有项目信息")
                
        except Exception as e:
            # 项目信息同步失败不应该影响用户登录，只记录日志
            logger.warning(f"同步用户 {username} 的项目信息时发生错误: {e}", exc_info=True)
        