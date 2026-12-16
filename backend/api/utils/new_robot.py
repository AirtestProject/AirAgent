"""
创建新的 robot user

使用方法:
    python scripts/new_robot.py <robot_name> [--admin]
    
参数:
    robot_name: robot 的名称（必需）
    --admin: 是否设置为管理员（可选，默认 False）

示例:
    # 创建普通 robot user
    python scripts/new_robot.py robot_test
    
    # 创建管理员 robot user
    python scripts/new_robot.py robot_admin --admin
"""

import os
import sys
import django
import argparse

sys.path.append(os.getcwd())
os.environ["DJANGO_SETTINGS_MODULE"] = 'aiplatform.settings'
django.setup()

from django.contrib.auth.models import User
from api.models import AdminUser
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def create_robot_user(robot_name, is_admin=False):
    """
    创建新的 robot user
    
    Args:
        robot_name: robot 的名称
        is_admin: 是否设置为管理员
        
    Returns:
        tuple: (user, created) - user 对象和是否新创建
    """
    # 创建或获取用户
    user, created = User.objects.get_or_create(
        username=robot_name,
        defaults={
            'email': f'{robot_name}@robot.local',
            'first_name': '',
            'last_name': robot_name,
            'is_active': True,
            'is_staff': False,
            'is_superuser': False,
        }
    )
    
    if created:
        logger.info(f"✓ 成功创建 robot user: {robot_name}")
    else:
        logger.info(f"ℹ robot user 已存在: {robot_name}")
    
    # 如果需要设置为管理员
    if is_admin:
        admin_user, admin_created = AdminUser.objects.get_or_create(
            username=robot_name
        )
        if admin_created:
            logger.info(f"✓ 成功将 {robot_name} 设置为管理员")
        else:
            logger.info(f"ℹ {robot_name} 已经是管理员")
    else:
        # 如果不是管理员，检查并移除管理员权限（如果存在）
        admin_user = AdminUser.objects.filter(username=robot_name).first()
        if admin_user:
            admin_user.delete()
            logger.info(f"ℹ 已移除 {robot_name} 的管理员权限")
    
    return user, created


def main():
    parser = argparse.ArgumentParser(
        description='创建新的 robot user',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python api/utils/new_robot.py robot_test
  python api/utils/new_robot.py qastudio_robot --admin
        """
    )
    parser.add_argument(
        'robot_name',
        type=str,
        help='robot 的名称'
    )
    parser.add_argument(
        '--admin',
        action='store_true',
        help='设置为管理员（默认: False）'
    )
    
    args = parser.parse_args()
    
    try:
        user, created = create_robot_user(args.robot_name, args.admin)
        
        print("\n" + "="*50)
        print("创建结果:")
        print("="*50)
        print(f"用户名: {user.username}")
        print(f"邮箱: {user.email}")
        print(f"全名: {user.get_full_name()}")
        print(f"是否激活: {user.is_active}")
        print(f"是否管理员: {AdminUser.objects.filter(username=user.username).exists()}")
        print(f"是否新创建: {created}")
        print("="*50)
        
    except Exception as e:
        logger.error(f"✗ 创建 robot user 失败: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()
