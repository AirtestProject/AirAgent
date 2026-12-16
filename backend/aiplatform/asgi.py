"""
ASGI config for aiplatform project.

It exposes the ASGI callable as a module-level variable named ``application``.

For more information on this file, see
https://docs.djangoproject.com/en/3.2/howto/deployment/asgi/
"""

import os
import django

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'aiplatform.settings')

# 必须在导入任何依赖 Django models 的模块之前显式初始化 app registry
django.setup()

from aiplatform.routing import application  # noqa: E402  Channels ProtocolTypeRouter
