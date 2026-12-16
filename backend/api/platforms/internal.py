"""Lazy access to integrations that are only shipped in internal deployments."""
from functools import partial
from importlib import import_module

from django.conf import settings
from rest_framework.exceptions import APIException


class InternalIntegrationUnavailable(APIException):
    status_code = 503
    default_detail = 'This internal integration is not enabled.'


def _call(module, name, *args, **kwargs):
    if not getattr(settings, 'INTERNAL', False):
        raise InternalIntegrationUnavailable()
    integration = import_module(f'api.platforms.internals.{module}')
    return getattr(integration, name)(*args, **kwargs)


RedmineApi = partial(_call, 'redmine', 'RedmineApi')
LLMAPIClient = partial(_call, 'llm_api', 'LLMAPIClient')
DepartmentDirectoryClient = partial(
    _call, 'department_directory', 'DepartmentDirectoryClient')
SandboxClient = partial(_call, 'opensandbox', 'SandboxClient')
get_bm_url = partial(_call, 'bm', 'get_bm_url')
resolve_bm_project = partial(_call, 'bm', 'resolve_bm_project')
occupy_devices_on_dk = partial(_call, 'devicekeeper', 'occupy_devices_on_dk')
