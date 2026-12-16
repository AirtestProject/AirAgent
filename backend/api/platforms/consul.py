"""
Consul 服务发现客户端 & Watch 回调视图

封装对 Consul HTTP API 的调用，专门用于查询 ai_agent service 下所有实例的注册信息与健康状态。

实例 Service ID 命名规范：{group_name}_{agentid}_{host}_{port}
注意：group_name 和 agentid 均可能含下划线（如项目组 _demo、数字员工名 my_worker_v2），
host 可以是 IPv4 地址、K8s Service Name 或 FQDN（均不含下划线），
因此解析时利用 host 不含下划线的特性，通过正则从右向左提取各字段。

Consul Watch 配置
==================

根据 Consul 官方文档 (https://developer.hashicorp.com/consul/docs/automate/watch)，
使用 ``consul watch`` 命令可实时监听服务状态变化并通过 HTTP Handler 将数据 POST 到回调地址。

启动 Watch（在运行 Consul Agent 的机器上执行）::

    consul watch \\
        -type=service \\
        -service=ai_agent \\
        -http-addr=http://127.0.0.1:8500 \\
        -token=<CONSUL_TOKEN> \\
        -stale \\
        http://your-platform.com/api/consul/watch/service-health

也可写入 Consul Agent 配置文件（HCL 格式）::

    watches = [
      {
        type    = "service"
        service = "ai_agent"
        args    = []
        handler_type = "http"
        http_handler_config {
          path    = "http://your-platform.com/api/consul/watch/service-health"
          method  = "POST"
          header  = {
            Authorization = ["Bearer <CONSUL_TOKEN>"]
          }
          timeout = "10s"
          tls_skip_verify = false
        }
      }
    ]

Watch POST 的 Body 格式与 ``/v1/health/service/<service>`` 返回一致：
一个 JSON 数组，每个元素包含 Node、Service、Checks 等字段。
"""

import json
import re
import logging
import requests
from django.conf import settings
from django.core.cache import cache
from django.utils import timezone
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status
from rest_framework.permissions import AllowAny, IsAuthenticated
from channels.layers import get_channel_layer
from asgiref.sync import async_to_sync

from agent.consumers.base import WORKER_GROUP_PREFIX
from api.permissions import BugAgentSessionPermission, SystemAdminPermission

logger = logging.getLogger(__name__)

# 匹配 Service ID：{prefix}_{host}_{port}
# host 可为 IPv4（10.0.0.1）、K8s service name（example-agent
# host 不含下划线，因此贪婪的 (.+)_ 能正确定位分界
_SERVICE_ID_PATTERN = re.compile(
    r'^(.+)_([a-zA-Z0-9][a-zA-Z0-9.\-]*)_(\d+)$'
)


def _parse_service_id(service_id: str) -> dict:
    """
    从 Service ID 中解析出 group_agent_prefix、host、port。

    格式：{group_name}_{agentid}_{host}_{port}
    由于 group_name / agentid 可含下划线，以 host（不含下划线）为右侧锚点解析。
    host 可为 IPv4、K8s Service Name 或 FQDN。

    返回：
        {
            'group_agent_prefix': str,  # group_name + agentid 的联合前缀，如 '_demo_my_worker'
            'host': str,                # IPv4 地址 / K8s Service Name / FQDN
            'port': str,                # 端口号（字符串）
        }
    格式不符时各字段返回空字符串。
    """
    m = _SERVICE_ID_PATTERN.match(service_id)
    if not m:
        return {'group_agent_prefix': '', 'host': '', 'port': ''}
    return {
        'group_agent_prefix': m.group(1),
        'host': m.group(2),
        'port': m.group(3),
    }


def _resolve_agent_name(prefix: str, known_names: set) -> str:
    """
    从 group_agent_prefix 中提取 agentid。

    策略：对 prefix 从左向右枚举所有 '_' 切割点，
    找到使右侧部分（lower().strip()）命中 known_names 的最长后缀作为 agentid。
    若无匹配，返回整个 prefix 作为兜底（宽松匹配）。

    示例：
        prefix = '_demo_my_worker_v2', known_names = {'my_worker_v2'}
        → 枚举后缀: 'demo_my_worker_v2', 'my_worker_v2', 'worker_v2', 'v2'
        → 'my_worker_v2' 命中 → 返回 'my_worker_v2'

    Args:
        prefix: group_agent_prefix，如 '_demo_my_worker_v2'
        known_names: 已知数字员工名称的集合（均已 lower().strip() 处理）

    Returns:
        agentid 字符串
    """
    if not prefix:
        return ''

    # 从左向右找所有 '_' 分隔位置，收集所有可能的后缀候选
    # 保留最长匹配（即最靠左的切割点）
    best_match = None
    parts = prefix.split('_')
    # parts[0] 可能为空（prefix 以 '_' 开头时）
    for i in range(len(parts)):
        candidate = '_'.join(parts[i:]).lower().strip()
        if candidate and candidate in known_names:
            # 找到第一个（最长）匹配即可
            best_match = '_'.join(parts[i:]).strip()
            break

    return best_match if best_match is not None else prefix


class ConsulClient:
    """
    Consul HTTP API 客户端。

    职责：HTTP 请求 + Service ID 解析，不做业务名称匹配（由调用方组装）。

    配置通过 Django settings 读取：
        CONSUL_HOST     Consul 地址（含端口），如 10.0.0.1:8500，留空则禁用
        CONSUL_TOKEN    ACL Token，可选
        CONSUL_TIMEOUT  请求超时秒数，默认 3
    """

    def __init__(self):
        host = getattr(settings, 'CONSUL_HOST', '')
        # 兼容 CONSUL_HOST 中误填 http:// / https:// 前缀的情况
        for scheme in ('https://', 'http://'):
            if host.startswith(scheme):
                host = host[len(scheme):]
                break
        self.host = host.rstrip('/')
        self.token = getattr(settings, 'CONSUL_TOKEN', '')
        self.timeout = getattr(settings, 'CONSUL_TIMEOUT', 3)
        self._base_url = f'http://{self.host}' if self.host else ''

    def _headers(self) -> dict:
        headers = {}
        if self.token:
            headers['X-Consul-Token'] = self.token
        return headers

    def get_instances(self, service_name: str) -> list:
        """
        查询指定 service 下所有实例及健康状态。
        只做 HTTP 请求与 Service ID 解析，不做业务名称匹配（由调用方组装）。

        Args:
            service_name: Consul 中注册的 service 名称，如 'ai_agent'

        Returns:
            实例列表，每个元素为 dict：
            {
                'id':                 str,   # Consul Service ID 原始值
                'group_agent_prefix': str,   # Service ID 中 {ip}_{port} 之前的部分
                'host':               str,   # IPv4 地址
                'port':               str,   # 端口（字符串）
                'status':             str,   # 'passing' | 'warning' | 'critical' | 'unknown'
                'is_healthy':         bool,  # status == 'passing'
            }
            CONSUL_HOST 未配置或 Consul 不可用时返回 []。
        """
        if not self._base_url:
            return []

        url = f'{self._base_url}/v1/health/service/{service_name}'
        try:
            resp = requests.get(url, headers=self._headers(), timeout=self.timeout)
            resp.raise_for_status()
            data = resp.json()
        except requests.RequestException as e:
            logger.warning(f'[Consul] 查询 service={service_name} 失败：{e}')
            return []
        except Exception as e:
            logger.warning(f'[Consul] 解析响应异常：{e}')
            return []

        instances = []
        for entry in data:
            service = entry.get('Service', {})
            checks = entry.get('Checks', [])

            service_id = service.get('ID', '')
            parsed = _parse_service_id(service_id)

            # 聚合健康状态：全部 passing 才算 passing
            statuses = [c.get('Status', 'unknown') for c in checks]
            if not statuses:
                agg_status = 'unknown'
            elif all(s == 'passing' for s in statuses):
                agg_status = 'passing'
            elif any(s == 'critical' for s in statuses):
                agg_status = 'critical'
            else:
                agg_status = 'warning'

            instances.append({
                'id': service_id,
                'group_agent_prefix': parsed['group_agent_prefix'],
                'host': parsed['host'] or service.get('Address', ''),
                'port': parsed['port'] or str(service.get('Port', '')),
                'status': agg_status,
                'is_healthy': agg_status == 'passing',
            })

        return instances

    # ------------------------------------------------------------------
    # 解析 Watch 推送的原始数据
    # ------------------------------------------------------------------

    @staticmethod
    def parse_watch_data(data: list) -> list:
        """
        解析 Consul Watch (type=service) 推送的 JSON 数组。

        Watch 推送的数据格式与 /v1/health/service/<service> 完全一致：
        [
            {
                "Node": { "Node": "node-name", "Address": "10.0.0.1", ... },
                "Service": { "ID": "group_worker_10.0.0.1_8000", "Service": "ai_agent", ... },
                "Checks": [
                    { "CheckID": "...", "Status": "passing", ... },
                    ...
                ]
            },
            ...
        ]

        Args:
            data: Watch POST body 解析后的 list

        Returns:
            实例列表，格式同 get_instances()
        """
        instances = []
        for entry in data:
            service = entry.get('Service', {})
            checks = entry.get('Checks', [])

            service_id = service.get('ID', '')
            parsed = _parse_service_id(service_id)

            # 聚合健康状态：全部 passing 才算 passing
            statuses = [c.get('Status', 'unknown') for c in checks]
            if not statuses:
                agg_status = 'unknown'
            elif all(s == 'passing' for s in statuses):
                agg_status = 'passing'
            elif any(s == 'critical' for s in statuses):
                agg_status = 'critical'
            else:
                agg_status = 'warning'

            instances.append({
                'id': service_id,
                'group_agent_prefix': parsed['group_agent_prefix'],
                'host': parsed['host'] or service.get('Address', ''),
                'port': parsed['port'] or str(service.get('Port', '')),
                'status': agg_status,
                'is_healthy': agg_status == 'passing',
            })

        return instances


# ======================================================================
# Consul Watch HTTP Handler — 回调视图
# ======================================================================

# WebSocket 广播组名，与 ChatSessionConsumer 中保持一致
WORKER_STATUS_GROUP = WORKER_GROUP_PREFIX
# 缓存键，用于对比前后状态是否有变化
WORKER_STATUS_CACHE_KEY = 'consul:worker_online_names'


class ConsulWatchServiceHealthView(APIView):
    """
    Consul Watch (type=service) 的 HTTP Handler 回调视图。

    当 ``consul watch -type=service -service=ai_agent`` 检测到服务实例
    健康状态发生变化时，会将最新的全量服务数据以 JSON 数组的形式 POST 到本端点。

    工作流程：
        1. 解析 Consul Watch 推送的 JSON Body
        2. 提取所有健康实例的 group_agent_prefix
        3. 与 Redis 缓存中的上次状态对比
        4. 有变化时，查询变更的 DigitalWorker，序列化完整数据
        5. 通过 Django Channel Layer 广播给所有 WebSocket 客户端

    WebSocket 推送消息格式（与 toggle_favorite 统一结构）::

        # 上下线变更
        {
            "event": "digital_worker_status",
            "sub_event": "online_change",
            "workers": [
                {"id": 1, "name": "bug_detector", "is_online": true},
                {"id": 3, "name": "test_writer", "is_online": false}
            ],
            # 受影响范围：前端据此判断是否要重新拉 suggest 列表
            "affected_group_names": ["demo"],   # 命中本项目组才刷新
            "affected_usernames": [],           # 命中当前用户才刷新
            "affects_all": false,               # true = 全平台可见员工变更，所有人刷新
            "timestamp": "2026-04-22T15:30:00+08:00"
        }

        # 收藏变更（由 agent/all_views/dw_views.py toggle_favorite 发出，格式一致）
        {
            "event": "digital_worker_status",
            "sub_event": "favorite_toggle",
            "workers": [
                {"id": 1, "name": "bug_detector", "favorite_count": 5}
            ],
            "affected_group_names": [],
            "affected_usernames": ["alice"],   # 只有操作者本人的列表有变化
            "affects_all": false,
            "timestamp": "2026-04-22T15:30:00+08:00"
        }

    前端通过 ``sub_event`` 区分事件类型，``workers`` 数组始终存在。
    """
    permission_classes = [IsAuthenticated, SystemAdminPermission | BugAgentSessionPermission]

    def post(self, request):
        # ── 1. 解析 Body ─────────────────────────────────────────────────
        data = request.data  # DRF 已自动解析 JSON
        if not isinstance(data, list):
            logger.warning(
                '[ConsulWatch] 数据格式错误：期望 JSON 数组，收到 %s',
                type(data).__name__,
            )
            return Response(
                {'error': 'Expected a JSON array'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        # ── 2. 解析实例状态 ──────────────────────────────────────────────
        instances = ConsulClient.parse_watch_data(data)
        online_names = sorted({
            inst['group_agent_prefix'].lower().strip()
            for inst in instances
            if inst['is_healthy']
        })

        logger.debug(
            '[ConsulWatch] 收到推送，共 %d 个实例，其中 %d 个在线',
            len(instances), len(online_names),
        )

        # ── 3. 与缓存对比，无变化则跳过推送 ──────────────────────────────
        prev_online_names = cache.get(WORKER_STATUS_CACHE_KEY)
        if prev_online_names == online_names:
            return Response({
                'status': 'ok',
                'changed': False,
                'online_count': len(online_names),
            })

        # 更新缓存
        cache.set(WORKER_STATUS_CACHE_KEY, online_names, timeout=None)

        # 首次收到状态（缓存此前不存在），仅写入缓存作为基准，不广播
        if prev_online_names is None:
            logger.info('[ConsulWatch] 首次收到状态，写入基准缓存，在线: %s', online_names)
            return Response({
                'status': 'ok',
                'changed': False,
                'online_count': len(online_names),
                'detail': 'baseline cached, no broadcast',
            })

        # 计算变更的 prefix（上线 + 下线）
        prev_set = set(prev_online_names)
        curr_set = set(online_names)
        came_online = curr_set - prev_set
        went_offline = prev_set - curr_set
        changed_prefixes = came_online | went_offline

        if not changed_prefixes:
            # 理论上不会到这里（前面已判断 online_names != prev_online_names），兜底
            return Response({
                'status': 'ok',
                'changed': False,
                'online_count': len(online_names),
            })

        if came_online:
            logger.info('[ConsulWatch] 上线: %s', came_online)
        if went_offline:
            logger.info('[ConsulWatch] 下线: %s', went_offline)

        # ── 4. 查询变更的 DigitalWorker 并序列化 ─────────────────────────
        changed_workers, affected_scope = self._get_changed_workers(
            changed_prefixes, online_names_set=curr_set,
        )

        # ── 4.1 上线的 worker 异步刷新 agent_detail ───────────────────────
        try:
            if came_online:
                online_worker_ids = [w['id'] for w in changed_workers if w.get('is_online')]
                if online_worker_ids:
                    from agent.tasks import refresh_worker_details
                    refresh_worker_details.delay(online_worker_ids)
        except Exception as e:
            logger.error('[ConsulWatch] 提交刷新 agent_detail 任务失败: %s', e, exc_info=True)

        # ── 4.2 更新离线状态到 MonitorConfig ────────────────────────
        try:
            from agent.models import DigitalWorkerMonitorConfig
            from django.utils import timezone as tz
            now = tz.now()

            online_ids, offline_ids = [], []
            for cfg in DigitalWorkerMonitorConfig.objects.select_related('digital_worker__group'):
                w = cfg.digital_worker
                prefix = f'{w.group.name if w.group_id else ""}_{w.name}'.lower().strip()
                if prefix in curr_set and cfg.last_offline_at is not None:
                    online_ids.append(w.id)
                elif prefix not in curr_set and cfg.last_offline_at is None:
                    offline_ids.append(w.id)

            if online_ids:
                DigitalWorkerMonitorConfig.objects.filter(
                    digital_worker_id__in=online_ids,
                ).update(last_offline_at=None, last_alert_sent_at=None)
                logger.info('[ConsulWatch] 标记恢复在线: %s', online_ids)
            if offline_ids:
                DigitalWorkerMonitorConfig.objects.filter(
                    digital_worker_id__in=offline_ids,
                ).update(last_offline_at=now)
                logger.info('[ConsulWatch] 标记离线: %s', offline_ids)
                from agent.tasks import dispatch_dw_offline_alert
                dispatch_dw_offline_alert.delay(offline_ids)
        except Exception as e:
            logger.error('[ConsulWatch] 更新离线状态失败: %s', e, exc_info=True)

        # ── 5. Channel Layer 广播 ────────────────────────────────────────
        # 变更前缀匹配不到启用中的员工时（已停用/改名的员工），
        # 推送空 workers 没有意义，只会让前端白调一次 suggest。
        if not changed_workers:
            logger.info(
                '[ConsulWatch] 变更前缀无对应启用员工，跳过广播: %s',
                sorted(changed_prefixes)[:10],
            )
            return Response({
                'status': 'ok',
                'changed': False,
                'online_count': len(online_names),
                'detail': 'no active worker matched',
            })

        message = {
            'event': 'digital_worker_status',
            'sub_event': 'online_change',
            'workers': changed_workers,
            **affected_scope,
             # 'online_names': online_names,
            'timestamp': timezone.now().isoformat(),
        }

        channel_layer = get_channel_layer()
        if channel_layer:
            try:
                async_to_sync(channel_layer.group_send)(
                    WORKER_STATUS_GROUP,
                    {
                        'type': 'send_data',
                        'message': message,
                    },
                )
                logger.info(
                    '[ConsulWatch] WebSocket 广播完成，变更 %d 个 worker，在线数: %d',
                    len(changed_workers), len(online_names),
                )
            except Exception as e:
                logger.error(
                    '[ConsulWatch] Channel Layer 推送失败: %s', e,
                    exc_info=True,
                )
                return Response(
                    {'status': 'error', 'detail': 'Channel Layer broadcast failed'},
                    status=status.HTTP_500_INTERNAL_SERVER_ERROR,
                )
        else:
            logger.warning('[ConsulWatch] Channel Layer 不可用，跳过广播')

        return Response({
            'status': 'ok',
            'changed': True,
            'online_count': len(online_names),
            'changed_count': len(changed_workers),
        })

    @staticmethod
    def _get_changed_workers(changed_prefixes: set, online_names_set: set) -> tuple:
        """
        根据变更的 group_agent_prefix 集合，从 DB 查询对应的 DigitalWorker
        并序列化为完整数据（不含 is_favorited）。

        匹配逻辑与 DigitalWorkerListSerializer.get_is_online 一致：
            prefix = f"{group.name}_{worker.name}".lower().strip()

        Args:
            changed_prefixes: 状态发生变化的 group_agent_prefix 集合（已 lower+strip）
            online_names_set: 当前所有在线的 prefix 集合（已 lower+strip）

        Returns:
            (workers, scope) 二元组：
            - workers: 序列化后的 worker 列表（dict），每个包含 is_online 字段
            - scope: 受影响范围，供前端判断是否需要刷新 suggest 列表：
                affected_group_names: 变更员工所属/可见的项目组 group_name
                affected_usernames: 变更员工指定的可见人员 username
                affects_all: 含全平台可见（global + approved）员工 → 所有人都受影响
        """
        from agent.models import DigitalWorker

        if not changed_prefixes:
            return [], {
                'affected_group_names': [],
                'affected_usernames': [],
                'affects_all': False,
            }

        workers = (
            DigitalWorker.objects
            .filter(is_active=True)
            .select_related('group')
            .only('id', 'name', 'group__name', 'visibility', 'review_status',
                  'scope_group_names', 'scope_usernames')
        )

        result = []
        affected_groups, affected_usernames = set(), set()
        affects_all = False
        for w in workers:
            group_name = w.group.name if w.group else ''
            prefix = f'{group_name}_{w.name}'.lower().strip()
            if prefix not in changed_prefixes:
                continue
            result.append({
                'id': w.id,
                'name': w.name,
                'is_online': prefix in online_names_set,
            })
            if group_name:
                affected_groups.add(group_name)
            # 与 _get_availability_condition 保持一致：global 且 approved 才对所有人可用
            if w.visibility == 'global':
                if w.review_status == 'approved':
                    affects_all = True
            else:
                affected_groups.update(w.scope_group_names or [])
                affected_usernames.update(w.scope_usernames or [])

        return result, {
            'affected_group_names': sorted(affected_groups),
            'affected_usernames': sorted(affected_usernames),
            'affects_all': affects_all,
        }
