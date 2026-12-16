"""定时任务结果/HITL 通知领域服务。

幂等做在 **run 级**：以 `AutomatedTaskRunLog.notify_status` 为唯一权威。
一条 run 一次投递决策，靠 `PENDING→终态` 的 CAS 抢占防止 scanner 补偿与 activity
主链并发重发；`agent_session_id` 唯一约束保证一条 run 只有一行。**不依赖
`SessionNotifyLog`**（那是超时提醒模块的流水表）。

取舍：无 per-target 重试/去重——多目标里任一发送失败即整条 run 记 `FAILED`（终态、
不重试）；HITL 卡片不改 run 状态（run 仍 PENDING 等结果），其去重靠 Redis 锁
（`cache.add` 原子 SETNX+TTL，按 `(task, session)` 抢占，TTL 过期放行后续轮次）。
均为 best-effort 通知可接受的简化。

组件（各自高内聚，状态随对象走）：
  NotificationIntent    —— 单条投递意图（值对象）
  IntentPlanner         —— 通知配置 -> 意图列表
  ResultNotifyProcessor —— 顶层编排 + run 级幂等

**渠道实现**：来源会话机器人/默认目标推断与 IM 实际发送都在 IM 域，经扩展点
``SLOT_NOTIFICATION``（E3）取得；未注册时核心跳过渠道并记日志，不伪报成功。
"""
from dataclasses import dataclass
from datetime import timedelta
import logging
import uuid
import time

from django.db import transaction
from django.db.models import F, Q
from django.utils import timezone

from agent import extensions
from agent.extensions import SLOT_NOTIFICATION

logger = logging.getLogger(__name__)
LOG_TAG = '[ResultNotify]'
AUTOBIND_LOG_TAG = '[notify_robot_autobind]'


class _EmptyBinder:
    """E3 未注册时的来源会话绑定降级：没有机器人、没有默认目标。"""

    def robot_uid(self) -> str:
        return ''

    def default_targets(self) -> list:
        return []


def _source_binder(chat_session):
    provider = extensions.get(SLOT_NOTIFICATION)
    if provider is None or chat_session is None:
        return _EmptyBinder()
    return provider.source_binder(chat_session=chat_session)


def _result_deliverer(chat_session, text):
    """返回 E3 投递器；未注册返回 ``None``（调用方跳过渠道，不伪报成功）。"""
    provider = extensions.get(SLOT_NOTIFICATION)
    if provider is None:
        return None
    return provider.result_deliverer(chat_session=chat_session, text=text)

IM_TEXT_MAX_CHARS = 3000
MAX_RESULT_NOTIFY_TARGETS = 20

# 投递租约（秒）：_claim 抢到后在此窗口内独占投递权，run 保持 PENDING。worker
# 崩溃/被杀未翻终态时，租约过期后 scanner 重新捞起该 PENDING run 重试。必须与
# scanner 的 _RESULT_NOTIFY_GRACE_SECONDS 同值——保证 scanner 捞到的「notify_at 已过
# grace」的行在 _claim 看来必然租约过期、可抢。
RESULT_NOTIFY_LEASE_SECONDS = 5 * 60

# 投递尝试次数上限：_claim 每抢到一次租约 +1，超过即收敛 FAILED 停止重试。防确定性
# 崩溃（毒数据/发送方 bug）在 scanner 每 5min 兜底下重试到 24h 的无效风暴。
MAX_NOTIFY_ATTEMPTS = 5

# Agno 原始 run 状态。
STATUS_COMPLETED = 'completed'
STATUS_REVIEW = 'review'
STOP_STATUSES = frozenset({'failed', 'timeout', 'cancelled', 'error'})

# 目标类型。
TARGET_IM_USER = 'im_user'
TARGET_IM_GROUP = 'im_group'
TARGET_TASK_CREATOR = 'task_creator'
TARGET_RELATED_PERSON = 'related_person'

_UNSET = object()


def stable_key(intent) -> str:
    """投递目标稳定 key：target_type + target_key 组合，唯一且稳定，不依赖 IM 发送后
    才生成的 msgUuid——可在发送前用于差集去重判断，作为 notify_delivered_targets 元素。"""
    return f'{intent.target_type}:{intent.target_key}'


def split_text(text, limit=IM_TEXT_MAX_CHARS):
    """超长文本按 limit 切段（优先在换行处断开），返回段列表；保证不超 IM 单条上限。"""
    if not text:
        return []
    segments = []
    while len(text) > limit:
        cut = text.rfind('\n', 0, limit)
        if cut < limit // 2:  # 换行位太靠前则硬切，避免产生过短碎段
            cut = limit
        segments.append(text[:cut])
        text = text[cut:].lstrip('\n')
    if text:
        segments.append(text)
    return segments


# --------------------------------------------------------------------------- #
# 值对象：单条投递意图
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class NotificationIntent:
    task_id: int
    session_id: str
    target_type: str
    target_key: str
    robot: str
    at_all: bool
    at_uids: tuple


# --------------------------------------------------------------------------- #
# 来源会话自动绑定
# --------------------------------------------------------------------------- #
class IntentPlanner:
    """将通知配置展开为投递意图列表。"""

    def __init__(self, task_id, session_id):
        self.task_id = task_id
        self.session_id = session_id

    def build(self, chat_session, config) -> list[NotificationIntent]:
        return [self._intent(config, target)
                for target in self._resolve_targets(config.targets, chat_session)]

    def _intent(self, config, target) -> NotificationIntent:
        return NotificationIntent(
            task_id=self.task_id, session_id=self.session_id,
            target_type=target['target_type'], target_key=target['target_id'],
            robot=config.robot or '', at_all=bool(config.at_all),
            at_uids=tuple(dict.fromkeys(config.at_uids or [])))

    def _resolve_targets(self, targets, chat_session) -> list[dict]:
        """归一化配置目标：展开 task_creator/related_person、规范用户邮箱、去重、限量。"""
        creator_email = self._creator_email(chat_session)
        resolved = []
        seen = set()
        for raw in (targets or [])[:MAX_RESULT_NOTIFY_TARGETS]:
            target_type = raw.get('target_type') or ''
            target_id = raw.get('target_id') or ''
            if target_type == TARGET_TASK_CREATOR:
                target_type, target_id = TARGET_IM_USER, creator_email
            elif target_type == TARGET_RELATED_PERSON:
                notifier_users = getattr(chat_session, 'notifier', None) or []
                for username in notifier_users:
                    uid = str(username).strip().lower()
                    key = (TARGET_IM_USER, uid)
                    if uid and key not in seen:
                        seen.add(key)
                        resolved.append({'target_type': TARGET_IM_USER, 'target_id': uid,
                                         'display_name': uid})
                continue
            target_id = str(target_id).strip()
            if target_type == TARGET_IM_USER:
                target_id = target_id.lower()
            key = (target_type, target_id)
            if target_type not in {TARGET_IM_USER, TARGET_IM_GROUP} or not target_id or key in seen:
                continue
            seen.add(key)
            resolved.append({'target_type': target_type, 'target_id': target_id,
                             'display_name': raw.get('display_name') or target_id})
        return resolved

    @staticmethod
    def _creator_email(chat_session) -> str:
        user = getattr(chat_session, 'user', None)
        email = (getattr(user, 'email', '') or '').strip()
        if email or not user:
            return email
        try:
            from agent.utils.common import username2email
            return username2email(user.username) or ''
        except Exception:
            return ''


# --------------------------------------------------------------------------- #
# 实际发送
# --------------------------------------------------------------------------- #
class ResultNotifyProcessor:
    """订阅和 scanner 共用入口。重复/乱序调用由 run 的 notify_status 吸收。"""

    def __init__(self, session_id, status=''):
        """activity 路径传显式 status；scanner 补偿路径留空，内部从 Agno 首个 run 反查。"""
        self.session_id = session_id
        self.status = status
        self._first_run = _UNSET  # 首个 run 实例级缓存：状态反查与结果回源共用一次拉取

    def process(self) -> bool:
        """按状态分派。仅来源会话缺失（无法投递）返回 False。

        status 为空（scanner 补偿路径）时从 **Agno 任务首个 run** 的最终状态反查——
        被 scanner 扫出即默认主 agent 回调 activity 的事件已丢失，``ChatSession.status``
        从未翻转、不可信；首个 run 的 ``COMPLETED`` → 发结果文本，``PAUSED``（含 HITL
        事件派生暂停）→ 发审核卡，其余状态走 ignore。
        """
        status = (self.status or '').strip().lower() or self._status_from_agno()
        if status == STATUS_COMPLETED:
            return self._handle_completed()
        if status == STATUS_REVIEW:
            return self._handle_review()
        return self._handle_ignore(status)

    def _status_from_agno(self) -> str:
        """scanner 补偿：读 Agno 首个 run 的最终状态定分支；缺失/读不到返回空串（走 ignore）。

        PAUSED（``_run_to_round`` 会把带 HITL 暂停事件的 RUNNING 派生为 PAUSED）映射为
        review；其余状态原样小写返回（failed/error/cancelled 进 STOP_STATUSES 收敛，
        running 等中间态忽略、下轮扫描再判）。
        """
        chat_session = self._require_session()
        if not chat_session:
            return ''
        run = self._first_task_run(chat_session)
        if run is None:
            logger.warning('%s no run session_id=%s', LOG_TAG, self.session_id)
            return ''
        from agent.utils.agno import _run_to_round
        status = ((_run_to_round(run) or {}).get('status') or '').strip().lower()
        return STATUS_REVIEW if status == 'paused' else status

    def _first_task_run(self, chat_session):
        """取定时任务首个 run（runs 按 created_at 倒序，``[-1]`` 最早）；实例内只回源一次。

        会话随时可能在 Web 端被接管产生后续 run，只有首个 run 属于本任务、需通知。
        拉取异常/空列表返回 None，SHALL NOT 抛异常。
        """
        if self._first_run is _UNSET:
            from agent.utils.agno import fetch_session_runs_raw
            try:
                runs = fetch_session_runs_raw(
                    chat_session.session_id, chat_session.agno_user_id or '')
            except Exception as exc:
                logger.warning('%s fetch failed session_id=%s error=%s', LOG_TAG,
                               chat_session.session_id, exc)
                runs = []
            self._first_run = (runs or [None])[-1]
        return self._first_run

    def _handle_completed(self) -> bool:
        """completed：回源最终结果文本，按 per-target 幂等账本差集投递并收敛 run 终态。"""
        run_log = self._eligible_run()
        if run_log is None:
            return True
        config = self._active_config(run_log)
        if config is None:
            return True
        chat_session = self._require_session()
        if not chat_session:
            return False

        # 抢占投递租约（PENDING 不变，仅刷新 notify_at + notify_attempts += 1）：抢不到说明
        # 并发正在投递或租约未过期，直接跳过。run 保持 PENDING——全部目标发送成功后才翻终态，
        # 这样 worker 在发送前/中被杀时 run 不会卡 DELIVERED，租约过期后 scanner 重试。
        if not self._claim(run_log):
            logger.info('%s claim lost session=%s', LOG_TAG, self.session_id)
            return True
        run_log.refresh_from_db(fields=['notify_attempts', 'notify_delivered_targets'])

        # 次数上限：抢到租约即累加尝试，超上限直接收敛 FAILED 停止重试，阻断确定性崩溃风暴。
        if run_log.notify_attempts > MAX_NOTIFY_ATTEMPTS:
            self._settle(run_log, self._FAILED)
            logger.warning('%s max attempts exceeded session=%s attempts=%s', LOG_TAG,
                           self.session_id, run_log.notify_attempts)
            return True

        reply = self._fetch_final_reply(chat_session)
        if reply is None:
            # 哨兵：Agno 暂时拉不到（回源失败/不可用），与真实空串区分——保持 PENDING，
            # 等 scanner 下轮重试，不过早收敛导致永久漏推。
            logger.info('%s result unavailable, keep pending session=%s', LOG_TAG, self.session_id)
            return True
        text = reply.strip()
        if not text:
            # 真实空文本是确定性结果（重试同样为空），直接收敛终态，避免 scanner 无限重捞。
            self._settle(run_log, self._DELIVERED)
            logger.info('%s skipped empty result session=%s', LOG_TAG, self.session_id)
            return True

        intents = IntentPlanner(run_log.task_id, self.session_id).build(
            chat_session, config)
        if not intents:
            self._settle(run_log, self._DELIVERED)
            logger.info('%s no targets session=%s', LOG_TAG, self.session_id)
            return True

        # 差集投递：只补「不在已发账本」的目标，每成功一个落一次账（行锁原子）。账本是
        # {stable_key: 发送时间} 映射，set(dict) 取 key 集合即已送达目标。
        delivered = set(run_log.notify_delivered_targets or {})
        pending_intents = [i for i in intents if stable_key(i) not in delivered]
        if not pending_intents:
            self._settle(run_log, self._DELIVERED)
            logger.info('%s all targets already delivered session=%s', LOG_TAG, self.session_id)
            return True

        deliverer = _result_deliverer(chat_session, text)
        if deliverer is None:
            # 核心形态：结果推送渠道未启用。不记送达（保持 PENDING 由账本机制收敛），
            # 也不伪报成功。
            logger.warning('%s result delivery channel unavailable session=%s',
                           LOG_TAG, self.session_id)
            return True
        for intent in pending_intents:
            if deliverer.deliver_text(intent):
                self._mark_delivered(run_log, stable_key(intent))

        # 收口：全部目标 key 均入账（差集为空）才收敛 DELIVERED；仍有未发目标则保持
        # PENDING，由 scanner 下轮只补剩余（不重发已成功目标）。
        delivered = set(run_log.notify_delivered_targets or {})
        if all(stable_key(i) in delivered for i in intents):
            self._settle(run_log, self._DELIVERED)
            logger.info('%s processed session=%s delivered=%s', LOG_TAG,
                        self.session_id, len(delivered))
        else:
            logger.warning('%s partial delivery keep pending session=%s delivered=%s/%s',
                           LOG_TAG, self.session_id, len(delivered), len(intents))
        return True

    def _handle_review(self) -> bool:
        """review：推送 HITL 审核卡片。不改 run 状态（仍 PENDING 等结果）。

        去重靠 IM 卡片记录表的 pending 状态完成：
        未作答期间卡片保持 ``status='pending'``，scanner 每 15min 重入在此直接跳过；
        作答后卡片翻为 ``updated``，后续若触发新一轮 HITL 暂停可正常发新卡。
        """
        run_log = self._eligible_run()
        if run_log is None:
            return True
        config = self._active_config(run_log)
        if config is None:
            return True
        chat_session = self._require_session()
        if not chat_session:
            return False

        from agent.tasks.tasks import _ensure_step_requirements_for_card

        _card_provider = extensions.get(SLOT_NOTIFICATION)
        if (_card_provider is not None
                and _card_provider.has_pending_hitl_card(session_id=self.session_id)):
            logger.info('%s hitl pending card exists, skip session=%s',
                        LOG_TAG, self.session_id)
            return True

        _ensure_step_requirements_for_card(chat_session)

        intents = IntentPlanner(run_log.task_id, self.session_id).build(
            chat_session, config)
        self._deliver_cards(intents, chat_session)
        logger.info('%s hitl pushed session=%s intents=%s',
                    LOG_TAG, self.session_id, len(intents))
        return True

    def _handle_ignore(self, status) -> bool:
        """其它状态：失败类终态停止追踪，其余（进行中）纯忽略。"""
        if status not in STOP_STATUSES:
            logger.info('%s ignored status=%s session=%s', LOG_TAG, self.status, self.session_id)
            return True
        run_log = self._eligible_run()
        if run_log is None:
            return True
        self._settle(run_log, self._NOT_REQUIRED)
        logger.info('%s stop tracking session=%s status=%s', LOG_TAG, self.session_id, status)
        return True

    # ---- run 级状态原语（全部 CAS，保证并发幂等） ----

    @property
    def _NOT_REQUIRED(self):
        from agent.models import AutomatedTaskRunLog
        return AutomatedTaskRunLog.NOTIFY_NOT_REQUIRED

    @property
    def _DELIVERED(self):
        from agent.models import AutomatedTaskRunLog
        return AutomatedTaskRunLog.NOTIFY_DELIVERED

    @property
    def _FAILED(self):
        from agent.models import AutomatedTaskRunLog
        return AutomatedTaskRunLog.NOTIFY_FAILED

    def _eligible_run(self):
        """取仍待通知的 run；不存在/已删/非 PENDING 返回 None（附原因日志）。"""
        from agent.models import AutomatedTaskRunLog
        run_log = AutomatedTaskRunLog.objects.select_related('task').filter(
            agent_session_id=self.session_id).first()
        if not run_log or run_log.task.deleted:
            logger.info('%s no eligible run session=%s', LOG_TAG, self.session_id)
            return None
        if run_log.notify_status != AutomatedTaskRunLog.NOTIFY_PENDING:
            logger.info('%s already terminal session=%s notify_status=%s', LOG_TAG,
                        self.session_id, run_log.notify_status)
            return None
        return run_log

    def _active_config(self, run_log):
        """取已启用的通知配置；未配置/未启用则标 NOT_REQUIRED 并返回 None。"""
        config = self._load_config(run_log.task)
        if config and config.enabled:
            return config
        self._settle(run_log, self._NOT_REQUIRED)
        logger.info('%s notify disabled session=%s', LOG_TAG, self.session_id)
        return None

    def _require_session(self):
        """取来源 ChatSession；缺失返回 None（附告警，run 保持 PENDING 待 scanner 重扫）。"""
        from agent.models import ChatSession
        chat_session = ChatSession.objects.select_related('user', 'group').filter(
            session_id=self.session_id).first()
        if not chat_session:
            logger.warning('%s exact session missing session=%s', LOG_TAG, self.session_id)
        return chat_session

    def _claim(self, run_log) -> bool:
        """CAS 抢占投递租约：仅 PENDING 且（从未投递过 或 租约已过期）时刷新 notify_at
        并把 notify_attempts +1（随租约原子累加，作次数上限判据），不改 notify_status
        （保持 PENDING）。全部目标发送成功后才翻终态，使 worker 在发送前/中被杀时 run
        不卡在 DELIVERED、租约过期后可被 scanner 重捞。返回是否抢到。
        """
        from agent.models import AutomatedTaskRunLog
        lease_expired = timezone.now() - timedelta(seconds=RESULT_NOTIFY_LEASE_SECONDS)
        return AutomatedTaskRunLog.objects.filter(
            Q(notify_at__isnull=True) | Q(notify_at__lte=lease_expired),
            pk=run_log.pk, notify_status=AutomatedTaskRunLog.NOTIFY_PENDING,
        ).update(notify_at=timezone.now(), notify_attempts=F('notify_attempts') + 1) == 1

    def _settle(self, run_log, notify_status):
        """CAS 收敛：仅在仍 PENDING 时翻到终态。"""
        from agent.models import AutomatedTaskRunLog
        AutomatedTaskRunLog.objects.filter(
            pk=run_log.pk, notify_status=AutomatedTaskRunLog.NOTIFY_PENDING
        ).update(notify_status=notify_status, notify_at=timezone.now())

    def _mark_delivered(self, run_log, key):
        """原子落账（发一个落一个）：行锁读最新账本 → 以稳定 key 为键、发送时间（ISO 字符串）
        为值写入 → 保存。并发两 worker 共享同一 notify_delivered_targets，各自
        select_for_update 读到最新账本、写入互不覆盖 → 用户不重复收到。已存在则幂等无副作用
        （保留首次发送时间）。时间值供「显示已送达但用户没收到」类问题排查定位。
        """
        from agent.models import AutomatedTaskRunLog
        with transaction.atomic():
            locked = AutomatedTaskRunLog.objects.select_for_update().get(pk=run_log.pk)
            targets = dict(locked.notify_delivered_targets or {})
            if key in targets:
                return
            targets[key] = timezone.now().isoformat()
            locked.notify_delivered_targets = targets
            locked.save(update_fields=['notify_delivered_targets'])
        # 刷新内存实例，供收口差集判断读到最新账本。
        run_log.notify_delivered_targets = targets
        logger.info('%s marked delivered session=%s key=%s', LOG_TAG, self.session_id, key)

    @staticmethod
    def _deliver_cards(intents, chat_session) -> int:
        """逐条投递 HITL 卡片，返回失败条数。"""
        deliverer = _result_deliverer(chat_session, '')
        if deliverer is None:
            logger.warning('%s card delivery channel unavailable session=%s',
                           LOG_TAG, getattr(chat_session, 'session_id', ''))
            return len(intents)
        return sum(1 for intent in intents if not deliverer.deliver_card(intent))

    @staticmethod
    def _load_config(task):
        try:
            return task.result_notify_config
        except Exception:
            return None

    def _fetch_final_reply(self, chat_session):
        """从 Agno 回源定时任务首个 run 的回复文本。

        区分「拉不到」与「真空」：run 回源失败/暂不可用（``_first_task_run`` 返回 None）
        时返回哨兵 ``None``，与「真实空回复」``''`` 区分——调用方对哨兵保持 PENDING 待
        scanner 重试，对真实空串才确定性收敛 DELIVERED，避免把「暂时拉不到」误判为
        「无结果」过早收敛导致永久漏推。复用 ``_first_task_run`` 实例缓存，零额外 HTTP。
        """
        from agent.utils.agno import _run_to_round
        run = self._first_task_run(chat_session)
        if run is None:
            logger.warning('%s no run session_id=%s', LOG_TAG, chat_session.session_id)
            return None
        return (_run_to_round(run) or {}).get('agent_reply') or ''


# --------------------------------------------------------------------------- #
# 模块级便捷 API（机器人/默认目标推断的薄封装）
# --------------------------------------------------------------------------- #
def resolve_robot_uid_for_session(chat_session) -> str:
    return _source_binder(chat_session).robot_uid()


def resolve_default_target(chat_session) -> list:
    return _source_binder(chat_session).default_targets()
