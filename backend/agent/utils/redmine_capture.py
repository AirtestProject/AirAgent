"""Redmine（需求管理系统）工单 URL 捕获与消费工具。

P1 职责：
1. 从用户消息文本中提取完整 Redmine issue URL，归一化 host，按 (host, issue_id) 去重。
2. 按会话幂等捕获首条 URL，创建 ``SessionRedmineTicket``（pending），交由 Celery 异步 enrichment。
3. 一键拉 IM 讨论群时，从已 enriched 的工单派生群名与拉群成员邮箱。

P2 扩展（redmine-implicit-capture）：
4. ``extract_implicit_issue_ids`` 从消息中提取隐式单号引用（"单子12345"、"bug 67890"、
   纯 ``#12345``），关键词列表由 ``settings.REDMINE_IMPLICIT_KEYWORDS`` 配置。
5. ``resolve_default_redmine_host`` 推断会话所属 Group 的默认 Redmine host
   （Group 配置 > 同 Group 最近 90 天 enriched 成功记录最高频 host > 留空）。
6. ``upsert_redmine_ticket`` 统一创建/升级/并发去重 helper，供隐式捕获、lazy resolution、
   Agent 回调共用。
7. ``resolve_pending_tickets`` 拉群消费时对 host='' 的 pending 记录做 lazy resolution。
8. ``capture_user_issue_id_for_session`` 将用户显式提交的 ``ChatSession.redmine_issue_id``
   提升为 ``source='user'`` 工单（最高优先级来源），优先于 URL/隐式捕获被消费。

设计要点：
- ``normalize_redmine_host`` 为捕获、Group 配置读取、消费侧三者共用的归一化函数，
  保证去重与匹配一致。
- 捕获 helper 同步执行（< 5ms），仅做提取 + 建行；enrichment 走 Celery，不阻塞对话。
- 捕获 helper 可在同步视图直接调用，也可经 ``database_sync_to_async`` 在 async consumer
  中调用。
- ``extract_implicit_issue_ids`` 是纯函数（仅依赖 settings 提供关键词），可在不启动
  Django server / 不依赖外部服务的情况下被脚本直接调用做正则回归。
"""
import logging
import re
from datetime import timedelta
from urllib.parse import urlparse

from django.conf import settings
from django.db import IntegrityError
from django.db.models import Count, Max
from django.utils import timezone

from agent.models import SessionRedmineTicket

logger = logging.getLogger(__name__)


# ── host 归一化 ────────────────────────────────────────────────────────────────

def normalize_redmine_host(host_or_url: str) -> str:
    """将 Redmine host 归一化为 ``hostname[:port]``（小写、无 scheme/path）。

    输入可以是纯 host（``redmine.example.com``）、带 scheme 的 URL
    （``https://Redmine.Example.com/issues/1``）或带端口（``redmine.example.com:8080``）。
    空值（None / 空串）返回空串。
    """
    if not host_or_url:
        return ''
    raw = str(host_or_url).strip()
    if not raw:
        return ''
    # 若带 scheme 或路径，用 urlparse 提取 netloc
    if '://' in raw or '/' in raw:
        parsed = urlparse(raw if '://' in raw else f'http://{raw}')
        host = parsed.hostname or ''
        port = parsed.port
        if port and port not in (80, 443):
            return f'{host.lower()}:{port}'
        return host.lower()
    # 纯 host[:port]，无 scheme/path
    host = raw.lower()
    return host


# ── URL 提取 ───────────────────────────────────────────────────────────────────

# 匹配 http(s)://<host>/(v6/)?issues/<id>，兼容 /issues/ 与 /v6/issues/ 两种路径。
# host 允许含端口；issue_id 为数字。source_url 捕获组含可选的 query/fragment，
# 使 source_url 为完整 URL。
_REDMINE_URL_RE = re.compile(
    r'https?://(?P<host>[A-Za-z0-9.\-]+(?::\d+)?)/(?:v6/)?issues/(?P<issue_id>\d+)'
    r'(?P<suffix>[?#]\S*)?',
    re.IGNORECASE,
)


def extract_redmine_urls(text: str) -> list:
    """从文本中提取 Redmine issue URL，按 (host, issue_id) 去重。

    返回 ``[{'host', 'issue_id', 'source_url'}, ...]``，host 已归一化。
    无匹配返回空列表。
    """
    if not text:
        return []
    results = []
    seen = set()
    for m in _REDMINE_URL_RE.finditer(str(text)):
        host = normalize_redmine_host(m.group('host'))
        issue_id = m.group('issue_id')
        key = (host, issue_id)
        if key in seen:
            continue
        seen.add(key)
        # source_url 取匹配到的完整 URL（含可选 query/fragment）
        source_url = m.group(0)
        results.append({
            'host': host,
            'issue_id': issue_id,
            'source_url': source_url,
        })
    return results


# ── 隐式单号提取（P2）──────────────────────────────────────────────────────────

# 单号数字长度下限/上限：4-10 位，降低对日期/版本号/手机号的误匹配。
_IMPLICIT_DIGITS = r'\d{4,10}'
# 后文边界防护：单号后不得紧跟 ASCII 字母/数字/下划线（排除十六进制 #1234abcd、
# 超长数字 #12345678901）。用 ASCII-only 而非 \w，避免 CJK 文字被误判为后文粘连。
_IMPLICIT_TRAILING = r'(?![A-Za-z0-9_])'
# 关键词与单号之间的分隔符：允许任意组合的空白 / `#` / 半角冒号 `:` / 中文冒号 `：`。
# 覆盖用户高频写法——"单号：463630"、"单号:463630"、"工单 #12345"、"issue#12345"、
# "需求单42175"（零分隔）。误匹配只由"关键词是否出现"决定，分隔符放宽不引入新风险：
# 时间/电话/日期等非关键词的"冒号+数字"不会被命中。
_IMPLICIT_SEP = r'[\s#：:]*'
# 反向（降级）分支：数字与关键词之间允许的"指示词"片段，覆盖"42510这个单子"、
# "98949这个单"这类数字在前、关键词在后的写法。指示词以"这/该/此 + 单/工单"等强
# 语义组合为主，刻意排除"的工单/的工单已合"——后者是版本号后文粘连的日常表达，
# 当初放弃"看看98949这个单子"用例的根因即此误匹配。指示词列表由
# ``settings.REDMINE_REVERSE_INDICATORS`` 配置，运营期可调。
_IMPLICIT_REVERSE_TAIL = r'[\s#：:]*'  # 指示词内部/前后允许的弱分隔
# 反向分支前文粘连防护：数字前不得紧跟 ASCII 字母/数字/下划线/``#``，排除
# "v42510这个单子"（版本号粘连）、"issue_id42510这个单子"（首轮本应命中 issue_id）
# 等数字被前文吞掉的写法。与纯 ``#`` 分支的 ``(?<![A-Za-z0-9#])`` 思路一致。
_IMPLICIT_REVERSE_LEADING = r'(?<![A-Za-z0-9_#])'


def _build_implicit_regex(keywords):
    r"""根据关键词列表动态构建隐式单号提取正则。

    两条分支：
    - 关键词分支：``(?:kw1|kw2|...)[\s#：:]*(\d{4,10})(?![A-Za-z0-9_])`` —— 关键词与单号
      之间允许任意组合的空白 / ``#`` / 半角冒号 ``:`` / 中文冒号 ``：``（覆盖
      "单号：463630"、"工单 #12345"、"issue#12345"、"需求单42175" 等写法）；
    - 纯 ``#`` 分支：``(?<![A-Za-z0-9#])#(\d{4,10})(?![A-Za-z0-9_])`` —— 前文粘连防护
      排除 URL fragment（``issues/12345#note-1`` 中 ``#`` 前是数字）、连续井号等。

    纯 ``#`` 分支始终生效（不受关键词列表影响）；关键词分支仅在关键词非空时拼接。
    关键词列表可由 ``settings.REDMINE_IMPLICIT_KEYWORDS`` 配置，运营期增减关键词无需改正则代码。

    关键词 alternation 按长度降序排列，避免短关键词吞噬长关键词前缀：例如列表同时含
    ``需求`` 与 ``需求单`` 时，``需求单42175`` 必须被 ``需求单`` 整体匹配，而非被
    ``需求`` 先吃掉前两字后剩下的 ``单42175`` 因 ``单`` 非数字而整条失败。Python ``re``
    的 alternation 是有序匹配（左侧优先且不回溯尝试更长分支），故须显式排序。
    """
    sorted_kws = sorted((k for k in keywords if k), key=len, reverse=True)
    kw_alt = '|'.join(re.escape(k) for k in sorted_kws)
    if kw_alt:
        pattern = (
            rf'(?:{kw_alt}){_IMPLICIT_SEP}({_IMPLICIT_DIGITS}){_IMPLICIT_TRAILING}'
            r'|'
            r'(?<![A-Za-z0-9#])#(' + _IMPLICIT_DIGITS + r')' + _IMPLICIT_TRAILING
        )
    else:
        # 无关键词配置：仅纯 # 分支
        pattern = r'(?<![A-Za-z0-9#])#(' + _IMPLICIT_DIGITS + r')' + _IMPLICIT_TRAILING
    return re.compile(pattern, re.IGNORECASE)


def _build_implicit_reverse_regex(keywords, indicators):
    r"""构建反向（降级）隐式单号正则：数字在前、指示词+关键词在后。

    形态：``(\d{4,10})[\s#：:]*(?:ind1|ind2|...)`` —— 命中"42510这个单子"、
    "98949这个单"等数字在前、紧接指示词的写法。

    设计要点：
    - **只在降级路径调用**（首轮正则无任何匹配时），避免与正向分支竞争；
    - **不要求关键词紧跟指示词**：指示词本身已含强语义（"这个单子"自带"单"），
      故指示词命中即视为有效，关键词仅用于补强场景。这样"@l3code用例 分析一下42510
      这个单子"（指示词"这个单子"内含关键词"单子"）能命中，而"版本 98949 的工单已合"
      （数字后是"的工单"，不含任何指示词）被挡住——这正是当年放弃
      "看看98949这个单子"用例的误匹配根因，此处靠指示词白名单规避；
    - 指示词按长度降序排列，避免短词吞噬长词前缀（同 ``_build_implicit_regex``）。

    ``keywords`` 参数当前未参与匹配（指示词命中即有效），保留签名供未来"指示词+
    关键词"双门控扩展。指示词为空则返回 None（无可降级的反向规则）。
    """
    sorted_inds = sorted((i for i in indicators if i), key=len, reverse=True)
    if not sorted_inds:
        return None
    ind_alt = '|'.join(re.escape(i) for i in sorted_inds)
    pattern = (
        _IMPLICIT_REVERSE_LEADING + r'(' + _IMPLICIT_DIGITS + r')'
        + _IMPLICIT_REVERSE_TAIL + rf'(?:{ind_alt})' + _IMPLICIT_TRAILING
    )
    return re.compile(pattern, re.IGNORECASE)


def _hit_exclude_keyword(text: str, excludes) -> bool:
    """消息是否命中任一排除关键词（大小写不敏感子串匹配）。

    用于在 ``extract_implicit_issue_ids`` 入口整体跳过反馈/问卷类消息。
    ``excludes`` 为空列表时直接返回 False。
    """
    if not excludes:
        return False
    lowered = text.lower()
    return any(kw and kw.lower() in lowered for kw in excludes)


def extract_implicit_issue_ids(text) -> list:
    """从用户消息文本中提取隐式 Redmine 单号引用，按 issue_id 去重。

    支持两类形式：
    1. ``关键词 + 数字单号``（如 "单子12345"、"bug 67890"、"工单 #12345"）—— 关键词列表
       由 ``settings.REDMINE_IMPLICIT_KEYWORDS`` 配置；
    2. 纯 ``#<单号>``（如 "#12345"）—— 始终生效，带前文粘连 + 后文边界防护。

    单号数字长度限制为 4-10 位。同一消息中重复出现的单号去重（无论来自哪种形式）。
    返回去重后的纯字符串列表（顺序无关）。

    排除逻辑：若消息命中 ``settings.REDMINE_IMPLICIT_EXCLUDE_KEYWORDS`` 中任一关键词
    （大小写不敏感子串匹配），整条消息直接返回空列表，不做解析——用于跳过反馈/问卷类消息。

    降级（反向）匹配：当首轮正则未解析出任何单号时，再尝试用反向正则
    （``数字 + 指示词``，如 "42510这个单子"）匹配一次，覆盖"数字在前、关键词在后"
    的写法。指示词列表由 ``settings.REDMINE_REVERSE_INDICATORS`` 配置。仅在首轮无结果
    时触发，保证已有正向/``#`` 命中的消息零回归。
    """
    if not text:
        return []
    text_str = str(text)
    # 排除关键词：命中任一则整条消息不解析（大小写不敏感子串匹配），
    # 用于跳过反馈/问卷类消息（如含 "Feedback"），避免误提工单号。
    excludes = getattr(settings, 'REDMINE_IMPLICIT_EXCLUDE_KEYWORDS', None) or []
    if excludes and _hit_exclude_keyword(text_str, excludes):
        return []
    keywords = getattr(settings, 'REDMINE_IMPLICIT_KEYWORDS', None) or []
    pattern = _build_implicit_regex(keywords)
    seen = set()
    for m in pattern.finditer(str(text)):
        # 两分支各自一个捕获组，取命中的那个
        issue_id = m.group(1) or (m.group(2) if m.lastindex and m.lastindex >= 2 else None)
        if issue_id:
            seen.add(issue_id)

    # 降级：首轮无任何匹配时，用反向正则（数字在前 + 指示词）再试一次，
    # 覆盖"42510这个单子"这类数字在前的写法。首轮已命中则跳过，零回归。
    if not seen:
        indicators = getattr(settings, 'REDMINE_REVERSE_INDICATORS', None) or []
        reverse_pattern = _build_implicit_reverse_regex(keywords, indicators)
        if reverse_pattern is not None:
            for m in reverse_pattern.finditer(text_str):
                issue_id = m.group(1)
                if issue_id:
                    seen.add(issue_id)
    return sorted(seen)


# ── 默认 host 推断（P2）─────────────────────────────────────────────────────────

def get_group_frequent_redmine_host(group) -> str:
    """取同 Group 最近 90 天 enriched + host 非空记录中最高频 host。

    频次相同时取最近 updated_at 的 host。无记录返回空串。host 返回归一化后的值
    （来自既有 ticket.host，已在入库时归一化）。
    """
    if group is None:
        return ''
    threshold = timezone.now() - timedelta(days=90)
    rows = (
        SessionRedmineTicket.objects
        .filter(session__group=group,
                enrichment_status=SessionRedmineTicket.ENRICHMENT_ENRICHED)
        .exclude(host='')
        .filter(updated_at__gte=threshold)
        .values('host')
        .annotate(cnt=Count('id'), latest=Max('updated_at'))
        .order_by('-cnt', '-latest')
    )
    first = rows.first()
    return first['host'] if first else ''


def resolve_default_redmine_host(session) -> tuple:
    """推断会话所属 Group 的默认 Redmine host，返回 ``(host, resolution_source)``。

    优先级：
    1. Group 的 ``Redmine`` 配置 host（``resolution_source='group_config'``）；
    2. 同 Group 最近 90 天 enriched 成功记录中最高频 host（``resolution_source='history'``）；
    3. 都无则返回 ``('', '')``。

    host 经 ``normalize_redmine_host`` 归一化。
    """
    if session is None:
        return '', ''
    group = getattr(session, 'group', None)

    # 1. Group 配置（直接查 DB，避免 OneToOne 反向访问器在配置被删除后返回内存中
    # 陈旧的缓存对象——赋值 FK 会填充反向缓存，DB 删除不会失效）。
    group_redmine = None
    if group is not None:
        try:
            from api.models import Redmine
            group_redmine = Redmine.objects.filter(group=group).first()
        except Exception:
            group_redmine = None
    if group_redmine and group_redmine.host:
        host = normalize_redmine_host(group_redmine.host)
        if host:
            return host, SessionRedmineTicket.RESOLUTION_GROUP_CONFIG

    # 2. 历史推断
    host = get_group_frequent_redmine_host(group)
    if host:
        return host, SessionRedmineTicket.RESOLUTION_HISTORY

    return '', ''


# ── 统一 upsert（P2）────────────────────────────────────────────────────────────

# source 升级表：pending 当前 source → 可升级到的更强 source 集合
_SOURCE_UPGRADE_FROM = {'implicit'}
_SOURCE_UPGRADE_TO = {'url', 'agent', 'user_confirm'}


def _build_issue_source_url(host: str, issue_id: str) -> str:
    """根据归一化后的 host 与 issue_id 拼出标准 Redmine issue URL。

    用于隐式捕获 / agent 回调 / lazy resolution 等无用户原始 URL 的路径：这些路径
    只拿到 host + issue_id，``source_url`` 字段此前恒为空，导致 preview 回链缺失。
    此处补一份标准 ``https://<host>/issues/<issue_id>`` 供前端展示。

    host 为归一化后的 ``hostname[:port]``（无 scheme/path），直接拼 ``https://`` 前缀。
    host 或 issue_id 为空时返回空串（调用方据此跳过写入）。
    """
    if not host or not issue_id:
        return ''
    return f'https://{host}/issues/{issue_id}'


def _apply_pending_upgrade(pending, host, source, resolution_source, source_url):
    """将 pending（host=''）记录升级为完整记录：填 host/resolution_source，按需升级 source。

    enrichment 状态重置为 pending（清除可能因 host='' 时被 enrich 任务标记的 failed），
    保证后续 enrichment 任务能重新拉取。source 仅在当前为 implicit 且新来源为
    url/agent/user_confirm 时升级，否则保留既有 source。
    """
    pending.host = host
    pending.resolution_source = resolution_source or ''
    if pending.source in _SOURCE_UPGRADE_FROM and source in _SOURCE_UPGRADE_TO:
        pending.source = source
    if source_url:
        pending.source_url = source_url
    pending.enrichment_status = SessionRedmineTicket.ENRICHMENT_PENDING
    pending.enrichment_error = ''
    pending.save(update_fields=[
        'host', 'resolution_source', 'source', 'source_url',
        'enrichment_status', 'enrichment_error', 'updated_at',
    ])


def upsert_redmine_ticket(session, host, issue_id, source,
                          resolution_source='', source_url='') -> tuple:
    """统一创建/升级 ``SessionRedmineTicket``，返回 ``(created_or_upgraded: bool, ticket)``。

    - ``host`` 非空且 (session, host, issue_id) 完整记录已存在 → 幂等返回
      ``(False, existing)``，调用方不重复触发 enrichment；
    - ``host`` 非空且存在同 issue_id 的 pending（host=''）记录 → 升级该 pending
      （填 host + resolution_source，source 在 implicit→url/agent/user_confirm 时升级），
      返回 ``(True, ticket)``，调用方触发 enrichment；
    - ``host`` 非空且无既有记录 → 新建完整记录，返回 ``(True, ticket)``；
    - ``host`` 为空 → 创建 pending（host=''）记录，返回 ``(True, ticket)``；既有 pending
      幂等返回 ``(False, existing)``。

    host 经 ``normalize_redmine_host`` 归一化。``source_url`` 为空且 host 非空时，自动补
    标准回链 ``https://<host>/issues/<issue_id>``（隐式捕获 / agent 回调 / lazy resolution
    等无用户原始 URL 的路径此前 source_url 恒空）；调用方显式传入的 source_url 优先不覆盖。
    完整记录幂等返回时不动既有 source_url。并发导致 IntegrityError 时保证最终至多
    一条完整记录（升级撞唯一约束则删 pending、返回既有完整记录）。
    """
    if session is None:
        return False, None
    host = normalize_redmine_host(host or '')
    issue_id = str(issue_id or '').strip()
    if not issue_id:
        return False, None

    # 调用方未传 source_url 且 host 已知时，补一份标准 issue URL（隐式捕获 / agent 回调 /
    # lazy resolution 等无用户原始 URL 的路径此前 source_url 恒空，导致 preview 回链缺失）。
    # 调用方显式传入的 source_url（如 URL 捕获的用户原始 URL 含 query/fragment）优先，不覆盖。
    if host and not source_url:
        source_url = _build_issue_source_url(host, issue_id)

    if host:
        # 1. 完整记录幂等
        existing = SessionRedmineTicket.objects.filter(
            session=session, host=host, issue_id=issue_id).first()
        if existing is not None:
            logger.info(
                '[RedmineUpsert] idempotent complete ticket_id=%s host=%s issue=%s',
                existing.id, host, issue_id)
            return False, existing

        # 2. 升级 pending → 完整记录
        pending = SessionRedmineTicket.objects.filter(
            session=session, host='', issue_id=issue_id).first()
        if pending is not None:
            try:
                _apply_pending_upgrade(
                    pending, host, source, resolution_source, source_url)
            except IntegrityError:
                # 并发已建完整记录：删 pending，返回既有完整记录
                try:
                    pending.delete()
                except Exception:
                    logger.warning(
                        '[RedmineUpsert] failed to delete pending_id=%s after '
                        'IntegrityError', getattr(pending, 'id', None),
                        exc_info=True)
                existing = SessionRedmineTicket.objects.filter(
                    session=session, host=host, issue_id=issue_id).first()
                if existing is not None:
                    logger.info(
                        '[RedmineUpsert] concurrent complete exists ticket_id=%s '
                        'issue=%s', existing.id, issue_id)
                    return False, existing
                # 极端：完整记录又被并发删，则新建
            else:
                logger.info(
                    '[RedmineUpsert] upgraded pending ticket_id=%s -> host=%s issue=%s',
                    pending.id, host, issue_id)
                return True, pending

        # 3. 新建完整记录
        try:
            ticket = SessionRedmineTicket.objects.create(
                session=session, host=host, issue_id=issue_id, source=source,
                source_url=source_url or '', resolution_source=resolution_source or '',
                enrichment_status=SessionRedmineTicket.ENRICHMENT_PENDING)
            logger.info(
                '[RedmineUpsert] created complete ticket_id=%s host=%s issue=%s',
                ticket.id, host, issue_id)
            return True, ticket
        except IntegrityError:
            existing = SessionRedmineTicket.objects.filter(
                session=session, host=host, issue_id=issue_id).first()
            logger.info(
                '[RedmineUpsert] concurrent create -> existing ticket_id=%s issue=%s',
                getattr(existing, 'id', None), issue_id)
            return False, existing

    # host == '' → pending
    existing = SessionRedmineTicket.objects.filter(
        session=session, host='', issue_id=issue_id).first()
    if existing is not None:
        return False, existing
    try:
        ticket = SessionRedmineTicket.objects.create(
            session=session, host='', issue_id=issue_id, source=source,
            source_url=source_url or '', resolution_source='',
            enrichment_status=SessionRedmineTicket.ENRICHMENT_PENDING)
        logger.info(
            '[RedmineUpsert] created pending ticket_id=%s issue=%s',
            ticket.id, issue_id)
        return True, ticket
    except IntegrityError:
        existing = SessionRedmineTicket.objects.filter(
            session=session, host='', issue_id=issue_id).first()
        return False, existing


def resolve_pending_tickets(session) -> list:
    """对会话的 pending（host=''）记录做 lazy resolution，返回需触发 enrichment 的 ticket_id 列表。

    调用 ``resolve_default_redmine_host`` 推断 host：能推断则通过 ``upsert_redmine_ticket``
    升级 pending 为完整记录（source 保持 implicit，resolution_source 记录来源），
    升级成功的 ticket_id 加入返回列表供调用方 delay enrichment；不能推断则保留 pending，
    返回列表不含该记录。
    """
    if session is None:
        return []
    host, resolution_source = resolve_default_redmine_host(session)
    if not host:
        return []
    pendings = list(SessionRedmineTicket.objects.filter(session=session, host=''))
    upgraded_ids = []
    for pending in pendings:
        created, ticket = upsert_redmine_ticket(
            session, host, pending.issue_id,
            source='implicit', resolution_source=resolution_source, source_url='')
        if created and ticket is not None:
            upgraded_ids.append(ticket.id)
    return upgraded_ids




def capture_ticket_for_session(chat_session, text: str) -> tuple:
    """按会话幂等捕获首条 Redmine URL，创建 ``SessionRedmineTicket``。

    P1 仅处理首条 URL：会话已有 ticket（``session.redmine_tickets.exists()``）时直接跳过，
    不创建、不触发 enrichment。无 URL 不创建。

    Args:
        chat_session: ``ChatSession`` 实例（已持久化）。
        text: 用户消息文本。

    Returns:
        ``(created: bool, ticket_id: int | None)``。``created=True`` 表示本次新建了一条
        ticket（调用方应触发 enrichment）；``created=False`` 表示跳过或无 URL。
    """
    if chat_session is None:
        return False, None

    urls = extract_redmine_urls(text or '')
    if not urls:
        return False, None

    # P1：会话已有 ticket 则跳过后续捕获
    if chat_session.redmine_tickets.exists():
        return False, None

    first = urls[0]
    try:
        ticket = SessionRedmineTicket.objects.create(
            session=chat_session,
            host=first['host'],
            issue_id=first['issue_id'],
            source='url',
            source_url=first['source_url'],
            enrichment_status=SessionRedmineTicket.ENRICHMENT_PENDING,
        )
    except IntegrityError:
        # 并发同会话同 (host, issue_id) 已被创建，幂等跳过
        logger.info(
            '[RedmineCapture] IntegrityError on session=%s issue=%s, skip (concurrent)',
            getattr(chat_session, 'session_id', None), first['issue_id'],
        )
        return False, None
    # P2：URL 完整记录创建后，清理同 session、同 issue_id 的隐式 pending（host=''）记录，
    # 避免一条工单既有 URL 完整记录又有隐式 pending 并存。
    try:
        SessionRedmineTicket.objects.filter(
            session=chat_session, issue_id=first['issue_id'], host='').delete()
    except Exception:
        logger.warning(
            '[RedmineCapture] failed to clean pending for session=%s issue=%s',
            getattr(chat_session, 'session_id', None), first['issue_id'], exc_info=True)
    logger.info(
        '[RedmineCapture] captured ticket id=%s session=%s host=%s issue=%s',
        ticket.id, getattr(chat_session, 'session_id', None),
        first['host'], first['issue_id'],
    )
    return True, ticket.id


def capture_implicit_tickets_for_session(chat_session, text: str,
                                          exclude_issue_ids=None) -> list:
    """对会话执行隐式单号捕获，返回需触发 enrichment 的 ticket_id 列表。

    在 URL 捕获之后调用。``exclude_issue_ids`` 为本轮 URL 捕获已覆盖的 issue_id 集合，
    隐式路径跳过这些 issue_id，避免同单号重复。对每个隐式 issue_id：
    - 调用 ``resolve_default_redmine_host`` 推断 host；
    - 能推断则通过 ``upsert_redmine_ticket`` 创建/升级为完整记录，新建/升级成功则加入
      enrichment 列表；
    - 不能推断则创建 pending（host=''）记录，不触发 enrichment。

    全程异常仅记录日志、返回已收集的列表，不外抛。
    """
    enriched_ids = []
    if chat_session is None:
        return enriched_ids
    try:
        implicit_ids = extract_implicit_issue_ids(text or '')
        if not implicit_ids:
            return enriched_ids
        excluded = {str(i) for i in (exclude_issue_ids or [])}
        for issue_id in implicit_ids:
            if issue_id in excluded:
                continue
            host, resolution_source = resolve_default_redmine_host(chat_session)
            created, ticket = upsert_redmine_ticket(
                chat_session, host, issue_id,
                source='implicit', resolution_source=resolution_source)
            if created and ticket is not None and ticket.host:
                enriched_ids.append(ticket.id)
    except Exception as exc:
        logger.warning(
            '[RedmineCapture] implicit capture failed session=%s: %s',
            getattr(chat_session, 'session_id', None), exc, exc_info=True)
    return enriched_ids


def capture_user_issue_id_for_session(chat_session) -> tuple:
    """将用户显式提交的 ``ChatSession.redmine_issue_id`` 提升为 ``SessionRedmineTicket``。

    ``redmine_issue_id`` 是用户通过 API/webhook 触发时自行提交的裸单号，比从消息文本中
    隐式解析的更准确。此处把它作为 ``source='user'`` 的工单入库，使其进入既有选票体系
    （``_pick_best_ticket``），并在 ``source='user'`` enriched 时享受最高优先级。

    单号是裸数字、无 host，故复用 ``resolve_default_redmine_host`` 推断 host：
    - 能推断（group_config / history）→ 经 ``upsert_redmine_ticket`` 创建/升级完整记录，
      新建或升级成功则返回 ``(True, ticket.id)`` 供调用方派发 enrichment；
    - 不能推断 → 创建 pending（host=''）记录，返回 ``(False, None)``，不派发 enrichment
      （拉群消费时 ``resolve_pending_tickets`` 会再做一次 lazy 推断）；
    - ``redmine_issue_id`` 为空 → 直接 ``(False, None)`` no-op。

    与 URL/隐式捕获共用 ``upsert_redmine_ticket`` 的幂等与去重：同 (host, issue_id) 已存在
    则不重复派发；后续 URL 捕获到同单号时 ``capture_ticket_for_session`` 的 ``exists()``
    跳过 + upsert 幂等保证 source='user' 不被覆盖。

    Args:
        chat_session: ``ChatSession`` 实例（已持久化，含 ``redmine_issue_id``）。

    Returns:
        ``(created: bool, ticket_id: int | None)``。``created=True`` 表示本次新建/升级了
        一条有 host 的完整记录（调用方应触发 enrichment）。
    """
    if chat_session is None:
        return False, None
    try:
        redmine_issue_id = getattr(chat_session, 'redmine_issue_id', None)
        if redmine_issue_id is None or redmine_issue_id == '':
            return False, None
        issue_id_str = str(redmine_issue_id).strip()
        if not issue_id_str:
            return False, None
        host, resolution_source = resolve_default_redmine_host(chat_session)
        created, ticket = upsert_redmine_ticket(
            chat_session, host, issue_id_str,
            source='user', resolution_source=resolution_source)
        if created and ticket is not None and ticket.host:
            return True, ticket.id
        return False, None
    except Exception as exc:
        logger.warning(
            '[RedmineCapture] user issue_id capture failed session=%s: %s',
            getattr(chat_session, 'session_id', None), exc, exc_info=True)
        return False, None


# ── 一键拉群消费 ───────────────────────────────────────────────────────────────

def derive_im_group_name(ticket) -> str:
    """从已捕获工单派生 IM 讨论群名：``[QA讨论] #<issue_id> <title[:30]>``。

    title 截断至约 30 字符；整体超长由 ``create_group_for_session`` 既有逻辑兜底
    截断至 IM 群名的 60 字符上限。
    """
    issue_id = getattr(ticket, 'issue_id', '') or ''
    title = (getattr(ticket, 'title', '') or '').strip()
    if title:
        title = title[:30]
        name = f'[QA讨论] #{issue_id} {title}'
    else:
        name = f'[QA讨论] #{issue_id}'
    return name
