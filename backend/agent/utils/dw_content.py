"""数字员工内容生成：对话开场建议 prompt（场景 A）与说明书（场景 B）。

统一承载两场景共用的能力摘要提取、指纹计算、LLM 调用与产出校验，
避免为少量逻辑散落多个 util 模块（对齐「尽量简化」）。

LLM 输入源统一取自 DigitalWorker 真实字段：
  - description（简述）
  - agent_detail（Agno 标准返回：description / members 子 agent / tools）
  - skills（hosted 类型技能列表）
  - display_name / name（仅供 LLM 参考，不进入指纹）
"""
import hashlib
import json
import logging
import re

from django.conf import settings

from api.utils.openai_compatible import OpenAIClient

logger = logging.getLogger(__name__)

# 占位符/未填充痕迹
_PLACEHOLDER_RE = re.compile(
    r'(\{\{.*?\}\}|\{[a-zA-Z_][\w]*\}|<[^>]+>|xxx|XXX|placeholder|TODO|待填|占位|示例名称)')
# 行首列表标记 / 编号
_LIST_MARK_RE = re.compile(r'(^|\n)\s*([-*]|\d+[.、)])\s')
# CJK 统一表意文字
_CJK_RE = re.compile(r'[\u4e00-\u9fff]')
# 第一人称请求句的轻量特征
_REQUEST_MARKERS = ('我', '帮我', '请', '给我', '咱', '如何', '怎么', '能不能', '可以帮')


# ─────────────────────────── 能力摘要与指纹 ───────────────────────────

def _field(worker, key, default=''):
    if isinstance(worker, dict):
        return worker.get(key, default)
    return getattr(worker, key, default)


def _agent_detail_lines(detail):
    """从 Agno 标准返回中防御式提取 description / members / tools 摘要行。"""
    lines = []
    if not isinstance(detail, dict):
        return lines
    desc = (detail.get('description') or '').strip()
    if desc:
        lines.append(f'定位: {desc}')
    for m in (detail.get('members') or []):
        if isinstance(m, dict):
            name = (m.get('name') or m.get('role') or '').strip()
            mdesc = (m.get('description') or m.get('role') or '').strip()
            if name or mdesc:
                lines.append(f'成员: {name} - {mdesc}'.strip(' -'))
        elif isinstance(m, str) and m.strip():
            lines.append(f'成员: {m.strip()}')
    for t in (detail.get('tools') or []):
        if isinstance(t, dict):
            name = (t.get('name') or '').strip()
            tdesc = (t.get('description') or '').strip()
            if name or tdesc:
                lines.append(f'工具: {name} - {tdesc}'.strip(' -'))
        elif isinstance(t, str) and t.strip():
            lines.append(f'工具: {t.strip()}')
    return lines


def _skill_names(skills):
    names = []
    for s in (skills or []):
        if isinstance(s, dict):
            n = (s.get('skill_name') or s.get('name') or '').strip()
            if n:
                names.append(n)
        elif isinstance(s, str) and s.strip():
            names.append(s.strip())
    return names


def build_capability_summary(worker):
    """组装用于 LLM 的能力摘要（不含名称/头像，保证指纹对无关字段变更稳定）。"""
    lines = []
    desc = (_field(worker, 'description') or '').strip()
    if desc:
        lines.append(f'简述: {desc}')
    lines.extend(_agent_detail_lines(_field(worker, 'agent_detail')))
    skill_names = _skill_names(_field(worker, 'skills'))
    if skill_names:
        lines.append('技能: ' + '、'.join(sorted(skill_names)))
    return '\n'.join(lines).strip()


def compute_suggested_fingerprint(worker):
    """对能力摘要算 sha256；无有效内容返回空串（调用方据此跳过生成）。"""
    summary = build_capability_summary(worker)
    if not summary:
        return ''
    return hashlib.sha256(summary.encode('utf-8')).hexdigest()


# ─────────────────────────── LLM 调用 ───────────────────────────

def _new_client(model=None):
    return OpenAIClient(
        model_name=model or settings.LLM_MODEL,
        api_key=settings.OPENAI_API_KEY or 'sk-no-auth-required',
        base_url=settings.OPENAI_BASE_URL,
    )


def _parse_json(raw):
    """容忍 ```json 代码块包裹，提取首个 JSON 对象并解析。

    解析失败（模型直出纯文本，非 JSON）时不抛异常，返回清洗后的原文本字符串，
    交由调用方决定是否当作正文兜底使用。
    """
    text = (raw or '').strip()
    if text.startswith('```'):
        text = re.sub(r'^```[a-zA-Z]*\s*', '', text)
        text = re.sub(r'\s*```$', '', text).strip()
    start, end = text.find('{'), text.rfind('}')
    candidate = text[start:end + 1] if start != -1 and end != -1 and end > start else text
    try:
        return json.loads(candidate)
    except ValueError:
        return text


def _call_llm_json(system_prompt, user_prompt, timeout, temperature=0.7):
    client = _new_client()
    # 关掉 SDK 默认重试：整篇生成本就耗时，重试只会成倍拖长直至总超时
    completion = client.client.with_options(max_retries=0).chat.completions.create(
        model=client.model_name,
        messages=[
            {'role': 'system', 'content': system_prompt},
            {'role': 'user', 'content': user_prompt},
        ],
        temperature=temperature,
        timeout=timeout,
    )
    raw = completion.choices[0].message.content
    return _parse_json(raw)


def _non_cjk_ratio(text):
    if not text:
        return 1.0
    stripped = re.sub(r'\s', '', text)
    if not stripped:
        return 1.0
    cjk = len(_CJK_RE.findall(stripped))
    return 1.0 - cjk / len(stripped)


# ─────────────────────────── 场景 A：建议 prompt ───────────────────────────

SUGGESTED_PROMPTS_SYSTEM = (
    '你是数字员工使用向导。根据员工的能力信息，为用户生成两条"开场提问"建议，'
    '帮助用户知道第一句该如何向该员工提问。要求：\n'
    '1. 以用户第一人称口吻表达诉求（如"帮我…"、"我想…"、"请…"）。\n'
    '2. 每条 10-40 个汉字，单句纯文本，不要 Markdown、编号、换行或引号。\n'
    '3. 第一条(main)聚焦该员工的主线/核心能力；第二条(side)聚焦一个具体的支线场景。\n'
    '4. 两条内容不得雷同。\n'
    '5. 只依据给定信息，不要虚构不存在的功能。\n'
    '仅输出 JSON：{"main": "...", "side": "..."}；'
    '若信息不足以生成有效建议，输出 {"insufficient": true}。'
)


def _build_suggested_user_prompt(worker):
    name = (_field(worker, 'display_name') or _field(worker, 'name') or '').strip()
    summary = build_capability_summary(worker)
    return f'数字员工名称: {name}\n能力信息:\n{summary}'


def validate_suggested_prompt(text):
    """校验单条建议短句，返回 (ok, reason)。"""
    if not isinstance(text, str) or not text.strip():
        return False, 'empty'
    t = text.strip()
    n = len(t)
    if n < 10 or n > 40:
        return False, 'length'
    if '\n' in t or '#' in t:
        return False, 'format'
    if _LIST_MARK_RE.search(t):
        return False, 'format'
    if _PLACEHOLDER_RE.search(t):
        return False, 'placeholder'
    if _non_cjk_ratio(t) >= 0.5:
        return False, 'language'
    if not any(m in t for m in _REQUEST_MARKERS):
        return False, 'not_request'
    return True, ''


def _bigrams(text):
    s = re.sub(r'\s', '', text)
    return {s[i:i + 2] for i in range(len(s) - 1)}


def is_duplicated(a, b, threshold=0.7):
    ba, bb = _bigrams(a), _bigrams(b)
    if not ba or not bb:
        return a.strip() == b.strip()
    overlap = len(ba & bb) / len(ba | bb)
    return overlap >= threshold


def generate_suggested_prompts(worker, timeout=30):
    """调用 LLM 生成两条建议，校验后返回 (status, main, side, reason)。

    status ∈ {'ok', 'insufficient', 'invalid'}。异常向上抛由调用方处理。
    """
    if not build_capability_summary(worker):
        return 'insufficient', '', '', 'no_source'
    data = _call_llm_json(
        SUGGESTED_PROMPTS_SYSTEM, _build_suggested_user_prompt(worker),
        timeout=timeout, temperature=0.7)
    if not isinstance(data, dict):
        return 'invalid', '', '', 'invalid_output'
    if data.get('insufficient'):
        return 'insufficient', '', '', 'insufficient'
    main = (data.get('main') or '').strip()
    side = (data.get('side') or '').strip()
    ok_m, reason_m = validate_suggested_prompt(main)
    ok_s, reason_s = validate_suggested_prompt(side)
    if not ok_m:
        return 'invalid', '', '', f'main_{reason_m}'
    if not ok_s:
        return 'invalid', '', '', f'side_{reason_s}'
    if is_duplicated(main, side):
        return 'invalid', '', '', 'duplicated'
    return 'ok', main, side, ''


# ─────────────────────────── 场景 B：说明书 ───────────────────────────

MANUAL_SYSTEM = (
    '你是数字员工文档助手。根据员工信息撰写一份"使用说明书"，固定包含以下五段且顺序不变：\n'
    '① 一句话定位；② 使用场景；③ 前置准备与输入；'
    '④ 操作说明（至少给出 2 条可直接使用的提示词示例及预期结果）；⑤ 注意事项。\n'
    '要求：总长度 400-800 个汉字；纯文本分段（段间用空行），不要使用 # 标题符、'
    '- 或数字编号等列表标记；忠实反映给定信息，不虚构。\n'
    '仅输出 JSON：{"doc": "...全文..."}；'
    '若信息不足以生成有效说明书，输出 {"insufficient": true}。'
)


# 流式版：直出纯文本正文（不套 JSON），insufficient 由调用方流前预检兜底
MANUAL_STREAM_SYSTEM = (
    '你是数字员工文档助手。根据员工信息撰写一份"使用说明书"，固定包含以下五段且顺序不变：\n'
    '① 一句话定位；② 使用场景；③ 前置准备与输入；'
    '④ 操作说明（至少给出 2 条可直接使用的提示词示例及预期结果）；⑤ 注意事项。\n'
    '要求：总长度 400-800 个汉字；纯文本分段（段间用空行），不要使用 # 标题符、'
    '- 或数字编号等列表标记；忠实反映给定信息，不虚构。\n'
    '直接输出说明书正文本身，不要输出 JSON、代码块或任何额外说明文字。'
)


def _build_manual_user_prompt(payload):
    parts = [f"数字员工名称: {(payload.get('name') or '').strip()}"]
    current = (payload.get('current_doc') or '').strip()
    if current:
        parts.append(f'已有说明/简述(参考): {current[:500]}')
    agent_url = (payload.get('agent_url') or '').strip()
    if agent_url:
        parts.append(f'Agent URL: {agent_url}')
    lines = _agent_detail_lines(payload.get('agent_detail'))
    if lines:
        parts.append('能力信息:\n' + '\n'.join(lines))
    skill_names = _skill_names(payload.get('skills'))
    if skill_names:
        parts.append('技能: ' + '、'.join(skill_names))
    return '\n'.join(parts)


def validate_manual(doc):
    """校验说明书，返回 (ok, reason)。"""
    if not isinstance(doc, str) or not doc.strip():
        return False, 'empty'
    t = doc.strip()
    n = len(t)
    # if n < 400 or n > 800:
    #     return False, 'length'
    # if '#' in t or _LIST_MARK_RE.search(t):
    #     return False, 'format'
    # if _PLACEHOLDER_RE.search(t):
    #     return False, 'placeholder'
    # if _non_cjk_ratio(t) >= 0.4:
    #     return False, 'language'
    return True, ''


def has_manual_source(payload):
    """名称之外是否有可供生成的能力信息。"""
    if (payload.get('current_doc') or '').strip():
        return True
    if (payload.get('agent_url') or '').strip():
        return True
    if _agent_detail_lines(payload.get('agent_detail')):
        return True
    return bool(_skill_names(payload.get('skills')))


def generate_manual(payload, timeout):
    """调用 LLM 生成说明书，校验后返回 (status, doc, reason)。

    status ∈ {'ok', 'insufficient', 'invalid'}。异常（含超时）向上抛。
    """
    if not (payload.get('name') or '').strip() or not has_manual_source(payload):
        return 'insufficient', '', 'insufficient_source'
    data = _call_llm_json(
        MANUAL_SYSTEM, _build_manual_user_prompt(payload),
        timeout=timeout, temperature=0.5)
    # 模型未按 JSON 输出（直出纯文本正文）时兜底：把纯文本当 doc 走校验
    if isinstance(data, str):
        data = {'doc': data}
    if not isinstance(data, dict):
        return 'invalid', '', 'invalid_output'
    if data.get('insufficient'):
        return 'insufficient', '', 'insufficient_source'
    doc = (data.get('doc') or '').strip()
    ok, reason = validate_manual(doc)
    if not ok:
        return 'invalid', '', reason
    return 'ok', doc, ''


def stream_manual(payload):
    """流式生成说明书：逐 chunk yield 纯文本增量；末尾 yield 校验哨兵 dict
    ``{'done': True, 'valid': bool, 'reason': str, 'length': int}``。

    调用方（view）负责把增量编码为 SSE，并在流前用 ``has_manual_source`` 预检
    insufficient。校验为**事后**进行——已吐出的内容无法收回，前端据末尾 done
    事件的 ``valid`` 决定保留或丢弃。异常向上抛，由调用方兜底。
    """
    client = _new_client()
    messages = [
        {'role': 'system', 'content': MANUAL_STREAM_SYSTEM},
        {'role': 'user', 'content': _build_manual_user_prompt(payload)},
    ]
    buf = []
    for chunk in client.get_stream_response(messages, temperature=0.5):
        buf.append(chunk)
        yield chunk
    doc = ''.join(buf).strip()
    ok, reason = validate_manual(doc)
    yield {'done': True, 'valid': ok, 'reason': reason, 'length': len(doc)}
