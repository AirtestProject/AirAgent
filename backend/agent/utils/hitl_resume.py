"""通用 HITL 判断与答案组装（核心持有，不依赖 IM）。

本模块由 `bots/lifecycle.py` 中**不含 IM 语义**的纯判断/提取函数迁入。函数体与迁出前
逐字一致，`bots/lifecycle.py` 反向 import 本模块，调用方无需改动。

**归属原则**：只放"读 review/cache 快照 → 布尔/文本/结构"这类纯判断。任何发卡、群、
IM 客户端、主持业务都不进这里。新增通用 HITL helper 一律先放本模块；IM 专属逻辑
留在 IM 域。

**依赖**：只依赖 `django.core.cache` 与标准库。禁止 import 可选 IM 集成包。
"""
import hashlib

from django.core.cache import cache


def _extract_hitl_question(session=None, review: dict = None) -> str:
    """Extract the HITL question text from a review block for display.

    ``review`` 优先：传入合并后的 review dict（Redis 缓存 + last_activity.review）。
    否则从 ``session.last_activity.review`` 读取（向后兼容旧调用方）。

    返回**第一题**文本（向后兼容仍按单题读取的调用方）；多题场景请改用
    ``_extract_hitl_questions``。输入型（文本填写）问题同样可提取（取 ``description``/``name``）。
    """
    questions = _extract_hitl_questions(session=session, review=review)
    return questions[0]['text'] if questions else ''

def _current_step_requirement(review: dict) -> dict:
    """返回 ``step_requirements`` 数组里**当前轮**的 step dict（可能为空 dict）。

    背景：Agno 在同一 loop 步骤多次暂停时，会把每一轮的 step 快照**追加**到
    ``step_requirements``（同 ``step_index``、同 ``executor_run_id``、递增
    ``executor_requirements[-1].created_at``）。旧的 step 保留，最后一项才是当前
    待答轮。若把全部历史 step 都当当前轮，发问会把多轮旧题累加一起发（问题1），
    答案也会把单值广播到所有历史 step 的题（问题2）。

    判定：取 ``executor_requirements[-1].created_at`` 最大的 step；同 created_at
    或缺失时退化为取数组最后一项。仅用于群聊主持路径（发问/答案），前端 web 走
    fetch-hil-requirements 不经过本函数。
    """
    srs = review.get('step_requirements') if isinstance(review, dict) else None
    if not srs or not isinstance(srs, list):
        return {}

    def _step_created_at(step: dict) -> str:
        ers = step.get('executor_requirements') if isinstance(step, dict) else None
        if not isinstance(ers, list) or not ers:
            return ''
        last = ers[-1] if isinstance(ers[-1], dict) else {}
        return (last.get('created_at') or '') or ''

    best = None
    best_ts = ''
    for step in srs:
        if not isinstance(step, dict):
            continue
        ts = _step_created_at(step)
        # 字符串 ISO 时间戳字典序与时间序一致；空 ts 视为最旧
        if ts and ts >= best_ts:
            best_ts = ts
            best = step
    if best is not None:
        return best
    # 全无 created_at：退化为最后一项（保持旧行为：单 step 场景仍正确）
    for step in reversed(srs):
        if isinstance(step, dict):
            return step
    return {}

def _schema_filled(schema) -> bool:
    """单个 feedback/input schema 是否已填答（D-answered 过滤用）。

    选项型（user_feedback_schema）：``selected_options`` 为非空 list 视为已答。
    输入型（user_input_schema）：``value`` 为非空字符串视为已答。
    其余形态（无 selected_options/value 字段，或显式 None/空）视为未答。
    """
    if not isinstance(schema, dict):
        return False
    sel = schema.get('selected_options')
    if isinstance(sel, list) and sel:
        return True
    val = schema.get('value')
    if isinstance(val, str) and val.strip():
        return True
    return False

def _question_answered(schema) -> bool:
    """单个问题/schema 是否已填答（mark_skipped「已答问题跳过无意义」判定用，口径宽于 _schema_filled）。

    覆盖三种形态：
    - user_feedback_schema：``selected_options`` 非空 / ``options[].selected`` 任一 True；
    - tool_args.questions 项：``options[].selected`` 任一 True（_apply_supplement 只填 selected）；
    - user_input_schema：``value`` 非空。
    """
    if not isinstance(schema, dict):
        return False
    sel = schema.get('selected_options')
    if isinstance(sel, list) and sel:
        return True
    val = schema.get('value')
    if isinstance(val, str) and val.strip():
        return True
    for opt in (schema.get('options') or []):
        if isinstance(opt, dict) and opt.get('selected'):
            return True
    return False

def _step_has_answered_schema(step: dict) -> bool:
    """单个 step 是否已有完整用户回答。"""
    if not isinstance(step, dict):
        return False
    ers = step.get('executor_requirements')
    if not isinstance(ers, list) or not ers:
        return False
    # 取当前轮 step 的最后一个 executor_requirement（与 _step_created_at 同口径）
    er = ers[-1] if isinstance(ers[-1], dict) else {}
    te = er.get('tool_execution')
    if not isinstance(te, dict) or not te.get('answered'):
        return False
    # 收集该 step 全部 feedback/input schema（顶层 step / executor_requirements / tool_execution 三层）
    schemas = []
    for s in (step.get('user_feedback_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    for s in (er.get('user_feedback_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    for s in (te.get('user_feedback_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    for s in (step.get('user_input_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    for s in (er.get('user_input_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    for s in (te.get('user_input_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    # 无任何 schema 项时不视为答完（无法证明已答，保守返回 False 交由既有逻辑）
    if not schemas:
        return False
    return all(_schema_filled(s) for s in schemas)

def _all_answered_steps_newer_than_pending(review: dict) -> bool:
    """是否存在已答快照晚于所有未答快照。

    Agno GET run 可能返回同一暂停轮次的多个 step 快照：旧快照仍是 answered=None，
    新快照已包含 answered=True + selected_options/value。按 created_at 取"最大"会在
    时间戳并列或旧快照排序靠后时误选未答残留。只要最新已答快照不早于任何未答快照，
    就可判定本轮已答完，避免新话题被旧 HITL 残留截获。
    """
    srs = review.get('step_requirements') if isinstance(review, dict) else None
    if not srs or not isinstance(srs, list):
        return False

    def _step_created_at(step: dict) -> str:
        ers = step.get('executor_requirements') if isinstance(step, dict) else None
        if not isinstance(ers, list) or not ers:
            return ''
        last = ers[-1] if isinstance(ers[-1], dict) else {}
        return (last.get('created_at') or '') or ''

    answered_ts = []
    pending_ts = []
    for step in srs:
        if not isinstance(step, dict):
            continue
        ts = _step_created_at(step)
        if _step_has_answered_schema(step):
            answered_ts.append(ts)
        else:
            pending_ts.append(ts)
    if not answered_ts:
        return False
    if not pending_ts:
        return True
    answered_max = max(answered_ts)
    pending_max = max(pending_ts)
    # 时间戳全缺时无法证明已答快照不早于未答快照，保守保留待答问题。
    if not answered_max and not pending_max:
        return False
    return answered_max >= pending_max

def _current_step_answered(review: dict) -> bool:
    """当前轮 step 是否已答完（不再当"待确认问题"提取）。

    回归场景：用户在 IM 群回答 ask_user 问题后，
    IM 卡片回调或群文字回填把答案写到 ``tool_execution.answered=True`` +
    ``selected_options`` / ``value``，agent resume 续跑后 review/cache 中仍可能残留旧的
    未答 step 快照。若此后用户聊新话题 @机器人，``run_moderator_loop`` 入口不能再把
    旧问题当当前待确认问题提取，否则会再次回填旧答案而非透传新话题。

    判定口径：当前 step 已完整填答，或 step_requirements 内存在不早于所有未答快照的
    已答快照。仅判定 ``answered`` 不够——必须同时确认答案已落 selected_options/value。
    """
    step = _current_step_requirement(review)
    if _step_has_answered_schema(step):
        return True
    return _all_answered_steps_newer_than_pending(review)

def _collect_feedback_schemas(review: dict) -> list:
    """收集 review 块里当前轮的 user_feedback_schema（含各嵌套层），去重后返回。

    只遍历**当前轮 step**（``_current_step_requirement``）而非全部历史 step：
    Agno loop 步骤多轮暂停会追加历史 step 快照，全量遍历会把多轮旧题累加，导致
    发问重发旧题、答案广播错位。顶层 ``user_feedback_schema`` 不属多轮累积，保留。

    供 ``_extract_hitl_options`` 等复用，遍历层级与 hitl_resume.py::_apply_supplement
    的 all_schemas 收集保持一致（顶层 / executor_requirements / tool_execution）。
    """
    schemas = []
    for s in (review.get('user_feedback_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    step = _current_step_requirement(review)
    for req in ([step] if step else []):
        if not isinstance(req, dict):
            continue
        for s in (req.get('user_feedback_schema') or []):
            if isinstance(s, dict):
                schemas.append(s)
        for er in (req.get('executor_requirements') or []):
            if not isinstance(er, dict):
                continue
            for s in (er.get('user_feedback_schema') or []):
                if isinstance(s, dict):
                    schemas.append(s)
            te = er.get('tool_execution') or {}
            if isinstance(te, dict):
                for s in (te.get('user_feedback_schema') or []):
                    if isinstance(s, dict):
                        schemas.append(s)
                # tool_args.questions[0].options 是同一组选项的另一种形态
                questions = (te.get('tool_args') or {}).get('questions') or []
                if questions and isinstance(questions[0], dict):
                    for opt in (questions[0].get('options') or []):
                        if isinstance(opt, dict) and opt.get('label'):
                            schemas.append({'options': [opt]})
    return schemas

def _collect_input_schemas(review: dict) -> list:
    """收集 review 块里所有 ``user_input_schema`` 项（输入型/文本填写问题）。

    与 ``_collect_feedback_schemas`` 对称，遍历顶层 / step_requirements /
    executor_requirements / tool_execution 四层嵌套，返回输入型 schema 项列表
    （每项形如 ``{name, description, field_type, value}``，问题文本在 ``name``+``description``）。
    """
    schemas = []
    for s in (review.get('user_input_schema') or []):
        if isinstance(s, dict):
            schemas.append(s)
    step = _current_step_requirement(review)
    for req in ([step] if step else []):
        if not isinstance(req, dict):
            continue
        for s in (req.get('user_input_schema') or []):
            if isinstance(s, dict):
                schemas.append(s)
        for er in (req.get('executor_requirements') or []):
            if not isinstance(er, dict):
                continue
            for s in (er.get('user_input_schema') or []):
                if isinstance(s, dict):
                    schemas.append(s)
            te = er.get('tool_execution') or {}
            if isinstance(te, dict):
                for s in (te.get('user_input_schema') or []):
                    if isinstance(s, dict):
                        schemas.append(s)
    return schemas

def _hitl_resumed_set_key(session_id: str) -> str:
    """已 resume 的 pause_key 集合的 Redis key（confirmation/output_review 判重用）。

    confirmation/output_review 是一次性布尔 resume、不留 schema 填充痕迹，现有
    ``_current_step_answered``（依赖 schema 填充态）对它们失效。改用 pause_key 维度判重：
    resume 成功后把 pause_key（= hitl_id）写入此 set，``_extract_hitl_questions`` 入口
    命中则返回 []。仅 hitl_id 非空时启用（见 D4 循环依赖说明）。TTL 7200s 与 HITL pause
    上下文一致。
    """
    return f'hitl_resumed_keys:{session_id}'

def _pause_key_already_resumed(session_id: str, pause_key: str) -> bool:
    """pause_key 是否已在 ``hitl_resumed_keys:{session_id}`` 集合中（已 resume 过）。

    纯查询、无副作用。``pause_key`` 为空或 cache 异常时返回 False（保守不拦截）。
    用 get/set 存 list（而非 sadd/sismember）以兼容 LocMemCache 等不支持集合操作的后端。
    """
    if not session_id or not pause_key:
        return False
    try:
        from django.core.cache import cache
        resumed = cache.get(_hitl_resumed_set_key(session_id)) or []
        return pause_key in resumed
    except Exception:
        return False

def _extract_hitl_questions(session=None, review: dict = None) -> list:
    """提取当前 HITL 暂停的**全部**待确认问题（confirmation/output_review + 选项型 + 输入型，复数）。

    选项型优先（与旧 ``_extract_hitl_question`` 单题语义一致），输入型兜底；不再只取
    第一题。供 ``build_progress_broadcast`` 按序号列出全部问题、多题总结、
    ``get_hitl_context`` 工具返回完整上下文。

    confirmation/output_review（Agno ``requires_confirmation``/``requires_output_review``）
    在选项型/输入型提取之前优先识别，转成二选一选项题：
    - ``output_review_requests`` → text=message（空则"请审核执行结果"），options=批准/拒绝。
    - ``confirmation_requests`` → text=message；空则"请确认执行 {tool_name}？"，tool_name
      取项的 ``tool_name`` 字段，缺失时从 ``id`` 按 ``rsplit(':',1)[0]`` 反解（id 形如
      ``delete_file:0``），两者都无则"请确认执行？"。options=确认执行/拒绝执行。

    题序固定 output_review → confirmation → 选项型 → 输入型，与回填侧归类顺序一致。

    pause_key 判重（D4）：confirmation/output_review 是一次性布尔 resume 不留 schema 填充
    痕迹，入口检查当前 pause_key（= hitl_id）是否在 ``hitl_resumed_keys:{session_id}``
    集合中，命中返回 []。**仅 hitl_id 非空时启用**——hitl_id 空时 ``_resolve_pause_key``
    回退 content_hash 分支会调用本函数取问题文本，若判重命中返回 [] 会导致 pause_key
    漂移、与写入 set 的 key 对不上，故限定 hitl_id 非空避开循环依赖。

    Args:
        session: ``ChatSession``，从 ``last_activity.review`` 读取（向后兼容）。
        review: 传入合并后的 review dict（Redis 缓存 + last_activity.review）。

    Returns:
        有序问题列表，每项 ``{'text': str, 'options': list[str]}``：
        - 选项型：``text = question``，``options = [label, ...]``；
        - 输入型：``text = description or name``（参考 IM 卡片工具模块的 ``name：description``
          口径，``description`` 为空时仅用 ``name``），``options = []``。
        无待确认问题时返回 ``[]``。
    """
    _review_from_session = review is None
    if _review_from_session:
        last_activity = getattr(session, 'last_activity', None) or {}
        review = last_activity.get('review') or {}

    session_id = getattr(session, 'session_id', '') or ''

    # cache 合并 + pause_key 判重：hitl_pause_ctx:{session_id} 是权威主存（不被
    # /activity 覆盖），其 confirmation_requests/output_review_requests 由
    # RemoteAgentHITLRequest 事件体直接持久化（task 1.3），last_activity.review 可能滞后
    # 或缺这两字段。一次 cache.get 同时用于两件事：
    #   1) review 合并：仅在 review 来自 session（调用方未显式传 review）时合并 cache
    #      （与 _resolve_pause_key 同口径）；调用方显式传 review（已合并）时尊重之不重复合并。
    #   2) pause_key 判重（D4，仅 hitl_id 非空时启用）：pause_key 取 hitl_id
    #      （_resolve_pause_key 优先返回 hitl_id，不进 content_hash 分支），稳定不依赖问题文本，
    #      避开循环依赖。session_id 仅在传入 session 时可查 set；仅传 review（无 session）时
    #      跳过判重（防御性，不阻断提取）。
    hitl_ctx = {}
    if session_id:
        try:
            from django.core.cache import cache
            hitl_ctx = cache.get(f'hitl_pause_ctx:{session_id}') or {}
        except Exception:
            hitl_ctx = {}
        if hitl_ctx:
            if _review_from_session:
                merged_review = dict(review)
                merged_review.update({k: v for k, v in hitl_ctx.items() if v})
                review = merged_review
            # pause_key 判重：即使调用方显式传 review（已合并），hitl_id 仍以 cache 权威为准。
            merged_for_key = dict(review)
            merged_for_key.update({k: v for k, v in hitl_ctx.items() if v})
            hitl_id = (merged_for_key.get('hitl_id') or '').strip()
            if hitl_id and _pause_key_already_resumed(session_id, hitl_id):
                return []

    # D-answered：当前轮 step 已答完（answered=True 且全部 schema 已填答）→ 不再当待确认
    # 问题提取，返回 []。避免 review 残留（on_complete 不清 review）致新话题 @机器人 时
    # 旧答案被 LLM 再次 finalize_summary 回填。详见 _current_step_answered。
    # 注意：confirmation/output_review 无 schema 填充痕迹，此守卫对它们不触发（不拦截），
    # 由上方 pause_key 判重单独覆盖。
    if _current_step_answered(review):
        return []

    questions = []
    seen_text = set()

    def _opt_dict(opt) -> dict:
        """从单个 option 项构造 ``{'label', 'description'}``，description 截断 ~120 字。

        供群消息富文本展示 label + description（优化点3）；description 缺失时为空串。
        """
        if not isinstance(opt, dict):
            label = (str(opt) if opt is not None else '').strip()
            return {'label': label, 'description': ''}
        label = (opt.get('label') or '').strip()
        desc = (opt.get('description') or '').strip()
        if len(desc) > 120:
            desc = desc[:120] + '…'
        return {'label': label, 'description': desc}

    def _add_question(text: str, opts: list, qid: str = '', schema=None) -> None:
        text = (text or '').strip()
        if not text:
            return
        # confirmation/output_review 每项独立 id（与回填侧 _build_hitl_resume_body 逐项构造对齐），
        # 多同类同轮即使 message 同文也按 id 各成一道题；无 id 时回退文本去重（选项型/输入型）。
        key = qid or text
        if key in seen_text:
            return
        seen_text.add(key)
        q = {'text': text[:200], 'options': list(opts)}
        if qid:
            q['id'] = qid
        if schema is not None:
            # 内部引用：结尾统一转 answered 布尔后移除，不对外暴露 schema 对象
            q['_schema'] = schema
        questions.append(q)

    # 0a) output_review_requests：工具产出后审查，转 批准/拒绝 二选一。
    orr = review.get('output_review_requests') if isinstance(review, dict) else None
    if isinstance(orr, list):
        for item in orr:
            if not isinstance(item, dict):
                continue
            msg = (item.get('message') or item.get('prompt') or '').strip()
            if not msg:
                msg = '请审核执行结果'
            _add_question(msg, [
                {'label': '批准', 'description': ''},
                {'label': '拒绝', 'description': ''},
            ], qid=(item.get('id') or ''))

    # 0b) confirmation_requests：工具执行前确认，转 确认执行/拒绝执行 二选一。
    # message 空时兜底取 tool_name 字段 → 从 id 反解（rsplit(':',1)[0]）→ "请确认执行？"。
    cr = review.get('confirmation_requests') if isinstance(review, dict) else None
    if isinstance(cr, list):
        for item in cr:
            if not isinstance(item, dict):
                continue
            msg = (item.get('message') or item.get('prompt') or '').strip()
            if not msg:
                tool_name = (item.get('tool_name') or '').strip()
                if not tool_name:
                    raw_id = (item.get('id') or '').strip()
                    if ':' in raw_id:
                        tool_name = raw_id.rsplit(':', 1)[0]
                if tool_name:
                    msg = f'请确认执行 {tool_name}？'
                else:
                    msg = '请确认执行？'
            _add_question(msg, [
                {'label': '确认执行', 'description': ''},
                {'label': '拒绝执行', 'description': ''},
            ], qid=(item.get('id') or ''))

    # 1) 选项型：user_feedback_schema（各嵌套层），text=question/header，
    # options=[{'label','description'}, ...]（优化点3：保留 description 供富文本展示）
    for s in _collect_feedback_schemas(review):
        text = (s.get('question') or s.get('header') or '').strip()
        opts = []
        for opt in (s.get('options') or []):
            od = _opt_dict(opt)
            if od['label']:
                opts.append(od)
        # _collect_feedback_schemas 把 tool_args.questions[0].options 包成 {'options':[opt]}
        # （无 question 文本）——其问题文本在下方 step_requirements 遍历中补。
        if text:
            _add_question(text, opts, schema=s)

    # 1b) tool_args.questions 形态：question 文本 + options 同处（_collect_feedback_schemas
    # 仅取了 questions[0].options 丢了 question 文本且漏掉多题，这里遍历**当前轮** step
    # 的全部 questions 项补回，与旧 _extract_hitl_question 口径一致并支持多题）。
    # 只取当前轮 step（_current_step_requirement）：Agno loop 多轮暂停会追加历史 step，
    # 全量遍历会把 ABC+D+... 多轮旧题累加一起发。
    step = _current_step_requirement(review)
    for req in ([step] if step else []):
        if not isinstance(req, dict):
            continue
        for er in (req.get('executor_requirements') or []):
            if not isinstance(er, dict):
                continue
            te = er.get('tool_execution') or {}
            if isinstance(te, dict):
                ta_qs = (te.get('tool_args') or {}).get('questions') or []
                for q_item in ta_qs:
                    if not isinstance(q_item, dict):
                        continue
                    opts = []
                    for opt in (q_item.get('options') or []):
                        od = _opt_dict(opt)
                        if od['label']:
                            opts.append(od)
                    _add_question(q_item.get('question') or q_item.get('header') or '', opts,
                                  schema=q_item)

    # 2) 输入型：user_input_schema（各嵌套层），问题文本取 description 或 name
    for s in _collect_input_schemas(review):
        name = (s.get('name') or '').strip()
        desc = (s.get('description') or '').strip()
        _add_question(desc or name, [], schema=s)

    # 稳定题 id（moderator-skip-question spec，钉死口径）：confirmation/output_review 用
    # item id，其余（选项型/输入型）用题位 index（1-based 全题序）——轮内题集固定故题位
    # 稳定。id 是 mark_skipped/finalize 重组/跳过注册表的唯一标识，不以问题文本为键
    # （确认类同文本题常见）。answered：confirmation/output_review 无 schema 填充痕迹恒
    # False（整轮已答由入口 pause_key 判重兜底）；选项/输入型按对应 schema 填充态判定
    # （卡片/文字回填已答的题不再视为待答）。
    for i, q in enumerate(questions):
        if not (q.get('id') or ''):
            q['id'] = str(i + 1)
        q['answered'] = _question_answered(q.pop('_schema', None))

    return questions

def _resolve_pause_key(session) -> str:
    """计算当前 HITL 暂停的去重指纹。

    优先级：hitl_id > pause_run_id + content_hash > pause_run_id > ''
    - hitl_id：RemoteAgentHITLRequest 唯一标识（两种形态都可能无）。
    - pause_run_id + content_hash：run 级别 + 问题文本指纹，区分同一 run 的多次不同暂停。
      形态 A（WS）经 _extract_hitl_question 取 step_requirements 中的问题；
      形态 B（API /activity）无 step_requirements，回退 message/title。
    """
    import hashlib
    from django.core.cache import cache

    hitl_ctx = cache.get(f'hitl_pause_ctx:{session.session_id}') or {}
    review_la = (getattr(session, 'last_activity', None) or {}).get('review') or {}
    merged = dict(review_la)
    merged.update({k: v for k, v in hitl_ctx.items() if v})

    hitl_id = (merged.get('hitl_id') or '').strip()
    if hitl_id:
        return hitl_id

    pause_run_id = (merged.get('pause_run_id') or '').strip()
    if not pause_run_id:
        return ''

    # content 取**全部**待确认问题文本拼接（而非仅第一题）：Agno 同一 loop 步骤再次暂停
    # 时会把新问题追加到 step_requirements（如 ABC → ABCD），首题不变但整体已变。若只用
    # 第一题算 hash，多轮暂停的 pause_key 会退化为相同 → post_moderator_question 去重误跳
    # 过新轮次，群里重发旧题/不发新题。用全部问题文本（含数量）保证 ABC≠ABCD。
    questions = _extract_hitl_questions(review=merged)
    content = '\n'.join(q.get('text', '') for q in questions) if questions else (
        _extract_hitl_question(review=merged)
        or merged.get('message')
        or merged.get('title')
        or ''
    )
    if content:
        content_hash = hashlib.sha256(content.encode()).hexdigest()[:12]
        return f'{pause_run_id}:{content_hash}'
    return pause_run_id


# ── 后台驱动与答案组装 ────────────────────────────────────────────────────────
import asyncio
import copy
import logging
import threading

import requests
from channels.layers import get_channel_layer
from django.conf import settings

from agent.models import ChatSession
from agent.utils.agno import (
    _append_session_id, _build_headers, async_hitl_resume_and_reconnect,
    drive_sse_to_channel_group, stream_continue,
)

logger = logging.getLogger(__name__)

# 与 agent/consumers.py 中 HIL_GROUP_PREFIX 一致：detached 流产生的事件广播给同 session
# 的 web 端（如有连接）。没有 web 连接时事件被丢弃，不影响 Agno 端消费与 workflow 推进。
_HIL_GROUP_PREFIX = "multi_agent_hitl"

# 保持 detached continue/reconnect 线程引用，避免被 GC 回收。
_detached_continue_tasks: set = set()
_detached_lock = threading.Lock()


def _uid_matches_session_owner(uid: str, chat_session: ChatSession) -> bool:
    """uid（完整邮箱或历史前缀形态）是否就是会话属主本人（鉴权比对集的单一实现）。"""
    if not uid:
        return False
    uid_l = uid.strip().lower()
    if not uid_l:
        return False
    user = getattr(chat_session, 'user', None)
    if user is None:
        return False
    email = (getattr(user, 'email', '') or '').strip().lower()
    username = (getattr(user, 'username', '') or '').strip().lower()
    email_prefix = email.split('@', 1)[0] if email else ''
    user_identities = {x for x in (email, email_prefix, username) if x}
    return bool(user_identities & {uid_l, uid_l.split('@', 1)[0]})

def _user_authorized_for_session(uid: str, chat_session: ChatSession) -> bool:
    """轻量鉴权：IM uid 需对应 ChatSession.user 或 admin。

    特殊规则：scope=project 的会话对所有人开放操作权限（项目级卡片任何人可回复）。

    实测 IM 卡片回调推过来的 ``eventData.uid`` 形如完整邮箱
    ``xx@example.com``（authType=SIGN 时）。也兼容历史可能的
    邮箱前缀 ``xx`` 形式。同时把 ChatSession.user 的 email/前缀/username
    都纳入比对集合，三种身份任一吻合即通过。
    """
    # scope=project 的会话放行所有人
    if getattr(chat_session, 'scope', None) == 'project':
        return True

    if not uid:
        return False
    uid_l = uid.strip().lower()
    if not uid_l:
        return False
    uid_prefix = uid_l.split('@', 1)[0]

    admin_user = (getattr(settings, 'ADMIN_USER', '') or '').strip().lower()
    if admin_user and (uid_l == admin_user or uid_prefix == admin_user):
        return True

    return _uid_matches_session_owner(uid, chat_session)

def _resolve_default_agno_endpoint() -> tuple[str, str]:
    """IM 卡片 HITL/Workflow Pause 仅由编排路径产生，所以 base_url + workflow_id 直接走默认配置。"""
    return settings.AGNO_BASE_URL.rstrip('/'), settings.AGNO_WORKFLOW_ID


async def _drive_continue_async(base_url: str, workflow_id: str, run_id: str,
                                session_id: str, user_id: str,
                                step_requirements: list,
                                session_state: dict) -> None:
    """后台异步：消费 continue SSE 流；通过 channel group 广播给 web 端。"""
    channel_layer = get_channel_layer()
    group_name = f"{_HIL_GROUP_PREFIX}_{session_id}"

    await drive_sse_to_channel_group(
        stream_continue(
            base_url=base_url,
            workflow_id=workflow_id,
            run_id=run_id,
            session_id=session_id,
            user_id=user_id,
            step_requirements=step_requirements,
            session_state=session_state,
            log_tag="im-card-continue",
        ),
        channel_layer=channel_layer,
        group_name=group_name,
        session_id=session_id,
        log_tag="im-card-continue",
    )

def _spawn_detached_continue(base_url: str, workflow_id: str, run_id: str,
                             session_id: str, user_id: str,
                             step_requirements: list,
                             session_state: dict) -> None:
    """启动后台线程跑 ``_drive_continue_async``。

    callback 视图是同步进程，没有运行的 event loop；为了不阻塞 callback 返回，
    新开一个守护线程，在线程内自建 loop 跑 SSE 流。线程退出时 loop 自动关闭。
    """
    def _runner() -> None:
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(_drive_continue_async(
                base_url=base_url,
                workflow_id=workflow_id,
                run_id=run_id,
                session_id=session_id,
                user_id=user_id,
                step_requirements=step_requirements,
                session_state=session_state,
            ))
        finally:
            try:
                loop.close()
            except Exception:
                pass
            with _detached_lock:
                _detached_continue_tasks.discard(thread)

    thread = threading.Thread(
        target=_runner,
        name=f"im-continue-{session_id[:8]}-{run_id[:8]}",
        daemon=True,
    )
    with _detached_lock:
        _detached_continue_tasks.add(thread)
    thread.start()
    logger.info("[im_card] continue 后台 task 已启动 session_id=%s run_id=%s thread=%s",
                session_id, run_id, thread.name)

async def _drive_hitl_reconnect_async(session_id: str, hitl_id: str,
                                       user_inputs, user_selections,
                                       confirmations=None,
                                       output_reviews=None,
                                       user_id: str = None,
                                       pause=None,
                                       on_pause_result=None) -> None:
    """后台异步：hitl_resume POST + SSE reconnect；事件广播给 web 端 group。

    ``pause``（任务 3.4/3.5）：超时自动 resume 已领取的 canonical 暂停。传入时把
    本次 POST 的权威结果写回同一 submission（accepted/duplicate/rejected/unknown），
    使「已领取但消费受阻」有留证，且迟到结果不改写首次受理。

    ``on_pause_result``：核心不认识的暂停对象的回写钩子（E2 的 record 职责）。
    由调用方传入 ``async def hook(pause, *, response_json=None, exc=None)``；
    未传时只跳过回写，不影响 POST / 广播。
    """
    channel_layer = get_channel_layer()
    group_name = f"{_HIL_GROUP_PREFIX}_{session_id}"
    log_tag = f"im-hitl-reconnect-{session_id[:8]}"

    try:
        _response_json, sse_iter = await async_hitl_resume_and_reconnect(
            session_id=session_id,
            hitl_id=hitl_id,
            user_inputs=user_inputs,
            user_selections=user_selections,
            confirmations=confirmations,
            output_reviews=output_reviews,
            user_id=user_id,
        )
    except Exception as exc:
        if pause is not None and on_pause_result is not None:
            await on_pause_result(pause, exc=exc)
        logger.error("[im_card] %s hitl_resume POST 失败: %s", log_tag, exc, exc_info=True)
        return
    if pause is not None and on_pause_result is not None:
        await on_pause_result(pause, response_json=_response_json)

    # 群通知已移入 _handle_hitl_resume_action 同步发送，不再依赖后台线程的 _on_first_progress
    await drive_sse_to_channel_group(
        sse_iter, channel_layer, group_name, log_tag=log_tag, session_id=session_id,
        broadcast=False)

def _spawn_detached_hitl_reconnect(session_id: str, hitl_id: str,
                                    user_inputs, user_selections,
                                    confirmations=None,
                                    output_reviews=None,
                                    user_id: str = None,
                                    pause=None,
                                    on_pause_result=None) -> None:
    """启动后台线程做 hitl_resume POST + SSE reconnect 并广播到 channel group。"""
    def _runner() -> None:
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(_drive_hitl_reconnect_async(
                session_id, hitl_id, user_inputs, user_selections,
                confirmations=confirmations,
                output_reviews=output_reviews,
                user_id=user_id,
                pause=pause,
                on_pause_result=on_pause_result))
        finally:
            try:
                loop.close()
            except Exception:
                pass
            with _detached_lock:
                _detached_continue_tasks.discard(thread)

    thread = threading.Thread(
        target=_runner,
        name=f"im-hitl-reconnect-{session_id[:8]}",
        daemon=True,
    )
    with _detached_lock:
        _detached_continue_tasks.add(thread)
    thread.start()
    logger.info("[im_card] hitl reconnect 后台 task 已启动 session_id=%s", session_id)

def _resolve_chat_session(session_id: str):
    """同步查询 ChatSession，若不存在返回 None。"""
    if not session_id:
        return None
    try:
        return ChatSession.objects.filter(session_id=session_id).first()
    except Exception as exc:
        logger.error("[im_card] 查询 ChatSession 失败 session_id=%s err=%s",
                     session_id, exc)
        return None

def _build_user_inputs(input_field_name: str, user_input: str):
    """把 user_input 折成 [{name, value}] 数组（与 agno 字段约定一致）。"""
    name = (input_field_name or '').strip()
    value = (user_input or '').strip()
    if not value:
        return None
    return [{'name': name, 'value': value}] if name else [{'value': value}]

def _build_user_selections(selected_value: str):
    """把 selected_value 折成 [{value}]。"""
    val = (selected_value or '').strip()
    if not val:
        return None
    return [{'value': val}]

def _parse_param_user_inputs(param: dict):
    """解析卡片 sendData 的 ``user_inputs`` 字段为 list[{name, value}]。

    IM 卡片新版（多输入框）会传 ``[{name, value}, ...]``；旧版卡片不传该字段
    或传非列表，本函数都返回 ``None`` 不影响单字段路径。空列表 / 全空值 → None。
    """
    raw = (param or {}).get('user_inputs')
    if not isinstance(raw, list) or not raw:
        return None
    cleaned = []
    for it in raw:
        if not isinstance(it, dict):
            continue
        n = str(it.get('name') or '').strip()
        v = str(it.get('value') or '').strip()
        if n and v:
            cleaned.append({'name': n, 'value': v})
    return cleaned or None

def _build_user_inputs_from_schema(schema_list, *, user_input: str,
                                   input_field_name: str,
                                   user_inputs: list = None):
    """根据 last_activity.review.user_input_schema 原结构，写回用户文本。

    优先级：
      1. 多字段 ``user_inputs=[{name, value}]``：按 name 一一匹配填回（IM 卡片新版）；
         schema 里有 name 但 user_inputs 没给值的字段保持原 value（通常为 None，由 agno
         端校验提示）。
      2. 单字段 ``user_input``：按 ``input_field_name`` 匹配，匹配不到落到第一个 item
         （向后兼容老 IM 客户端、单输入框场景）。

    schema 为空或两个来源都没有有效输入时返回 None。
    """
    # 归一化多字段：过滤空值与无名项
    multi = {}
    if isinstance(user_inputs, list):
        for it in user_inputs:
            if not isinstance(it, dict):
                continue
            n = str(it.get('name') or '').strip()
            v = str(it.get('value') or '').strip()
            if n and v:
                multi[n] = v

    text = (user_input or '').strip()
    if not multi and not text:
        return None
    if not isinstance(schema_list, list) or not schema_list:
        return None
    cloned = copy.deepcopy(schema_list)

    if multi:
        # 多字段路径：遍历 schema，命中 name 或 id 就写 value
        for item in cloned:
            if not isinstance(item, dict):
                continue
            n = str(item.get('name') or '').strip()
            if not n:
                n = str(item.get('id') or '').strip()
            if n and n in multi:
                item['value'] = multi[n]
    else:
        # 单字段路径
        fname = (input_field_name or '').strip()
        target = None
        if fname:
            for item in cloned:
                if not isinstance(item, dict):
                    continue
                item_name = str(item.get('name') or '').strip() or str(item.get('id') or '').strip()
                if item_name == fname:
                    target = item
                    break
        if target is None:
            for item in cloned:
                if isinstance(item, dict):
                    target = item
                    break
        if target is None:
            return None
        target['value'] = text

    # 只回带 dict 元素（agno schema 要求 list[dict]，过滤掉异常占位符）
    return [it for it in cloned if isinstance(it, dict)]

def _build_user_selections_from_schema(schema_list, *, selected_value: str,
                                       selected_values: list = None,
                                       multi_selections: list = None):
    """根据 last_activity.review.user_feedback_schema 原结构，写回用户选项。

    优先级：
      1. ``multi_selections``（多题）：list[{values: [str]}]，按顺序对应 schema_list
         中每道题，每项的 values 写入对应 schema item。
      2. ``selected_values``（单题多选）：只写 schema_list[0]。
      3. ``selected_value``（单题单选）：只写 schema_list[0]。

    schema 为空 / 无有效输入 → None。
    """
    if not isinstance(schema_list, list) or not schema_list:
        return None

    def _fill_item(item: dict, vals: list[str]):
        item['selected_options'] = vals
        for opt in (item.get('options') or []):
            if isinstance(opt, dict):
                # 身份键须与渲染端 _resolve_review2_questions 同一口径（均用原值不截断）：
                # label 非空 → label；label 空 → description。否则 key 不等、回填漏命中。
                key = str(opt.get('label') or '') or str(opt.get('description') or '')
                opt['selected'] = (key in vals)

    # ── 多题路径 ──
    if isinstance(multi_selections, list) and multi_selections:
        cloned = copy.deepcopy(schema_list)
        any_filled = False
        for idx, sel in enumerate(multi_selections):
            if idx >= len(cloned):
                break
            item = cloned[idx]
            if not isinstance(item, dict) or not isinstance(sel, dict):
                continue
            vals = [str(v).strip() for v in (sel.get('values') or []) if str(v).strip()]
            if vals:
                _fill_item(item, vals)
                any_filled = True
        if not any_filled:
            return None
        return [it for it in cloned if isinstance(it, dict)]

    # ── 单题路径（向后兼容） ──
    vals = []
    if isinstance(selected_values, list):
        vals = [str(v).strip() for v in selected_values if str(v).strip()]
    if not vals:
        val = (selected_value or '').strip()
        if val:
            vals = [val]
    if not vals:
        return None
    cloned = copy.deepcopy(schema_list)
    first = cloned[0] if isinstance(cloned[0], dict) else None
    if first is None:
        return None
    _fill_item(first, vals)
    return [it for it in cloned if isinstance(it, dict)]

def _latest_step_req(pool: list) -> dict:
    """从非空 step_requirement 列表中取「最新」一条。

    与 IM 卡片工具模块的 ``_pick_latest_step_requirement`` 同口径：按
    ``executor_requirements[*].created_at`` 最大 ISO 时间戳排序取最新；时间戳
    全缺时回退到列表末尾（agno 按追加顺序写入）。
    """
    if len(pool) == 1:
        return pool[0]
    with_ts = [(r, _step_req_latest_ts(r)) for r in pool]
    if any(ts for _, ts in with_ts):
        with_ts.sort(key=lambda item: item[1])  # 字典序 = ISO 时间序（升序）
        return with_ts[-1][0]
    return pool[-1]

def _pick_step_requirement_for_run(step_requirements: list, run_id: str,
                                   step_id: str = '') -> dict | None:
    """从 last_activity.review.step_requirements 中挑出本次 callback 对应的那条。

    匹配优先级：
      1. (run_id + step_id) 同时匹配 → 精确命中：
         a. **唯一命中** → 该条（用户在哪张卡片上点的就回哪张，step_id 唯一时
            无歧义，即便 list 中存在更新的同 run 项也以此为准）；
         b. **多条命中**（``loop_execute`` 跨轮复用同一 ``step_id``，Q1/Q2 共享
            step_id）→ 取「最新」一条，与渲染侧 ``_pick_latest_step_requirement``
            同口径——卡片就是按最新（待答）那条渲染的，回填也须落到该条。否则
            用户答 Q2 会被 ``_fill_step_requirement_with_answer`` 填进已答的 Q1
            槽位（覆盖 Q1 答案）、Q2 永远 ``answered=null``（实测坐实）。
      2. 仅 run_id 匹配（未传 step_id 或 step_id 未命中）→ 取「最新」一条。
      3. 都没匹配上 → ``None``（调用方决定是否回退或报错）。

    设计动机：发卡侧（IM 卡片工具模块的 ``_pick_latest_step_requirement``）与回调侧
    都按同一规则挑最新一条，避免「发卡片用 step[0]、回调用 step[最新]」的错位
    （见 ``_step_req_latest_ts`` docstring 所述意图）。原实现「精确匹配立刻 return
    第一条」在 step_id 唯一的前提下等价于取最新，但 loop_execute 复用 step_id 后
    该前提失效，多条命中时须显式取最新，否则会把新问题的答案填回旧（已答）槽位。
    """
    if not step_requirements or not isinstance(step_requirements, list):
        return None
    rid = (run_id or '').strip()
    sid = (step_id or '').strip()
    run_matches = []     # run_id 匹配（step_id 未参与或未命中）
    exact_matches = []   # (run_id + step_id) 同时匹配
    for req in step_requirements:
        if not isinstance(req, dict):
            continue
        req_run_id = str(req.get('run_id') or '').strip()
        if rid and req_run_id and req_run_id != rid:
            continue
        if sid and str(req.get('step_id') or '').strip() == sid:
            exact_matches.append(req)
            continue
        run_matches.append(req)

    # (run_id + step_id) 精确匹配
    if exact_matches:
        if len(exact_matches) == 1:
            return exact_matches[0]
        # 多条命中：loop_execute 复用 step_id → 取最新，与渲染侧同口径
        return _latest_step_req(exact_matches)

    # 仅 run_id 匹配 → 取最新
    if not run_matches:
        return None
    return _latest_step_req(run_matches)

def _fill_step_requirement_with_answer(step_req: dict, *,
                                       selected_value: str,
                                       selected_values: list = None,
                                       multi_selections: list = None,
                                       user_input: str,
                                       input_field_name: str,
                                       user_inputs: list = None,
                                       distribute_all: bool = False) -> None:
    """把 IM 卡片上用户的回答原地填回 step_req 的嵌套结构。

    回写规则（综合 web 端 ``templates/test_chat_ws.html#submitHILResponse``
    与 agno ``StepExecutorPaused`` 事件中已答样本的形态）。

    单个 executor_requirement 的三处槽位同步写（顶层 ``user_feedback_schema``、
    ``tool_execution.user_feedback_schema``、``tool_execution.tool_args.questions[].options[].selected``）：
      - 选项题：``selected_options = [values]``，``options[].selected`` 按 label 匹配置位（其余 False）。
      - 输入题：顶层 ``user_input_schema[i].value`` 与 ``tool_execution.user_input_schema[i].value``
        同步写值；优先 ``user_inputs``（多字段 [{name, value}]）按 name 匹配，回退
        ``user_input`` + ``input_field_name`` 单字段。``tool_args.user_input_fields`` 不带 value，不写。
      - ``tool_execution.answered = True``。

    **分发（多 er 形态修复）**：
      - **wizard 多题路径**（``multi_selections`` 非空）：遍历 ``executor_requirements`` 全部
        **未答** er（``_er_is_answered`` 跳过已答——多轮 loop_execute 的 stale 轮次是**外层**
        step_requirements 条目，已被调用方 ``_pick_step_requirement_for_run`` 排除），把
        ``multi_selections`` 按 er 的 ``user_feedback_schema`` 数量 offset 切片分布到各 er
        （与 ``_extract_p2_wizard_schemas`` 的合并顺序同口径——都按 executor_requirements 原序、
        都跳过已答——故 ``multi_selections[k]`` 精确落到第 k 个选择 schema 所在 er）；
        ``multi_user_inputs`` 按 name 跨 er 幂等匹配，无需 offset；每 er 仅在实际写入时
        置 ``answered=True``。agno 一次暂停里每个 tool call 产生一条独立 er（如
        ``ask_user`` + ``get_user_input`` = 2 条），只填 ``[-1]`` 会丢前序题。
      - **legacy 单题路径**（无 ``multi_selections`` 且未传 ``distribute_all``）：只填
        ``executor_requirements[-1]``、无条件置 ``answered=True``，逐字节同历史（覆盖非
        wizard 单卡 / 超时自动作答路径）。
      - **``distribute_all=True``**（agent/tasks.py 超时自动作答 B 分支）：无
        ``multi_selections`` 的 input-only 多 er 场景也遍历全部未答 er 分发——input 按
        name 跨 er 幂等匹配填入，不再只填 ``[-1]`` 丢前序题。

    入参 ``step_req`` 会被原地修改，调用方应先 deep-copy。
    """
    selected = (selected_value or '').strip()
    text = (user_input or '').strip()
    field_name = (input_field_name or '').strip()

    # 归一化多选值（单题路径）
    sel_list = []
    if not multi_selections:
        if isinstance(selected_values, list):
            sel_list = [str(v).strip() for v in selected_values if str(v).strip()]
        if not sel_list and selected:
            sel_list = [selected]

    # 归一化多字段输入为 {name: value} dict；过滤空值与无名项
    multi_inputs = {}
    if isinstance(user_inputs, list):
        for it in user_inputs:
            if not isinstance(it, dict):
                continue
            n = str(it.get('name') or '').strip()
            v = str(it.get('value') or '').strip()
            if n and v:
                multi_inputs[n] = v

    executor_reqs = step_req.get('executor_requirements') or []
    if not isinstance(executor_reqs, list) or not executor_reqs:
        return

    def _fill_fb_item(item: dict, vals: list[str]):
        item['selected_options'] = vals
        for opt in (item.get('options') or []):
            if isinstance(opt, dict):
                opt['selected'] = (str(opt.get('label') or '') in vals)

    def _fill_one_er(er, sel_slice, sel_list_local):
        """把回答回填到单个 executor_requirement 的 selection/input 三处槽位。

        ``sel_slice`` = 本 er 对应的 ``multi_selections`` 子段（调用方按 feedback schema
        数量 offset 切片，多题路径）；``sel_list_local`` = legacy 单选值（仅 legacy 路径
        非空）；``multi_inputs``/``text``/``field_name`` 取自闭包。返回是否实际写入
        （``filled_any``）——``answered`` 由调用方按路径差异控制（legacy 无条件、多题条件）。
        """
        if not isinstance(er, dict):
            return False
        tool_exec = er.get('tool_execution') if isinstance(er.get('tool_execution'), dict) else None
        filled_any = False

        # ── 1) user_feedback_schema：选项题 ──────────────────────────────
        has_selections = bool(sel_list_local) or bool(sel_slice)
        if has_selections:
            feedback_lists = []
            top_fb = er.get('user_feedback_schema')
            if isinstance(top_fb, list) and top_fb:
                feedback_lists.append(top_fb)
            if tool_exec is not None:
                inner_fb = tool_exec.get('user_feedback_schema')
                if isinstance(inner_fb, list) and inner_fb:
                    feedback_lists.append(inner_fb)

            if sel_slice:
                # 多题路径：按 index 逐题写入
                for fb_list in feedback_lists:
                    for idx, sel in enumerate(sel_slice):
                        if idx >= len(fb_list):
                            break
                        item = fb_list[idx]
                        if not isinstance(item, dict) or not isinstance(sel, dict):
                            continue
                        vals = [str(v).strip() for v in (sel.get('values') or []) if str(v).strip()]
                        if vals:
                            _fill_fb_item(item, vals)
                            filled_any = True
            else:
                for fb_list in feedback_lists:
                    first = fb_list[0]
                    if not isinstance(first, dict):
                        continue
                    _fill_fb_item(first, sel_list_local)
                    filled_any = True

            # 1.1) tool_execution.tool_args.questions[*].options[].selected
            # 与 agno StepExecutorPaused 事件中已答样本对齐——agno 在两处
            # （user_feedback_schema 与 tool_args.questions）都同步标了 selected，
            # 这里把 tool_args.questions 这第三处槽位一并补上，避免下游校验
            # 路径分歧导致失败。注意 tool_args.questions 没有 selected_options
            # 字段，只有 options[].selected。
            if tool_exec is not None:
                tool_args = tool_exec.get('tool_args')
                if isinstance(tool_args, dict):
                    questions = tool_args.get('questions')
                    if isinstance(questions, list) and questions:
                        if sel_slice:
                            for idx, sel in enumerate(sel_slice):
                                if idx >= len(questions):
                                    break
                                q = questions[idx]
                                if not isinstance(q, dict) or not isinstance(sel, dict):
                                    continue
                                vals = [str(v).strip() for v in (sel.get('values') or []) if str(v).strip()]
                                if vals:
                                    for opt in (q.get('options') or []):
                                        if isinstance(opt, dict):
                                            opt['selected'] = (str(opt.get('label') or '') in vals)
                                            filled_any = True
                        elif isinstance(questions[0], dict):
                            q_opts = questions[0].get('options') or []
                            for opt in q_opts:
                                if isinstance(opt, dict):
                                    opt['selected'] = (
                                        str(opt.get('label') or '') in sel_list_local)
                            if q_opts:
                                filled_any = True

        # ── 2) user_input_schema：自由文本 ──────────────────────────────
        # 多字段优先：multi_inputs 非空时，按 name 匹配批量写入；
        # 老路径（单字段）作为回退，保证未升级的卡片仍能提交。
        if multi_inputs or text:
            input_lists = []
            top_in = er.get('user_input_schema')
            if isinstance(top_in, list) and top_in:
                input_lists.append(top_in)
            if tool_exec is not None:
                inner_in = tool_exec.get('user_input_schema')
                if isinstance(inner_in, list) and inner_in:
                    input_lists.append(inner_in)
            for in_list in input_lists:
                if multi_inputs:
                    # 多字段：按 name 匹配填入；schema 里不存在的 name 直接丢弃
                    # （避免污染 schema，agno 端会按原 schema 校验）。
                    for item in in_list:
                        if not isinstance(item, dict):
                            continue
                        n = str(item.get('name') or '').strip()
                        if n and n in multi_inputs:
                            item['value'] = multi_inputs[n]
                            filled_any = True
                elif text:
                    # 单字段：保留旧的「按 field_name 匹配，匹配不到落第一项」语义
                    target = None
                    if field_name:
                        for item in in_list:
                            if isinstance(item, dict) and \
                                    str(item.get('name') or '').strip() == field_name:
                                target = item
                                break
                    if target is None and in_list and isinstance(in_list[0], dict):
                        target = in_list[0]
                    if isinstance(target, dict):
                        target['value'] = text
                        filled_any = True

        return filled_any

    # ── 分发：wizard 多题路径 vs legacy 单题路径 ──────────────────────────
    # distribute_all：B 分支超时自动作答（agent/tasks.py hitl_auto_resume）传 True——
    # input-only 多 er 场景（无 multi_selections）也遍历全部未答 er 分发（selection
    # 分发仍需 multi_selections 非空，input 按 name 跨 er 幂等匹配不受影响）。
    if (isinstance(multi_selections, list) and multi_selections) or distribute_all:
        # wizard 多题路径：把 multi_selections 按 er 的 user_feedback_schema 数量 offset
        # 切片分布到所有未答 er（与 _extract_p2_wizard_schemas 的合并顺序同口径——都按
        # executor_requirements 原序、都跳过已答——故 multi_selections[k] 精确落到第 k 个
        # 选择 schema 所在 er）；multi_user_inputs 按 name 跨 er 幂等匹配，无需 offset。
        # stale 轮次已被调用方 _pick_step_requirement_for_run 在外层排除。agno 每个 tool
        # call 一条独立 er（ask_user+get_user_input=2 条），只填 [-1] 会丢前序题。
        pending = [er for er in executor_reqs
                   if isinstance(er, dict) and not _er_is_answered(er)]
        if not pending:
            # 防御：无未答 er 时回退 er[-1]，保留既有兜底语义
            pending = [executor_reqs[-1]] if isinstance(executor_reqs[-1], dict) else []
        sel_offset = 0
        for er in pending:
            top_fb = er.get('user_feedback_schema')
            n_fb = len(top_fb) if isinstance(top_fb, list) else 0
            sel_slice = (
                multi_selections[sel_offset:sel_offset + n_fb]
                if isinstance(multi_selections, list) else [])
            filled_any = _fill_one_er(er, sel_slice, [])
            te = er.get('tool_execution')
            if filled_any and isinstance(te, dict):
                te['answered'] = True
            sel_offset += n_fb
    else:
        # legacy 单题路径：只填 er[-1]、无条件置 answered=True，逐字节同历史，零回归
        er = executor_reqs[-1]
        if isinstance(er, dict):
            _fill_one_er(er, [], sel_list)
            te = er.get('tool_execution')
            if isinstance(te, dict):
                te['answered'] = True

def _build_b_branch_filled_step_reqs(ctx_step_reqs, run_id,
                                     multi_selections, multi_user_inputs):
    """B 分支 wizard 答案 → step_requirements 转换器。

    从 ctx 快照存的原始 ``step_requirements`` 深拷贝，按题序填回三处槽位
    （参照 ``_fill_step_requirement_with_answer``）：遍历全部未答 ``executor_requirements``，
    各 er 的 ``user_feedback_schema[].selected_options`` + ``tool_args.questions[].options[].selected``。
    Phase 0 预检用的是「单 er 多 schema」形态，漏了 agno 真实的
    「多 er 每个 tool call 一条」形态（ask_user+get_user_input=2 er）——``_fill_step_requirement_with_answer``
    现已分发到全部未答 er（offset 切片 multi_selections + name 匹配 multi_user_inputs），
    本转换器=薄适配层（wizard 归一化 ``{index:{values|inputs}}`` → ``multi_selections``/
    ``multi_user_inputs`` list 按序传入），不必新建多题版，防 422 风险消除。

    同时产 ``multi_selections`` + ``multi_user_inputs``（按 ``_collect_wizard_questions``
    的 ``kind`` 分流，由调用方 ``_finalize_wizard_resume`` 已归类）一并传入
    ``_fill_step_requirement_with_answer``，防混合 selection+input 题丢 input 答案。

    Returns: 填回后的 ``step_requirements`` list（整体透传 Agno continue），或 ``None``
    （ctx 快照无 step_requirements，B 分支启动时 SHALL 存了，此处兜底）。
    """
    if not isinstance(ctx_step_reqs, list) or not ctx_step_reqs:
        return None
    filled = copy.deepcopy(ctx_step_reqs)
    # 取 run_id 匹配的 step（与 _handle_continue_workflow_action 同口径），fallback 最新
    matched = _pick_step_requirement_for_run(filled, run_id, '')
    target_idx = next((i for i, r in enumerate(filled) if r is matched), None)
    if target_idx is None:
        target_idx = len(filled) - 1
    _fill_step_requirement_with_answer(
        filled[target_idx],
        selected_value='', selected_values=[],
        multi_selections=(multi_selections or None),
        user_input='', input_field_name='',
        user_inputs=(multi_user_inputs or None),
    )
    return filled

def _preflight_run_alive(run_id, base_url, workflow_id, user_id, session_id):
    """Pre-flight GET 验 Agno run 存活。

    HITL 暂停后若长时间未 resume，Agno run 可能已 idle timeout/GC，此时 continue 会 404。
    同步检查可在卡片锁定前返回明确错误，避免「已提交」却后台静默失败。传 user_id
    （run owner）让 Agno 按 (run_id, user_id) 联合查找，与 continue 端点口径一致。

    Returns: ``True``=存活可 resume（含超时/异常的「不阻断」分支）；``False``=run 已不存在（404）。
    timeout 取 2s：此 GET 跑在 IM 卡片回调同步请求线程内，过长阻塞回调返回；
    Agno run 存活检查是轻量 GET，2s 足够区分「run 不存在」与「网络抖动」。超时走「不阻断」。
    """
    try:
        check_url = _append_session_id(
            f"{base_url}/workflows/{workflow_id}/runs/{run_id}", session_id)
        check_params = {"session_id": session_id}
        if user_id:
            check_params["user_id"] = user_id
        check_resp = requests.get(
            check_url, timeout=2.0, params=check_params, headers=_build_headers())
        if check_resp.status_code == 404:
            logger.warning(
                "[im_card] pre-flight run 已不存在（404）session=%s run_id=%s user_id=%s",
                session_id, run_id, user_id)
            return False
    except Exception as exc:
        logger.warning(
            "[im_card] pre-check 失败（不阻断）session=%s run_id=%s err=%s",
            session_id, run_id, exc)
    return True

def _rebuild_review2_answers(answers):
    """hitl_review2 卡内一次性提交的 ``answers[]`` → Web 同形四类中间结构（纯函数）。

    为何重建：新卡用单卡多 Tab 承载一次暂停的全部问题，提交时打包 ``answers[]``；这里按
    kind 聚合回与 web 端 ``task-hitl-panel`` 一致的四类结构，喂既有恢复链路，**零新 action、
    零恢复分叉**（决策 4 / FR-013/FR-014）。``multi_other`` 的 ``__other__`` 哨兵在此剔除、
    push ``other_text``（对照前端 ``getSelectedLabels``；空文本做服务端二次防御性丢弃）。

    返回 ``(multi_selections, multi_user_inputs, confirmations, output_reviews)``：
      - ``multi_selections``：``[{values:[label]}]``，按选择题出现顺序（= user_feedback_schema
        序，由 ``_resolve_review2_questions`` 保证），供 ``_build_user_selections_from_schema``
        位置对齐；
      - ``multi_user_inputs``：``[{name, value}]``；
      - ``confirmations``：``[{id, confirmed, note?}]``；
      - ``output_reviews``：``[{id, approved}]``。
    """
    multi_selections = []
    multi_user_inputs = []
    confirmations = []
    output_reviews = []
    for ans in (answers or []):
        if not isinstance(ans, dict):
            continue
        kind = str(ans.get('kind') or '').strip()
        if kind in ('single', 'multi', 'multi_other'):
            values = [str(v) for v in (ans.get('selected') or []) if str(v).strip()]
            if '__other__' in values:
                values = [v for v in values if v != '__other__']
                other_text = str(ans.get('other_text') or '').strip()
                if other_text:
                    values.append(other_text)
            multi_selections.append({'values': values})
        elif kind == 'fill':
            fields = ans.get('fields') or []
            # 新卡 fields 为数组 [{name, value}]（IM schema 不支持动态键 object）；
            # 兼容早期 dict {name: value} 形态。
            if isinstance(fields, dict):
                items = fields.items()
            elif isinstance(fields, list):
                items = [((f or {}).get('name'), (f or {}).get('value')) for f in fields]
            else:
                items = []
            for name, value in items:
                n = str(name or '').strip()
                if n:
                    multi_user_inputs.append({'name': n, 'value': str(value or '')})
        elif kind == 'tool_confirm':
            confirmations.append({
                'id': str(ans.get('confirm_id') or ''),
                'confirmed': bool(ans.get('confirmed', False)),
                'note': (str(ans.get('note') or '').strip() or None),
            })
        elif kind == 'output_review':
            cid = str(ans.get('confirm_id') or '')
            if cid:
                output_reviews.append({
                    'id': cid,
                    'approved': bool(ans.get('approved', False)),
                })
    return multi_selections, multi_user_inputs, confirmations, output_reviews

def _step_req_latest_ts(step_req: dict) -> str:
    """返回 step_req 内最新 ``executor_requirements[*].created_at``（ISO 字符串）。

    顶层 step_req 不带 ``created_at``，时间戳挂在
    ``executor_requirements[*].created_at``（ISO8601 字符串），取其最大值。
    取不到则返回 ``''``，调用方会回退到列表顺序。
    与原 IM 卡片回调中的同名函数语义一致——发卡 / 回调两端
    都按同一规则挑最新一条，避免「发卡片用 step[0]、回调用 step[最新]」的错位。
    """
    if not isinstance(step_req, dict):
        return ''
    er_list = step_req.get('executor_requirements') or []
    if not isinstance(er_list, list):
        return ''
    ts_values = [
        er.get('created_at') for er in er_list
        if isinstance(er, dict) and isinstance(er.get('created_at'), str)
        and er.get('created_at')
    ]
    return max(ts_values) if ts_values else ''



def _pick_latest_step_requirement(step_reqs: list) -> dict:
    """从 step_requirements 列表中挑出「最新」一条用于卡片渲染。

    排序规则：
      1. 按 ``executor_requirements[*].created_at`` 最大 ISO 时间戳排序，取最新；
      2. 时间戳全缺时回退到列表末尾（agno 按追加顺序写入）；
      3. 列表为空 / 非 list → 返回 ``{}``，调用方可安全取属性。
    """
    if not isinstance(step_reqs, list) or not step_reqs:
        return {}
    candidates = [r for r in step_reqs if isinstance(r, dict)]
    if not candidates:
        return {}
    if len(candidates) == 1:
        return candidates[0]
    with_ts = [(r, _step_req_latest_ts(r)) for r in candidates]
    if any(ts for _, ts in with_ts):
        with_ts.sort(key=lambda item: item[1])  # ISO 字符串字典序 = 时间序
        return with_ts[-1][0]
    return candidates[-1]


# ── HITL 作答双端同步（020-hitl-card-answer-sync）──────────────────────────────
#

def _er_is_answered(er: dict) -> bool:
    """单个 executor_requirement 是否已答。

    双检：``er.tool_execution.answered is True``（wizard 路径 tool_execution 嵌套形态）
    或顶层 ``er.answered is True``（部分 Agno 事件形态）。部分作答（selected_options/value
    有值但 answered 未置 True）仍算未答，与 bots.lifecycle._step_has_answered_schema 口径一致。
    """
    if not isinstance(er, dict):
        return False
    te = er.get('tool_execution')
    if isinstance(te, dict) and te.get('answered') is True:
        return True
    if er.get('answered') is True:
        return True
    return False
