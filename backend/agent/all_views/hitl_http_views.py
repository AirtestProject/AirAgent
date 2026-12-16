"""通用 HTTP HITL 作答入口（核心）。

`POST /api/hitl/callback` 的**双形态**实现：

- 完整形态（IM 已注册 E8）：完成 Token 认证、会话解析授权与 ``selections``
  规范化后，把整次作答与卡片同步交给 :data:`agent.extensions.SLOT_HTTP_ANSWER`；
- 核心形态（无 E8）：用核心持有的通用 HITL helper 走 A/B 分支，不做任何卡片同步。

URL、Token 认证、请求字段、响应结构与 HTTP 状态码在两种形态下保持一致：
缺 ``session_id`` → 400；会话不存在或已结束 → 404；无权作答 → 403；作答失败 → 400。
``success: true`` **只表示受理**，不保证后台 Agno 提交成功（后台失败按既有日志处理）。

迁移来源：原 IM 卡片回调中的 `HitlEventCallbackView`。字段兼容与规范化逻辑逐字保留。
"""
from __future__ import annotations

import logging

from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from agent import extensions
from agent.extensions import SLOT_HTTP_ANSWER
from agent.utils import hitl_resume as hitl_helpers
from agent.utils import session_commons

logger = logging.getLogger(__name__)

#: 暂停已失效/不匹配时对外统一的错误文案（沿用 IM 卡答既有措辞）。
_EXPIRED_ERROR = '该问题已失效或已由其他入口处理'


def _normalize_selections(body: dict) -> dict:
    """将统一 ``selections`` 格式拆分为底层所需的内部字段，写入 body 副本返回。

    优先级：selections > selected_values > selected_value（已在底层处理）。
    """
    selections = body.get('selections')
    if not isinstance(selections, list) or not selections:
        return body

    normalized = dict(body)
    # 清掉旧字段避免冲突
    normalized.pop('selected_value', None)
    normalized.pop('selected_values', None)
    normalized.pop('multi_selections', None)

    if len(selections) == 1:
        # 单题：拆为 selected_value / selected_values
        item = selections[0]
        vals = (item.get('values') or []) if isinstance(item, dict) else []
        vals = [str(v).strip() for v in vals if str(v).strip()]
        if len(vals) == 1:
            normalized['selected_value'] = vals[0]
        elif vals:
            normalized['selected_values'] = vals
    else:
        # 多题：透传为 multi_selections
        normalized['multi_selections'] = selections

    return normalized


def _answers_from_param(param: dict) -> dict:
    """把规范化后的 ``param`` 还原成统一 answers 结构（供卡片侧组装/扇出）。"""
    return {
        'user_selections': param.get('multi_selections') or (
            [{'values': [param['selected_value']]}] if param.get('selected_value')
            else ([{'values': param['selected_values']}] if param.get('selected_values') else [])),
        'user_inputs': hitl_helpers._parse_param_user_inputs(param) or (
            [{'name': param.get('input_field_name') or '', 'value': param.get('user_input') or ''}]
            if (param.get('user_input') or '').strip() else []),
        'confirmations': param.get('confirmations') or [],
        'output_reviews': param.get('output_reviews') or [],
    }


def _review_of(chat_session) -> dict:
    last_activity = getattr(chat_session, 'last_activity', None) or {}
    review = last_activity.get('review') or {}
    return review if isinstance(review, dict) else {}


def _answer_a_branch(chat_session, session_id: str, hitl_id: str, param: dict):
    """A 分支：hitl-resume。校验当前暂停后，用通用 helper 组装答案并后台重连。"""
    review = _review_of(chat_session)
    current_hitl = (review.get('hitl_id') or '').strip()
    if not current_hitl or current_hitl != hitl_id:
        return {"success": False, "error": _EXPIRED_ERROR}, 400

    answers = _answers_from_param(param)

    # 有 schema 就按 schema 组装（多题/多 er 语义与卡端一致），否则用原始字段兜底。
    user_selections = None
    user_inputs = None
    feedback_schema = review.get('user_feedback_schema') or []
    input_schema = review.get('user_input_schema') or []
    if feedback_schema and isinstance(feedback_schema, list):
        user_selections = hitl_helpers._build_user_selections_from_schema(
            feedback_schema,
            selected_value=param.get('selected_value') or '',
            selected_values=param.get('selected_values'),
            multi_selections=param.get('multi_selections'),
        )
    if input_schema and isinstance(input_schema, list):
        user_inputs = hitl_helpers._build_user_inputs_from_schema(
            input_schema,
            user_input=param.get('user_input') or '',
            input_field_name=param.get('input_field_name') or '',
            user_inputs=hitl_helpers._parse_param_user_inputs(param),
        )
    if user_selections is None and answers['user_selections']:
        # 无 schema 时回退到旧字段形态（与 im 卡答 legacy 口径一致）。
        if param.get('selected_value'):
            user_selections = hitl_helpers._build_user_selections(
                param.get('selected_value'))
        else:
            user_selections = [{'values': v} for v in (param.get('selected_values') or [])]
    if user_inputs is None and answers['user_inputs']:
        user_inputs = hitl_helpers._build_user_inputs(
            param.get('input_field_name') or '', param.get('user_input') or '')
        if user_inputs is None and param.get('user_inputs'):
            user_inputs = hitl_helpers._parse_param_user_inputs(param)

    if (user_selections is None and user_inputs is None
            and not answers['confirmations'] and not answers['output_reviews']):
        return {"success": False, "error": "未提供答案"}, 400

    hitl_helpers._spawn_detached_hitl_reconnect(
        session_id, hitl_id,
        user_inputs=user_inputs,
        user_selections=user_selections,
        confirmations=answers['confirmations'] or None,
        output_reviews=answers['output_reviews'] or None,
        user_id=(chat_session.agno_user_id or ''),
    )
    return {"success": True, "message": "已提交"}, 200


def _answer_b_branch(chat_session, session_id: str, param: dict):
    """B 分支：workflow continue。先 preflight 再后台续跑。"""
    review = _review_of(chat_session)
    run_id = (param.get('run_id') or '').strip()
    if not run_id:
        return {"success": False, "error": "run_id 为必填参数"}, 400
    current_run = (review.get('pause_run_id') or '').strip()
    if not current_run or current_run != run_id:
        return {"success": False, "error": _EXPIRED_ERROR}, 400

    step_reqs = review.get('step_requirements') or []
    answers = _answers_from_param(param)
    filled = hitl_helpers._build_b_branch_filled_step_reqs(
        step_reqs, run_id,
        answers['user_selections'] or None,
        answers['user_inputs'] or None,
    )
    if filled is None:
        return {"success": False, "error": _EXPIRED_ERROR}, 400

    base_url, workflow_id = hitl_helpers._resolve_default_agno_endpoint()
    user_id = chat_session.agno_user_id or ''
    if not hitl_helpers._preflight_run_alive(
            run_id, base_url, workflow_id, user_id, session_id):
        return {"success": False, "error": _EXPIRED_ERROR}, 400

    user = getattr(chat_session, 'user', None)
    user_email = ((getattr(user, 'email', '') or getattr(user, 'username', '') or '')
                  if user else '')
    group_name = (getattr(getattr(chat_session, 'group', None), 'name', '') or '')
    session_state = session_commons.build_agno_session_state(
        group_name, user_email,
        user_name=((getattr(user, 'last_name', '') or getattr(user, 'username', ''))
                   if user else ''),
        session_id=session_id,
    )
    hitl_helpers._spawn_detached_continue(
        base_url=base_url,
        workflow_id=workflow_id,
        run_id=run_id,
        session_id=session_id,
        user_id=user_id,
        step_requirements=filled,
        session_state=session_state,
    )
    return {"success": True, "message": "已提交"}, 200


def _answer_generic(request, chat_session, uid: str, session_id: str, param: dict):
    """核心形态：无 E8 时的通用 A/B 分支，不做任何卡片同步。"""
    hitl_id = (param.get('hitl_id') or '').strip()
    if hitl_id:
        return _answer_a_branch(chat_session, session_id, hitl_id, param)
    return _answer_b_branch(chat_session, session_id, param)


class HitlEventCallbackView(APIView):
    """HTTP API 接收用户处理的 HITL 事件，将用户回答转发给 Agno。

    逻辑与 IM 卡片回调 ``_handle_hitl_resume_action`` 一致，区别仅在认证方式
    （Token 而非 IM 签名）和响应格式（简单 JSON 而非卡片 DATA_UPDATE）。

    POST Body (JSON):
        session_id, hitl_id, selections, user_input, submit_type 等。

    统一选项格式 ``selections``：
        单题单选: ``[{"values": ["A"]}]``
        单题多选: ``[{"values": ["A", "B"]}]``
        多题:     ``[{"values": ["A"]}, {"values": ["X"]}]``

    向后兼容：仍接受 selected_value / selected_values 旧字段；统一 ``selections``
    存在时优先。

    响应: {"success": true/false, "message": "..."} 或 {"success": false, "error": "..."}
    """

    permission_classes = [IsAuthenticated]

    @staticmethod
    def _normalize_selections(body: dict) -> dict:
        return _normalize_selections(body)

    def post(self, request):
        body = request.data or {}

        session_id = (body.get('session_id') or '').strip()
        if not session_id:
            return Response({"success": False, "error": "session_id 为必填参数"}, status=400)

        chat_session = hitl_helpers._resolve_chat_session(session_id)
        if chat_session is None:
            return Response({"success": False, "error": "会话不存在或已结束"}, status=404)

        uid = (request.user.email or request.user.username or '').strip()
        if not hitl_helpers._user_authorized_for_session(uid, chat_session):
            return Response({"success": False, "error": "无权操作此会话"}, status=403)

        # 将统一 selections 格式拆为内部字段
        param = _normalize_selections(body)

        provider = extensions.get(SLOT_HTTP_ANSWER)
        if provider is not None:
            payload, status = provider.answer(
                request=request, chat_session=chat_session, uid=uid,
                session_id=session_id, param=param)
        else:
            payload, status = _answer_generic(
                request, chat_session, uid, session_id, param)
        return Response(payload, status=status)
