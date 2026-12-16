"""从注册通知读取会话关联的异步任务。

注册通知的格式契约（平台投递到 mailbox）：

- ``envelope_type`` 为 ``message``；
- ``message_id`` 为 ``job:{job_id}:registered``，任务标识取 ``job:`` 与末尾 ``:registered``
  之间的部分，大小写敏感（标识自身含 ``:`` 时原样保留）；
- ``session_id`` 为平台侧会话标识（不含 ``:loop`` 等 Agent 会话后缀）。

任务标识从 ``message_id`` 读取，正文与 ``payload`` 不参与解析。
"""

from __future__ import annotations

import re

from sqlalchemy import Engine, Table, select


def read_registered_job_ids(
    engine: Engine, messages: Table, session_id: str
) -> set[str]:
    """只读查询会话所有历史轮次的异步任务注册记录。

    Args:
        engine: mailbox 使用的同步数据库引擎。
        messages: mailbox 邮件表。
        session_id: 平台侧的会话标识。

    Returns:
        注册通知标识 ``job:{job_id}:registered`` 中的任务标识集合，
        包含已处理的通知，不依赖正文、载荷或邮件来源标注。
    """
    statement = select(messages.c.message_id).where(
        messages.c.session_id == session_id,
        messages.c.envelope_type == "message",
        messages.c.message_id.like("job:%:registered"),
    )
    with engine.connect() as connection:
        return {
            matched.group(1)
            for message_id in connection.execute(statement).scalars()
            if (matched := re.fullmatch(r"job:(.+):registered", message_id))
        }
