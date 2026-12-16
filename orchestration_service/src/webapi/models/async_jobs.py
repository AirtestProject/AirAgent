# coding=utf-8
"""异步任务端点 DTO。

对应 QA 平台 ``GET /agent/async-jobs/{job_id}/result``：按 ``job_id`` 查询某个异步任务的
当前状态与执行结果。任务由数字员工侧注册并执行（见 ``docs/async-digital-worker-protocol.md``），
本仓只做**只读查询**。

可选字段口径：``result_artifacts`` 与 ``result_version`` 在平台侧为可选，未返回时本 DTO 对应
值为 ``None``。**刻意不用 ``Field(default_factory=list)`` 之类的默认值**——``None`` 才能区分
"平台没返回这个字段"与"平台返回了空列表"，否则调用方会把缺失当成"任务没有产物"。
"""

from __future__ import annotations

from pydantic import BaseModel


class AsyncJobResultResponse(BaseModel):
    """异步任务结果查询的响应体。

    Attributes:
        job_id: 任务标识。
        session_id: 注册该任务的会话标识。
        status: 任务状态。``registered`` / ``running`` 为非终态（此时 ``result_content``
            为空串），``succeeded`` 为成功终态；其它取值由平台定义，调用方按"未识别"
            保守处理。
        result_content: 执行结果正文。任务未到终态时为空串，语义是"尚无结果"，
            不是"结果为空字符串"。
        result_artifacts: 结果产物引用（如报告链接）。平台未返回时为 ``None``。
        result_version: 结果版本号。平台未返回时为 ``None``。
    """

    job_id: str
    session_id: str
    status: str
    result_content: str
    result_artifacts: list[str] | None = None
    result_version: int | None = None
