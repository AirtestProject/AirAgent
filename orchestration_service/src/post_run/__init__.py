# coding=utf-8
"""会话 post-run hook：会话结束后自动运行会话数据指定的数字员工。

对外门面：配置解析（``config``）、后置员工的已准备记录（``prepared``）、运行期上下文
（``runtime``）、run 结束处的触发与驱动（``hook``）、run 行的预置与终态收口（实现已迁到
``utils.run_row``，此处按门面再导出）。
调用方（``workflow.orchestration_workflow``）只经本包门面访问，不直接调用内部实现细节。
"""

from post_run.config import (
    PostRunConfig,
    PostRunTrigger,
    parse_post_run_config,
)
from post_run.prepared import (
    POST_RUN_PREPARED_WORKER_KEY,
    PreparedPostRunWorker,
    match_prepared_worker,
    prepare_post_run_worker,
    read_prepared_worker,
    resolve_worker_reference,
    store_prepared_worker,
    usable_prepared_worker,
)
from post_run.hook import (
    POST_RUN_CLUE_PREFIX,
    POST_RUN_NOTICE_PREFIX,
    PostRunHook,
    PostRunHost,
    PostRunOutcome,
    build_clue_text,
    build_completion_event,
    build_completion_text,
    build_failure_notice_text,
    build_unavailable_notice_text,
    classify_run_outcome,
    completed_event_status,
    final_output_text,
    is_failed_final_text,
    should_trigger,
)
from post_run.runtime import (
    POST_RUN_PLAN_DISPLAY_FALLBACK,
    PostRunRuntime,
    current_post_run_runtime,
    is_post_run_run,
    post_run_runtime,
    reset_token_staging,
)
# run 行的预置与终态收口实现已迁到中性的 ``utils.run_row``（第二个使用方是 mailbox 空闲
# 会话唤醒，二者互不相关，且该逻辑无状态）；此处仅做再导出，保持 post_run 的对外门面不变。
from utils.run_row import (
    POST_RUN_MARKER_KEY,
    finalize_run_row,
    precreate_run_row,
)

__all__ = [
    "PostRunConfig",
    "PostRunTrigger",
    "parse_post_run_config",
    "POST_RUN_PREPARED_WORKER_KEY",
    "PreparedPostRunWorker",
    "match_prepared_worker",
    "prepare_post_run_worker",
    "read_prepared_worker",
    "resolve_worker_reference",
    "store_prepared_worker",
    "usable_prepared_worker",
    "PostRunOutcome",
    "PostRunHook",
    "PostRunHost",
    "POST_RUN_CLUE_PREFIX",
    "POST_RUN_NOTICE_PREFIX",
    "build_clue_text",
    "build_completion_event",
    "build_completion_text",
    "build_failure_notice_text",
    "build_unavailable_notice_text",
    "classify_run_outcome",
    "completed_event_status",
    "final_output_text",
    "is_failed_final_text",
    "should_trigger",
    "POST_RUN_PLAN_DISPLAY_FALLBACK",
    "PostRunRuntime",
    "current_post_run_runtime",
    "is_post_run_run",
    "post_run_runtime",
    "reset_token_staging",
    "POST_RUN_MARKER_KEY",
    "finalize_run_row",
    "precreate_run_row",
]
