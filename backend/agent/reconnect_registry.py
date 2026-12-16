"""中立重连扫描器注册表（IM 接入层重连）。

设计意图：各 app 在 ``apps.py ready()`` 经 ``register(fn)`` 注册自己的「周期重连扫描器」，
bots 的既有周期任务 ``reconnect_awaiting_reply_periodic`` 体经 ``run_all_scanners()``
遍历执行——单一 celery 任务 / beat 条目 / management command 驱动全平台重连，
**不写第二份调度样板**，且不破坏依赖方向（bots 不反向依赖 IM 接入层）。

注册的扫描器是无参可调用对象（通常为模块级函数），在 celery worker 上下文（sync）
中执行，自身负责 close_old_connections / 占锁 / spawn 线程。单个扫描器抛异常仅记日志、
不阻断其余扫描器执行（best-effort）。
"""
import logging

logger = logging.getLogger(__name__)

# 注册表：进程内 list，apps ready() 期间填充。幂等追加（重复 register 同一函数不重复）。
_SCANNERS: list = []


def register(fn) -> None:
    """注册一个重连扫描器（幂等：同一函数重复注册不重复入表）。

    各 app 在 ``apps.py ready()`` 调用，例：``register(_scan_reconnect_bots)``。
    """
    if fn is None:
        return
    if fn not in _SCANNERS:
        _SCANNERS.append(fn)
        logger.info('[reconnect-registry] registered scanner %s', getattr(fn, '__name__', fn))


def run_all_scanners() -> None:
    """遍历执行所有已注册的重连扫描器（bots 周期任务体调用）。

    单个扫描器失败仅记日志不阻断其余（best-effort）——一个 app 的扫描异常不应拖垮
    其它 app 的重连。扫描器内部应自行处理 close_old_connections 配对。
    """
    # 取快照遍历，避免扫描期间注册表被并发修改（理论上是启动期一次性填充，仍稳健）。
    for fn in list(_SCANNERS):
        name = getattr(fn, '__name__', repr(fn))
        try:
            fn()
        except Exception as exc:
            logger.error('[reconnect-registry] scanner %s failed: %s', name, exc, exc_info=True)


def clear_registry() -> None:
    """清空注册表（测试隔离用：防止 test runner 加载多 app 后扫描器串扰）。"""
    _SCANNERS.clear()
