# coding=utf-8
"""**已迁移**：token 日报表离线脚本的兼容转发入口。

新命令为 ``python -m billing.cli.daily_refresh``（参数、默认区间、退出码与输出语义完全
一致）。本文件只做转发，不含参数解析、查询、回填或输出逻辑；仓库外 cron 切换为新命令后
本文件即删除。

迁移与回滚：
  - 迁移：把 cron 中的 ``python -m db.scripts.token_usage_daily_refresh`` 改为
    ``python -m billing.cli.daily_refresh``；
  - 回滚：恢复 README/部署脚本中的旧命令，并同步回滚 ``billing`` 包的报表迁移。
"""

from __future__ import annotations

import sys


def _warn_deprecated() -> None:
    """在 stderr 打印一次弃用告警（不污染 stdout 的 table/json/csv 输出）。"""
    print(
        "警告: `python -m db.scripts.token_usage_daily_refresh` 已迁移，"
        "请改用 `python -m billing.cli.daily_refresh`（本入口将在 cron 切换后删除）。",
        file=sys.stderr,
    )


def main(argv: list[str] | None = None) -> int:
    """转发到新 CLI 的 ``main``。"""
    _warn_deprecated()
    from billing.cli.daily_refresh import main as new_main  # noqa: PLC0415

    return new_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
