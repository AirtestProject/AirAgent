# coding=utf-8
"""平台通用持久化模块。

包含平台自有存储及 Agno 兼容扩展：
  - ``agent_run_checkpoint``：workflow checkpoint 存取；
  - ``legacy_loop_session``：agno 2 时代 loop 会话的兼容读取；
  - ``run_finalization``：兼容 Agno 3.1.2 的运行行原子条件收口；
  - ``scripts``：运维脚本（其中 ``token_usage_daily_refresh`` 为已迁移 CLI 的纯转发入口）。

token 计费表与写入**不在此包**：计费存储归 ``billing.db``，业务门面为 ``billing.service``。
"""
