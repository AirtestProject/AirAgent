# coding=utf-8
"""主 Agent mailbox：按会话组织、可被第三方写入的持久化收件箱。

模块划分（调用方只允许使用下列模块的公开门面，禁止调用内部/私有函数）：

============  ======================================================================
``schema``    对外契约：信封/状态/来源/紧急度模型、事件（``UserSteerMessageEvent`` /
              ``AgentMailboxDeliveredEvent``）、额度与长度/超时/租约/预算参数。
              **纯 schema，不依赖 SQLAlchemy、无 IO**，项目其他部分只依赖本模块。
``tables``    数据库结构与行级映射：两张表的 SQLAlchemy Core 定义、方言差异
              （schema 限定、按字节计数的长度表达式）、DB 行 → 信封的转换。
``store``     DB 持久化 + 事务化状态机（``pending → claimed(run_id, lease) → processed``）
              + 租约 + 额度与长度校验；对外门面全为 ``async``，内部用
              ``asyncio.to_thread`` 包装同步 engine 调用。
``sources``   来源适配与 scope 解析：消费门禁（``run_mode`` / ``agent_id``）、
              认领本会话待处理邮件、``steer`` 的 QA 后端拉取。
``inject``    注入策略：信封渲染、排序、条数与字符预算、去重、投递事件构造。
``reconcile`` 跨 run 对账（延迟确认的屏障 B2）：下一轮 run 的 T0 以"渲染文本已出现
              在历史重建的 messages 中"为持久化证据，确认历史 run 注入的邮件。
``wait``      等待门面：主 Agent 在给定时长内等待本会话出现待处理邮件（只读探测、不消费，
              可由邮件或 run 取消提前结束），供 ``tools.wait_tools`` 的 ``wait`` 工具调用。
``wakeup``    空闲会话唤醒：判定本会话是否有"可唤醒邮件"（``probe_wakeup``），并以该邮件的
              渲染文本为输入**脱离请求驱动新一轮 run**（原子占位 → 预置 run 行 → 标记
              ``processed`` → detach 驱动 → 收口）。含唤醒门禁：数字员工直连会话中的平台消息
              （``source=qa_agent``）不得用于唤醒，命中即就地标记 ``processed`` 视为已忽略。
              run 执行入口由宿主注入（``WakeupHost.runner``），本模块 MUST NOT import workflow 层。
``api``       入站投递端点工厂（单一处理器、单一路径注册）。
============  ======================================================================

依赖方向单向：``schema ← tables ← store ← sources ← inject``（``reconcile`` 依赖
``store`` / ``inject`` / ``sources``）；``wait`` 只依赖 ``schema``、``store`` 与
``utils.cancel_registry``（取消轮询）；``wakeup`` 依赖包内下层模块与 ``utils``
（``session_activity`` 会话占用标记、``run_row`` run 行预置与收口）；api / 模型层 mixin /
工具层只作为调用方。

模型层的三个安全点（T0/T1/T2）都复用 ``sources.claim_pending`` +
``inject.build_injection`` 这一套认领与注入契约。"恰好一次"由**延迟确认**保证：
``processed`` 只在持久化屏障之后写入（run 内为工具批次 checkpoint 回调、跨 run 为
``reconcile`` 的 T0 对账），注入后未确认的邮件停留 ``claimed``，崩溃由租约回收重投
（至少一次，宁可重复注入也不丢）。
"""
