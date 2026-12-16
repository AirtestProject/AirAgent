# coding=utf-8
"""token 计费与用量统计能力包。

分层（依赖方向单向，叶子在前）：

  - ``identity``：用户标识拆分（``{project}_{email}``）与未知占位值，不依赖其他业务层。
  - ``time``：计费时区与日期换算，不依赖其他业务层。
  - ``models``：用量、请求与汇总数据契约，不含表定义。
  - ``pricing``：定价规则解析、选档、算费与取价缓存，不依赖数据库与 Agno 类型。
  - ``db``：计费表定义、迁移、引擎装配、查询与写入；不参与算费。
  - ``settlement``：当前 run 的结算用例（算费 + 批量落库 + 汇总），不依赖 usage。
  - ``usage``：事件转换、采集、run 维度账本、直接记账与远程终态用例。
  - ``reporting``：日聚合回填、日表查询与 workflow 汇总。
  - ``cli``：离线命令行入口。
  - ``service``：对外最小业务门面；在线调用方只经它接入。

公开面：
  - 在线调用方 → ``billing.service.begin_run`` 取得的 ``RunUsage``（采集 / 远程收尾 /
    结算）+ ``billing.models`` 的数据类型；
  - 应用启动装配 → ``billing.db`` 的引擎与 sessions 注册；
  - 离线运维 → ``python -m billing.cli.daily_refresh``。
"""
