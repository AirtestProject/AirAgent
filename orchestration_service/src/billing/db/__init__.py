# coding=utf-8
"""计费存储子包：表结构、迁移、引擎装配、查询与写入。

写入职责（单行直接记账 + 批量集中结算）统一在 ``writer``；表定义、迁移、引擎与查询
分别归 ``schema`` / ``migrations`` / ``engine`` / ``repository``。
"""
