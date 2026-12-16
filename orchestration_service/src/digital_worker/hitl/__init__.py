# coding=utf-8
"""数字员工 HITL 子包。

实现按职责拆分在同包模块中（``flow`` 用例编排、``requirements`` 框架对象还原、
``payloads`` 表单聚合、``responses`` 响应回填、``presentation`` 展示投影、
``waiter`` 等待协议，以及 registry / reaper / snapshot / signal_protocol 等控制面）。
调用方直接导入具体实现模块；本文件只作为包标记，不再提供 re-export 门面。
"""
