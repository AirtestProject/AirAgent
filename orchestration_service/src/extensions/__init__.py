# coding=utf-8
"""扩展点包：编排流程与可选能力（内部流程模块）之间的公开契约。

本包只定义"公开侧在固定的位置、以固定的形状调用外部能力"这件事，不包含任何
能力实现，也不 import 任何业务模块。扩展点按**介入方式**拆分，
完整调用顺序和接入责任见同目录 README.md：

- 新接入以 ``EXTENSION_POINTS.md`` 为准；模型循环直接使用
  ``ResponseStreamMixin.register_hook``，本包不另设模型消息处理协议。
- ``execution`` 提供运行元数据和工作流收尾步骤。
- ``projections`` 支持没有原请求对象的状态与历史投影。
- ``events`` 注册自定义事件恢复器；``scopes`` 管理处理器打开及逆序清理。
- ``workflow`` 和 ``worker_runtime`` 将通用处理器接入实际后台工作流和远程事件流。
- :mod:`extensions.lifecycle`：应用构建配置、启停、请求入口状态加工与运行开始、路由确定通知，以及 root/续跑终态。
  公开侧主动回调，订阅者不返回值。
- :mod:`extensions.workers`：远程员工逻辑调用与发送尝试；加工输入并用
  ``filter_reply`` 整理回复、补放正文和接续暂停状态，框架事件由宿主管理。
- :mod:`extensions.contracts`：可信身份、错误、权威结果和扩展通知。
- :mod:`extensions.registry`：稳定键注册、钩子校验与装配完成后的冻结。

各接口分开而不是合并成一个"钩子总线"，原因是它们的调用语义无法互相表达：消息加工
需要在同一响应流内跨多次调用保持状态，生命周期回调则是一次性的时刻通知。合并会让其中至少一方的契约变形。

用法约定：**从子模块导入，不要从本包再导出**。扩展子模块提供 `register(key, item)` /
`unregister(key)` / `registered` / `freeze` / `reset`，统一再导出会互相遮蔽。
当前宿主接入门面与部署方式见 DEPLOYMENT.md；本包不自动发现或注册私有能力。
"""
