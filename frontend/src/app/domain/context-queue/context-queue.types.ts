/**
 * 动态上下文队列的类型定义
 *
 * 术语说明（见 CONTEXT.md）：
 * - Context Queue：用户在 Agent 流式输出期间向当前 Workflow Run 追加的补充上下文消息集合
 * - Context Queue Item：队列中的单条补充消息，由服务端 id 唯一标识
 * - Consume：服务端从队列中挑选并处理若干项的行为（非 FIFO，可跳过/合并）
 *
 * 数据流：HTTP POST/DELETE 触发，WS 事件（ContextMessageCreated/Deleted）驱动状态更新
 */

/** 上下文队列项的消费状态 */
export type ContextQueueItemStatus = 'pending' | 'consumed';

/** 上下文队列中的单条补充消息（来自服务端 WS 事件） */
export interface ContextQueueItem {
  /** 服务端分配的自增 ID，用于 DELETE API */
  id: number;
  /** 消息内容（显示文本） */
  content: string;
  /** 消费状态 */
  status: ContextQueueItemStatus;
  /** 入队时间戳（unix seconds，解析自 created_at ISO 字符串） */
  createdAt: number;
  /** 创建人用户名（协同会话下显示） */
  createdByUsername?: string;
}

/** ContextQueueStore 的完整状态 */
export interface ContextQueueState {
  /** 以 workflowRunId 为 key 的队列数据。Run 终态后对应 key 删除 */
  queuesByWorkflowRunId: Record<string, ContextQueueItem[]>;
  /**
   * sessionId → workflowRunId 的 active run 映射。
   * 多 session 并发时各自独立追踪，切换 session 不互相覆盖。
   */
  activeRunBySession: Record<string, string>;
  /**
   * 当前正在查看的 sessionId（由 ContextQueuePanelComponent 在 ngOnInit/session 变化时更新）。
   * 驱动 activeWorkflowRunId computed 以及 activePendingItems 等派生状态。
   */
  currentSessionId: string | null;
}
