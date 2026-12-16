/**
 * 动态上下文队列状态管理
 *
 * 职责：
 * 1. 维护各 Workflow Run 的上下文队列（queuesByWorkflowRunId）
 * 2. 追踪各 Session 的 active workflowRunId（activeRunBySession）
 * 3. 接收 WS 事件驱动状态：ContextMessageCreated → addFromServer / ContextMessageDeleted → removeFromServer
 * 4. 标记消费：服务端通过 WS context_consumed 事件通知，按 id 批量标记
 * 5. 清队列：Run 终态（complete/cancel/fail）时删除整个 Run 的队列
 *
 * 数据流：HTTP POST/DELETE 发起请求，WS 事件是状态权威来源（非乐观更新）
 */

import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';
import { ContextQueueItem, ContextQueueState } from '@domain/context-queue';

const initialState: ContextQueueState = {
  queuesByWorkflowRunId: {},
  activeRunBySession: {},
  currentSessionId: null,
};

export const ContextQueueStore = signalStore(
  { providedIn: 'root' },
  withState(initialState),
  withComputed((store) => ({
    /**
     * 当前正在查看的 session 对应的 active workflowRunId。
     * 多 session 并发时，切换 session 后此值自动切换到对应 run。
     */
    activeWorkflowRunId: computed((): string | null => {
      const sessionId = store.currentSessionId();
      if (!sessionId) return null;
      return store.activeRunBySession()[sessionId] ?? null;
    }),
    /** 当前 active run 的 pending 项（按 createdAt 升序） */
    activePendingItems: computed((): ContextQueueItem[] => {
      const sessionId = store.currentSessionId();
      if (!sessionId) return [];
      const runId = store.activeRunBySession()[sessionId];
      if (!runId) return [];
      const items = store.queuesByWorkflowRunId()[runId] ?? [];
      return items.filter((it) => it.status === 'pending');
    }),
    /** 当前 active run 的已消费项 */
    activeConsumedItems: computed((): ContextQueueItem[] => {
      const sessionId = store.currentSessionId();
      if (!sessionId) return [];
      const runId = store.activeRunBySession()[sessionId];
      if (!runId) return [];
      const items = store.queuesByWorkflowRunId()[runId] ?? [];
      return items.filter((it) => it.status === 'consumed');
    }),
    /** 面板是否应当显示：当前 session 的 active run 存在且队列长度 >= 1 */
    shouldShowPanel: computed((): boolean => {
      const sessionId = store.currentSessionId();
      if (!sessionId) return false;
      const runId = store.activeRunBySession()[sessionId];
      if (!runId) return false;
      const items = store.queuesByWorkflowRunId()[runId] ?? [];
      return items.length >= 1;
    }),
  })),
  withMethods((store) => ({
    /** 设置当前正在查看的 sessionId，驱动 activeWorkflowRunId 等 computed 切换 */
    setCurrentSession(sessionId: string | null): void {
      patchState(store, { currentSessionId: sessionId });
    },

    /** 绑定 session → workflowRunId，支持多 session 并发各自追踪 */
    setActiveRunForSession(sessionId: string, runId: string): void {
      patchState(store, {
        activeRunBySession: { ...store.activeRunBySession(), [sessionId]: runId },
      });
    },

    /**
     * 用服务端快照覆盖指定 run 的队列（重连恢复场景）。
     * 后续 ContextMessageCreated/Updated/Deleted 仍可在此基础上增删改。
     */
    replaceQueueFromServer(runId: string, items: ContextQueueItem[]): void {
      patchState(store, {
        queuesByWorkflowRunId: {
          ...store.queuesByWorkflowRunId(),
          [runId]: items,
        },
      });
    },

    /**
     * 清除指定 session 的 active run 绑定，同时清空该 run 的队列数据（Run 终态时调用）。
     */
    clearActiveRunForSession(sessionId: string): void {
      const runId = store.activeRunBySession()[sessionId];
      const nextRunBySession = { ...store.activeRunBySession() };
      delete nextRunBySession[sessionId];
      const nextQueues = { ...store.queuesByWorkflowRunId() };
      if (runId) delete nextQueues[runId];
      patchState(store, { activeRunBySession: nextRunBySession, queuesByWorkflowRunId: nextQueues });
    },

    /**
     * 从服务端 WS 事件 ContextMessageCreated 添加队列项。
     * 实际状态由服务端 WS 消息驱动，HTTP POST 仅触发，不做乐观更新。
     */
    addFromServer(runId: string, item: ContextQueueItem): void {
      const current = store.queuesByWorkflowRunId()[runId] ?? [];
      // 幂等：若 id 已存在则不重复添加（replay 保护）
      if (current.some((it) => it.id === item.id)) return;
      patchState(store, {
        queuesByWorkflowRunId: {
          ...store.queuesByWorkflowRunId(),
          [runId]: [...current, item],
        },
      });
    },

    /**
     * 从服务端 WS 事件 ContextMessageDeleted 移除队列项。
     * HTTP DELETE 仅触发，不做乐观更新。
     */
    removeFromServer(runId: string, itemId: number): void {
      const current = store.queuesByWorkflowRunId()[runId];
      if (!current?.length) return;
      const updated = current.filter((item) => item.id !== itemId);
      patchState(store, {
        queuesByWorkflowRunId: { ...store.queuesByWorkflowRunId(), [runId]: updated },
      });
    },

    /**
     * 从服务端 WS 事件 ContextMessageUpdated 更新队列项内容和状态。
     * HTTP PUT 仅触发，不做乐观更新。
     */
    updateFromServer(
      runId: string,
      itemId: number,
      content: string,
      status: 'pending' | 'consumed',
      createdByUsername?: string,
    ): void {
      const current = store.queuesByWorkflowRunId()[runId];
      if (!current?.length) return;
      const updated = current.map((item) =>
        item.id === itemId
          ? {
              ...item,
              content,
              status,
              ...(createdByUsername !== undefined ? { createdByUsername } : {}),
            }
          : item,
      );
      patchState(store, {
        queuesByWorkflowRunId: { ...store.queuesByWorkflowRunId(), [runId]: updated },
      });
    },

    /**
     * 按服务端 id 批量标记消费状态。
     * 对应 WS event: 'context_consumed'（TODO: 后续与服务端对齐正式 WS 事件格式）
     */
    markConsumed(workflowRunId: string, itemIds: number[]): void {
      const current = store.queuesByWorkflowRunId()[workflowRunId];
      if (!current?.length) return;
      const idSet = new Set(itemIds);
      const updated = current.map((item) =>
        idSet.has(item.id) ? { ...item, status: 'consumed' as const } : item,
      );
      patchState(store, {
        queuesByWorkflowRunId: { ...store.queuesByWorkflowRunId(), [workflowRunId]: updated },
      });
    },

    /**
     * 清空指定 run 的整个队列，同时清理 activeRunBySession 中指向此 runId 的条目。
     */
    clearQueue(workflowRunId: string): void {
      const queues = { ...store.queuesByWorkflowRunId() };
      delete queues[workflowRunId];
      const nextRunBySession = { ...store.activeRunBySession() };
      for (const [sessionId, runId] of Object.entries(nextRunBySession)) {
        if (runId === workflowRunId) delete nextRunBySession[sessionId];
      }
      patchState(store, { queuesByWorkflowRunId: queues, activeRunBySession: nextRunBySession });
    },

    /** 根据 workflowRunId 获取当前队列快照（只读，用于非响应式场景）。 */
    getQueue(workflowRunId: string): ContextQueueItem[] {
      return store.queuesByWorkflowRunId()[workflowRunId] ?? [];
    },
  })),
);
