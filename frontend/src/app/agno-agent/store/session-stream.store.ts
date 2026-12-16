/**
 * 会话级别流式消息的核心状态管理
 *
 * 职责：
 * 1. 维护多个会话的消息缓冲（historyBySession 历史消息 + inflightBySession 处理中消息）
 * 2. 处理WebSocket事件流：追加内容、完成运行、处理错误
 * 3. 智能合并并推送渲染：通过runId去重，历史优先
 * 4. 管理待发送草稿：无会话ID时缓存，RunStarted后迁移
 * 5. 跟踪运行绑定：runId → sessionId 映射，用于事件路由
 *
 * 架构特点：
 * - 零直接UI变更：所有事件通过store方法转换为状态更新
 * - 计算属性驱动：activeSessionKey, activeMergedMessages 等由store维护，UI被动订阅
 * - 会话隔离：每个会话独立的historyBySession/inflightBySession，切换会话不影响其他会话的缓冲
 */

import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';
import { ChatMessage, SessionRunSkillRef, SessionRunWorkerRef } from '../../services/chat/agent-chat-state.service';
import type { ChatMessageFile } from '@domain/chat-file';
import { DraftPayload, NO_SESSION_KEY, SessionStreamState, toSessionKey } from './session-stream.types';

const nowUnix = () => Math.floor(Date.now() / 1000);

const initialState: SessionStreamState = {
  activeSessionId: null,
  historyBySession: {},
  historyRunningRunIdBySession: {},
  inflightBySession: {},
  runSessionMap: {},
  pendingDraft: null,
  activePinnedSessionKey: null,
  activePinnedMessages: null,
};

function cloneMessage(message: ChatMessage): ChatMessage {
  return {
    ...message,
    files: message.files ? message.files.map((file) => ({ ...file })) : undefined,
    runSkills: message.runSkills ? message.runSkills.map((s) => ({ ...s })) : undefined,
    runWorkers: message.runWorkers ? message.runWorkers.map((w) => ({ ...w })) : undefined,
    subMessages: message.subMessages ? message.subMessages.map(cloneMessage) : undefined,
  };
}

function cloneMessages(messages: ChatMessage[]): ChatMessage[] {
  return messages.map(cloneMessage);
}

function updateRecord<T>(record: Record<string, T>, key: string, value: T): Record<string, T> {
  return { ...record, [key]: value };
}

function removeRecordKey<T>(record: Record<string, T>, key: string): Record<string, T> {
  const { [key]: _omit, ...rest } = record;
  return rest;
}

function normalizeCreatedAt(input: unknown): number {
  if (typeof input === 'number' && Number.isFinite(input)) {
    const seconds = input > 1e12 ? Math.floor(input / 1000) : Math.floor(input);
    return seconds > 0 ? seconds : nowUnix();
  }
  if (typeof input === 'string' && input.trim() !== '') {
    const asNumber = Number(input);
    if (Number.isFinite(asNumber)) {
      return normalizeCreatedAt(asNumber);
    }
  }
  return nowUnix();
}

function hasMainRun(messages: ChatMessage[], runId: string): boolean {
  return messages.some((message) => !message.parentRunId && message.runId === runId);
}

function hasMailboxUserRun(messages: ChatMessage[], runId: string): boolean {
  return messages.some((message) => message.role === 'user' && !message.parentRunId && message.runId === runId);
}

/** inflight 末尾主 agent 还没有 runId：本地 beginDraft 正在等 WorkflowStarted 绑定 */
function inflightHasUnboundMainAgent(messages: ChatMessage[]): boolean {
  for (let idx = messages.length - 1; idx >= 0; idx--) {
    const item = messages[idx];
    if (item.role === 'agent' && !item.parentRunId) {
      return !item.runId;
    }
  }
  return false;
}

/**
 * 合并历史和处理中的消息
 *
 * 算法：历史优先 + runId去重
 * 1. 提取处理中消息的所有runId
 * 2. 过滤掉历史中与处理中重复的runId（避免重复显示）
 * 3. 返回 [过滤后历史] + [处理中消息]
 *
 * 这样能确保新接收的内容覆盖之前的草稿，但保留已完成的内容不动
 */
function mergeMessages(base: ChatMessage[], inflight: ChatMessage[]): ChatMessage[] {
  const inflightRunIds = new Set(
    inflight.map((message) => message.runId).filter((value): value is string => typeof value === 'string' && value.length > 0)
  );

  const filteredBase = base.filter((message) => !message.runId || !inflightRunIds.has(message.runId));
  // store 已保证 immutable 更新，无需再 clone，直接引用可节省大量 CPU
  return [...filteredBase, ...inflight];
}

function applySessionToMessage(message: ChatMessage, sessionId: string, runId?: string): ChatMessage {
  return {
    ...message,
    sessionId,
    runId: message.runId ?? (!message.parentRunId ? runId : message.runId),
    subMessages: message.subMessages
      ? message.subMessages.map((sub) => ({
          ...sub,
          sessionId,
          runId: sub.runId ?? (!sub.parentRunId ? runId : sub.runId),
        }))
      : undefined,
  };
}

/**
 * 给最新的用户-助手对话对标记runId
 *
 * 场景：会话中已有历史，现在收到新的RunStarted事件
 * 目的：给最新一对主对话（不包括子任务）打上runId标签，用于后续内容追加
 *
 * 搜索顺序：从下往上找最新的助手消息，然后找它之前的用户消息
 */
function attachRunIdToLatestMainPair(messages: ChatMessage[], sessionId: string, runId: string): ChatMessage[] {
  const next = cloneMessages(messages);
  let mainAgentIdx = -1;

  for (let idx = next.length - 1; idx >= 0; idx--) {
    const item = next[idx];
    if (item.role === 'agent' && !item.parentRunId) {
      mainAgentIdx = idx;
      break;
    }
  }

  if (mainAgentIdx < 0) return next;

  next[mainAgentIdx] = {
    ...next[mainAgentIdx],
    runId,
    sessionId,
  };

  for (let idx = mainAgentIdx - 1; idx >= 0; idx--) {
    const item = next[idx];
    if (item.role === 'user' && !item.parentRunId) {
      next[idx] = {
        ...item,
        runId,
        sessionId,
      };
      break;
    }
  }

  return next;
}

function finalizeMainContent(messages: ChatMessage[], sessionId: string, content: string): ChatMessage[] {
  const next = cloneMessages(messages);
  let lastMainIdx = -1;

  for (let idx = next.length - 1; idx >= 0; idx--) {
    const item = next[idx];
    if (item.role === 'agent' && !item.parentRunId) {
      lastMainIdx = idx;
      break;
    }
  }

  if (lastMainIdx >= 0) {
    next[lastMainIdx] = {
      ...next[lastMainIdx],
      content,
      sessionId,
    };
  }

  return next;
}

function markLastMainError(messages: ChatMessage[]): ChatMessage[] {
  const next = cloneMessages(messages);

  for (let idx = next.length - 1; idx >= 0; idx--) {
    const item = next[idx];
    if (item.role === 'agent' && !item.parentRunId) {
      next[idx] = {
        ...item,
        streamingError: true,
      };
      break;
    }
  }

  return next;
}

function finalizeMainErrorContent(
  messages: ChatMessage[],
  sessionId: string,
  content?: string
): ChatMessage[] {
  const next = cloneMessages(messages);
  let lastMainIdx = -1;

  for (let idx = next.length - 1; idx >= 0; idx--) {
    const item = next[idx];
    if (item.role === 'agent' && !item.parentRunId) {
      lastMainIdx = idx;
      break;
    }
  }

  if (lastMainIdx >= 0) {
    const patch: Partial<ChatMessage> = {
      streamingError: true,
      sessionId,
    };
    if (typeof content === 'string' && content !== '') {
      patch.content = content;
    }
    next[lastMainIdx] = {
      ...next[lastMainIdx],
      ...patch,
    };
  }

  return next;
}

function markAllAgentCancelled(messages: ChatMessage[]): ChatMessage[] {
  return cloneMessages(messages).map((message) => {
    if (message.role !== 'agent') return message;

    return {
      ...message,
      streamingCancelled: true,
      subMessages: message.subMessages
        ? message.subMessages.map((sub) =>
            sub.role === 'agent'
              ? {
                  ...sub,
                  streamingCancelled: true,
                }
              : sub
          )
        : message.subMessages,
    };
  });
}

function markRunTreeCancelled(messages: ChatMessage[], runId?: string): ChatMessage[] {
  if (!runId) {
    return markAllAgentCancelled(messages);
  }

  return cloneMessages(messages).map((message) => {
    if (message.role !== 'agent') return message;

    const isTargetMainRun = !message.parentRunId && message.runId === runId;
    const isTargetSubTaskGroup = message.parentRunId === runId;
    if (!isTargetMainRun && !isTargetSubTaskGroup) return message;

    return {
      ...message,
      streamingCancelled: true,
      subMessages: message.subMessages
        ? message.subMessages.map((sub) =>
            sub.role === 'agent'
              ? {
                  ...sub,
                  streamingCancelled: true,
                }
              : sub
          )
        : message.subMessages,
    };
  });
}

export const SessionStreamStore = signalStore(
  { providedIn: 'root' },
  withState(initialState),
  /**
   * 计算属性：派生状态数据，自动追踪依赖变化
   * - activeSessionKey: 规范化当前会话ID（null → NO_SESSION_KEY）
   * - activeMergedMessages: 当前会话的最终显示消息（历史 + 去重后的处理中消息）
   * - activeHasInflight: 当前会话是否还有未完成消息（用于流式加载动画）
   * - activeRunId: 当前会话的运行ID（用于跟踪关联的chunks）
   */
  withComputed((store) => ({
    activeSessionKey: computed(() => toSessionKey(store.activeSessionId())),
    /**
     * 合并当前会话的历史和处理中消息
     * 逻辑：
     * 1. 若已完成的会话被锁定（pinned），优先显示锁定的结果
     * 2. 否则显示历史
     * 3. 再追加当前处理中的消息（会自动去重runId）
     *
     * 场景：UI订阅此computed，切换会话时自动更新显示内容
     */
    activeMergedMessages: computed(() => {
      const key = toSessionKey(store.activeSessionId());
      const pinnedKey = store.activePinnedSessionKey();
      const pinned = store.activePinnedMessages();
      const base = pinnedKey === key && pinned ? pinned : (store.historyBySession()[key] ?? []);
      const inflight = store.inflightBySession()[key] ?? [];
      return mergeMessages(base, inflight);
    }),
    activeHasInflight: computed(() => {
      const key = toSessionKey(store.activeSessionId());
      return (store.inflightBySession()[key] ?? []).length > 0 || !!store.historyRunningRunIdBySession()[key];
    }),
    activeRunId: computed(() => {
      const key = toSessionKey(store.activeSessionId());
      const inflight = store.inflightBySession()[key] ?? [];
      for (let idx = inflight.length - 1; idx >= 0; idx--) {
        const item = inflight[idx];
        if (item.runId && !item.parentRunId) return item.runId;
      }
      return store.historyRunningRunIdBySession()[key] ?? null;
    }),
  })),
  /**
   * 存储方法：所有对状态的修改都通过这些方法
   *
   * 方法分类：
   * 1. 会话管理：setActiveSession, setSessionHistory, clearSession
   * 2. 消息发送：beginDraft（用户输入+服务器占位符）
   * 3. 事件处理：bindRunSession, completeMainRun, failMainRun
   * 4. 待发送管理：migratePendingDraftToSession（当新建聊天时）
   */
  withMethods((store) => ({
    /**
     * 切换当前活跃会话
     * 副作用：清除已锁定（pinned）的结果，强制显示新会话的历史+处理中消息
     */
    setActiveSession(sessionId: string | null): void {
      patchState(store, {
        activeSessionId: sessionId,
        activePinnedSessionKey: null,
        activePinnedMessages: null,
      });
    },

    /**
     * 从API加载会话历史
     * 场景：用户点击会话列表项，加载该会话的历史消息
     * 注意：不改变processingBySession，所以UI能显示 历史 + 任何正在处理的新消息
     */
    setSessionHistory(sessionId: string, messages: ChatMessage[]): void {
      const key = toSessionKey(sessionId);
      patchState(store, {
        historyBySession: updateRecord(store.historyBySession(), key, cloneMessages(messages)),
      });
    },

    /**
     * 更新历史消息中知识库审核卡片的 stats 和 reviews 状态（根据 knowledgeReview.sessionId 匹配）
     */
    patchKnowledgeReviewStats(
      reviewSessionId: string,
      stats: { added: number; modified: number; deleted: number; approved: number; rejected: number; pending: number; total: number },
      reviewUpdates?: Array<{ id: number; status: string; decidedReason?: string; updateAt?: string; updateByUsername?: string }>
    ): void {
      // 查找包含该 review session 的会话
      const allHistory = store.historyBySession();
      for (const key of Object.keys(allHistory)) {
        const messages = allHistory[key];
        if (!messages?.length) continue;
        const idx = messages.findIndex(m => m.knowledgeReview?.sessionId === reviewSessionId);
        if (idx === -1) continue;

        const next = cloneMessages(messages);
        const review = { ...next[idx].knowledgeReview! };
        review.stats = stats;

        // 同步更新 reviews 原始数据中的状态
        if (reviewUpdates?.length && Array.isArray(review.reviews)) {
          review.reviews = review.reviews.map((r: any) => {
            const updated = reviewUpdates.find(u => u.id === r.id);
            if (updated) {
              return {
                ...r,
                status: updated.status,
                decided_reason: updated.decidedReason ?? r.decided_reason,
                update_at: updated.updateAt ?? r.update_at,
                update_by_username: updated.updateByUsername ?? r.update_by_username,
              };
            }
            return r;
          });
        }

        next[idx] = { ...next[idx], knowledgeReview: review };
        patchState(store, {
          historyBySession: updateRecord(store.historyBySession(), key, next),
        });
        break;
      }
    },

    /**
     * 更新历史消息中知识库审核卡片的 active 状态（session 过期时调用）
     */
    patchKnowledgeReviewActive(reviewSessionId: string, active: boolean): void {
      const allHistory = store.historyBySession();
      for (const key of Object.keys(allHistory)) {
        const messages = allHistory[key];
        if (!messages?.length) continue;
        const idx = messages.findIndex(m => m.knowledgeReview?.sessionId === reviewSessionId);
        if (idx === -1) continue;

        const next = cloneMessages(messages);
        next[idx] = {
          ...next[idx],
          knowledgeReview: {
            ...next[idx].knowledgeReview!,
            active,
          },
        };
        patchState(store, {
          historyBySession: updateRecord(store.historyBySession(), key, next),
        });
        break;
      }
    },

    /**
     * 将异步拉取的会话附件按 runId 合并到历史中的用户消息（不阻塞首屏历史展示）
     */
    mergeHistoryAttachments(sessionId: string, attachmentsByRunId: Record<string, ChatMessageFile[]>): void {
      const key = toSessionKey(sessionId);
      const current = store.historyBySession()[key];
      if (!current?.length) return;

      const keys = Object.keys(attachmentsByRunId);
      if (!keys.length) return;

      const next = cloneMessages(current).map((msg) => {
        if (msg.role !== 'user' || !msg.runId) return msg;
        const extra = attachmentsByRunId[msg.runId];
        if (!extra?.length) return msg;

        const existing = msg.files ?? [];
        const merged: ChatMessageFile[] = existing.map((f) => ({ ...f }));
        for (const f of extra) {
          const dup = merged.some((m) => (m.url && f.url && m.url === f.url) || (!m.url && !f.url && m.name === f.name));
          if (!dup) merged.push({ ...f });
        }
        return { ...msg, files: merged };
      });

      patchState(store, {
        historyBySession: updateRecord(store.historyBySession(), key, next),
      });
    },

    /**
     * 将异步拉取的「run ↔ skills」按 runId 合并到历史中的用户消息（与 mergeHistoryAttachments 类似）
     */
    mergeHistoryRunSkills(sessionId: string, skillsByRunId: Record<string, SessionRunSkillRef[]>): void {
      const key = toSessionKey(sessionId);
      const current = store.historyBySession()[key];
      if (!current?.length) {
        return;
      }

      const runKeys = Object.keys(skillsByRunId);
      if (!runKeys.length) {
        return;
      }

      const next = cloneMessages(current).map((msg) => {
        if (msg.role !== 'user' || !msg.runId) {
          return msg;
        }
        const extra = skillsByRunId[msg.runId];
        if (!extra?.length) {
          return msg;
        }

        const existing = msg.runSkills ?? [];
        const merged: SessionRunSkillRef[] = existing.map((s) => ({ ...s }));
        for (const s of extra) {
          if (!merged.some((m) => m.skillId === s.skillId)) {
            merged.push({ ...s });
          }
        }
        return { ...msg, runSkills: merged };
      });

      patchState(store, {
        historyBySession: updateRecord(store.historyBySession(), key, next),
      });
    },

    /**
     * 将异步拉取的「run ↔ digital workers」按 runId 合并到历史中的用户消息。
     * 用于历史会话中 @worker chip 的回显（不依赖 content 里的 @ 前缀字符串）。
     */
    mergeHistoryRunWorkers(sessionId: string, workersByRunId: Record<string, SessionRunWorkerRef[]>): void {
      const key = toSessionKey(sessionId);
      const current = store.historyBySession()[key];
      if (!current?.length) {
        return;
      }

      const runKeys = Object.keys(workersByRunId);
      if (!runKeys.length) {
        return;
      }

      const next = cloneMessages(current).map((msg) => {
        if (msg.role !== 'user' || !msg.runId) {
          return msg;
        }
        const extra = workersByRunId[msg.runId];
        if (!extra?.length) {
          return msg;
        }

        const existing = msg.runWorkers ?? [];
        const merged: SessionRunWorkerRef[] = existing.map((w) => ({ ...w }));
        for (const w of extra) {
          if (!merged.some((m) => m.name === w.name)) {
            merged.push({ ...w });
          }
        }
        return { ...msg, runWorkers: merged };
      });

      patchState(store, {
        historyBySession: updateRecord(store.historyBySession(), key, next),
      });
    },

    /**
     * 将异步拉取的「run ↔ createdByUsername」按 runId 合并到历史中的用户消息。
     * 用于协同会话下展示每次 run 的发起者。
     */
    mergeHistoryRunCreatedBy(sessionId: string, createdByRunId: Record<string, string>): void {
      const key = toSessionKey(sessionId);
      const current = store.historyBySession()[key];
      if (!current?.length) {
        return;
      }

      const runKeys = Object.keys(createdByRunId);
      if (!runKeys.length) {
        return;
      }

      const next = cloneMessages(current).map((msg) => {
        if (msg.role !== 'user' || !msg.runId) {
          return msg;
        }
        const username = createdByRunId[msg.runId];
        if (!username) {
          return msg;
        }
        return { ...msg, createdByUsername: username };
      });

      patchState(store, {
        historyBySession: updateRecord(store.historyBySession(), key, next),
      });
    },

    setHistoryRunningRun(sessionId: string, runId: string | null): void {
      const key = toSessionKey(sessionId);
      patchState(store, {
        historyRunningRunIdBySession: updateRecord(store.historyRunningRunIdBySession(), key, runId),
      });
    },

    setSessionSystemMessage(sessionId: string, content: string): void {
      const key = toSessionKey(sessionId);
      patchState(store, {
        historyBySession: updateRecord(store.historyBySession(), key, [
          {
            role: 'system',
            content,
            createdAt: nowUnix(),
            sessionId,
          },
        ]),
      });
    },

    clearSession(sessionId: string): void {
      const key = toSessionKey(sessionId);
      const runSessionMap = { ...store.runSessionMap() };
      for (const [runId, mappedSession] of Object.entries(runSessionMap)) {
        if (mappedSession === sessionId) {
          delete runSessionMap[runId];
        }
      }

      patchState(store, {
        historyBySession: removeRecordKey(store.historyBySession(), key),
        historyRunningRunIdBySession: removeRecordKey(store.historyRunningRunIdBySession(), key),
        inflightBySession: removeRecordKey(store.inflightBySession(), key),
        runSessionMap,
        pendingDraft: store.pendingDraft()?.sessionKey === key ? null : store.pendingDraft(),
      });
    },

    /**
     * 开始草稿（用户发送消息）
     * 步骤：
     * 1. 创建用户消息 + 空服务器占位符到inflightBySession
     * 2. 如果无会话ID，也保存到pendingDraft（待RunStarted后迁移）
     *
     * 特点：消息立即推入UI（optimistic update），等待WebSocket事件填充内容
     */
    beginDraft(payload: DraftPayload): void {
      const key = toSessionKey(payload.sessionId);
      const createdAt = payload.createdAt ?? nowUnix();
      const sessionId = payload.sessionId ?? undefined;

      // 若当前有 pinned 快照（cancel/complete/error 后锁定的状态），在开始新对话时将其
      // 持久化到 historyBySession，然后清除 pinned。
      // 原因：不清除则新消息会 merge 进旧快照（含取消通知等），导致通知消息错位插入新消息之间。
      // 持久化后 historyBySession 包含取消通知，新消息正常追加在其后。
      const hasPinned = store.activePinnedSessionKey() === key && !!store.activePinnedMessages();
      if (hasPinned) {
        patchState(store, {
          historyBySession: updateRecord(store.historyBySession(), key, store.activePinnedMessages()!),
          activePinnedSessionKey: null,
          activePinnedMessages: null,
        });
      }

      const userMessage: ChatMessage = {
        role: 'user',
        content: payload.inputText,
        createdAt,
        sessionId,
        files: payload.files && payload.files.length > 0 ? payload.files.map((file) => ({ ...file })) : undefined,
        runWorkers:
          payload.runWorkers && payload.runWorkers.length > 0
            ? payload.runWorkers.map((w) => ({ ...w }))
            : undefined,
      };
      const agentPlaceholder: ChatMessage = {
        role: 'agent',
        content: '',
        createdAt: createdAt + 1,
        sessionId,
      };
      const currentInflight = store.inflightBySession()[key] ?? [];

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, [...cloneMessages(currentInflight), userMessage, agentPlaceholder]),
        pendingDraft:
          key === NO_SESSION_KEY
            ? {
                sessionKey: key,
                inputText: payload.inputText,
                createdAt,
              }
            : null,
      });
    },

    /**
     * 绑定运行ID到会话
     * 场景：WebSocket收到RunStarted事件，需要知道这个runId属于哪个sessionId
     * 原因：后续的RunContent、RunCompleted等chunks需要路由到正确的会话
     */
    bindRunSession(runId: string, sessionId: string): void {
      patchState(store, {
        runSessionMap: {
          ...store.runSessionMap(),
          [runId]: sessionId,
        },
      });
    },

    migratePendingDraftToSession(sessionId: string, runId?: string): void {
      const targetKey = toSessionKey(sessionId);
      const pending = store.pendingDraft();
      const sourceKey = pending?.sessionKey ?? NO_SESSION_KEY;
      const source = store.inflightBySession()[sourceKey] ?? [];

      if (!source.length) {
        patchState(store, { pendingDraft: null });
        return;
      }

      const migrated = source.map((message) => applySessionToMessage(message, sessionId, runId));
      const target = store.inflightBySession()[targetKey] ?? [];
      const nextInflight = {
        ...store.inflightBySession(),
        [targetKey]: [...cloneMessages(target), ...migrated],
      };

      if (sourceKey !== targetKey) {
        delete nextInflight[sourceKey];
      }

      patchState(store, {
        inflightBySession: nextInflight,
        pendingDraft: null,
      });
    },

    attachRunIdToLatestMainPair(sessionId: string, runId: string): void {
      const key = toSessionKey(sessionId);
      const current = store.inflightBySession()[key] ?? [];
      const next = attachRunIdToLatestMainPair(current, sessionId, runId);

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, next),
        runSessionMap: {
          ...store.runSessionMap(),
          [runId]: sessionId,
        },
      });
    },

    /**
     * 异步任务拉起的新一轮：在 WorkflowStarted 之前写入用户气泡（run_input）和 agent 占位。
     * 已有同 runId 的用户消息时不追加，避免和历史 run_input 重复。
     */
    ensureMailboxTriggeredTurn(sessionId: string, runId: string, inputText: string, createdAt?: unknown): void {
      const text = inputText.trim();
      if (!sessionId || !runId || runId.includes(':') || !text) return;

      const key = toSessionKey(sessionId);
      const history = store.historyBySession()[key] ?? [];
      const inflight = store.inflightBySession()[key] ?? [];
      const pinned = store.activePinnedSessionKey() === key ? (store.activePinnedMessages() ?? []) : [];
      if (hasMailboxUserRun(history, runId) || hasMailboxUserRun(inflight, runId) || hasMailboxUserRun(pinned, runId)) {
        return;
      }

      const created = normalizeCreatedAt(createdAt);
      const userMessage: ChatMessage = {
        role: 'user',
        content: text,
        createdAt: created,
        sessionId,
        runId,
        asyncTaskTriggered: true,
      };
      const next = cloneMessages(inflight);
      const agentIdx = next.findIndex((item) => item.role === 'agent' && !item.parentRunId && item.runId === runId);
      if (agentIdx >= 0) {
        next.splice(agentIdx, 0, userMessage);
      } else if (!hasMainRun(next, runId) && !hasMainRun(history, runId) && !hasMainRun(pinned, runId)) {
        next.push(userMessage, {
          role: 'agent',
          content: '',
          createdAt: created + 1,
          sessionId,
          runId,
        });
      } else {
        next.push(userMessage);
      }

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, next),
        runSessionMap: {
          ...store.runSessionMap(),
          [runId]: sessionId,
        },
      });
    },

    /**
     * 后端自动发起的主 Workflow（无本地 beginDraft，例如 posthook）补一条 agent 占位。
     * 占位只写入事件所属 session 的 inflight 末尾，并带上 runId，供 timeline 原位合并。
     * 该 session 已有此 runId，或 inflight 里还有未绑定的本地草稿时，不追加。
     */
    ensureAutoStartedAgentPlaceholder(sessionId: string, runId: string, createdAt?: unknown): void {
      if (!sessionId || !runId || runId.includes(':')) {
        return;
      }

      const key = toSessionKey(sessionId);
      const history = store.historyBySession()[key] ?? [];
      const inflight = store.inflightBySession()[key] ?? [];
      const pinned =
        store.activePinnedSessionKey() === key ? (store.activePinnedMessages() ?? []) : [];

      if (hasMainRun(history, runId) || hasMainRun(pinned, runId) || hasMainRun(inflight, runId)) {
        return;
      }
      if (inflightHasUnboundMainAgent(inflight)) {
        return;
      }

      const placeholder: ChatMessage = {
        role: 'agent',
        content: '',
        createdAt: normalizeCreatedAt(createdAt),
        sessionId,
        runId,
      };

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, [...cloneMessages(inflight), placeholder]),
        runSessionMap: {
          ...store.runSessionMap(),
          [runId]: sessionId,
        },
      });
    },

    cancelMainRun(sessionId: string, runId?: string, cancelledByUsername?: string): void {
      const key = toSessionKey(sessionId);
      const currentInflight = store.inflightBySession()[key] ?? [];
      const cancelledInflight = markRunTreeCancelled(currentInflight, runId);
      const pinnedBase =
        store.activePinnedSessionKey() === key && store.activePinnedMessages()
          ? store.activePinnedMessages()!
          : (store.historyBySession()[key] ?? []);
      const cancelNotice: ChatMessage | null = cancelledByUsername
        ? {
            role: 'system',
            content: `该会话已被 ${cancelledByUsername} 取消`,
            createdAt: nowUnix(),
            sessionId,
            runId,
          }
        : null;
      const merged = mergeMessages(pinnedBase, cancelledInflight);
      const hasSameRunCancelNotice =
        !!cancelNotice &&
        !!runId &&
        merged.some((msg) => msg.role === 'system' && msg.runId === runId && msg.content === cancelNotice.content);
      const snapshot = cancelNotice && !hasSameRunCancelNotice ? [...merged, cancelNotice] : merged;

      const nextRunMap = { ...store.runSessionMap() };
      if (runId && nextRunMap[runId]) {
        delete nextRunMap[runId];
      }

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, []),
        historyRunningRunIdBySession: updateRecord(store.historyRunningRunIdBySession(), key, null),
        pendingDraft: store.pendingDraft()?.sessionKey === key ? null : store.pendingDraft(),
        runSessionMap: nextRunMap,
        activePinnedSessionKey: toSessionKey(store.activeSessionId()) === key ? key : store.activePinnedSessionKey(),
        activePinnedMessages: toSessionKey(store.activeSessionId()) === key ? snapshot : store.activePinnedMessages(),
      });
    },

    /**
     * 完成主运行
     * 步骤：
     * 1. 将当前的合并消息快照锁定（pinned），保证显示不再变化
     * 2. 清空inflightBySession（不再追加新内容）
     * 3. 清空pendingDraft（已完成，无需迁移）
     *
     * 目的：完成后即使用户切换会话再切回，仍显示完成时的内容（避免结果闪烁）
     */
    completeMainRun(sessionId: string, runId?: string, finalContent?: string): void {
      const key = toSessionKey(sessionId);
      const currentInflight = store.inflightBySession()[key] ?? [];
      const finalizedInflight =
        typeof finalContent === 'string' && finalContent !== ''
          ? finalizeMainContent(currentInflight, sessionId, finalContent)
          : cloneMessages(currentInflight);
      const pinnedBase =
        store.activePinnedSessionKey() === key && store.activePinnedMessages()
          ? store.activePinnedMessages()!
          : (store.historyBySession()[key] ?? []);
      const snapshot = mergeMessages(pinnedBase, finalizedInflight);

      const nextRunMap = { ...store.runSessionMap() };
      if (runId && nextRunMap[runId]) {
        delete nextRunMap[runId];
      }

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, []),
        historyRunningRunIdBySession: updateRecord(store.historyRunningRunIdBySession(), key, null),
        pendingDraft: store.pendingDraft()?.sessionKey === key ? null : store.pendingDraft(),
        runSessionMap: nextRunMap,
        activePinnedSessionKey: toSessionKey(store.activeSessionId()) === key ? key : store.activePinnedSessionKey(),
        activePinnedMessages: toSessionKey(store.activeSessionId()) === key ? snapshot : store.activePinnedMessages(),
      });
    },

    /**
     * 运行失败
     * 步骤：
     * 1. 标记最后一条主消息为错误状态（streamingError=true），UI能显示错误图标
     * 2. 快照锁定当前状态（pinned），显示错误时的完整上下文
     * 3. 清空inflight（停止追加新内容）
     *
     * 意义：错误时也必须保留上下文供用户查看和调试
     */
    failMainRun(sessionId: string, runId?: string, finalContent?: string): void {
      const key = toSessionKey(sessionId);
      const currentInflight = store.inflightBySession()[key] ?? [];
      const erroredInflight =
        typeof finalContent === 'string' && finalContent !== ''
          ? finalizeMainErrorContent(currentInflight, sessionId, finalContent)
          : markLastMainError(currentInflight);
      const pinnedBase =
        store.activePinnedSessionKey() === key && store.activePinnedMessages()
          ? store.activePinnedMessages()!
          : (store.historyBySession()[key] ?? []);
      const snapshot = mergeMessages(pinnedBase, erroredInflight);

      const nextRunMap = { ...store.runSessionMap() };
      if (runId && nextRunMap[runId]) {
        delete nextRunMap[runId];
      }

      patchState(store, {
        inflightBySession: updateRecord(store.inflightBySession(), key, []),
        historyRunningRunIdBySession: updateRecord(store.historyRunningRunIdBySession(), key, null),
        pendingDraft: store.pendingDraft()?.sessionKey === key ? null : store.pendingDraft(),
        runSessionMap: nextRunMap,
        activePinnedSessionKey: toSessionKey(store.activeSessionId()) === key ? key : store.activePinnedSessionKey(),
        activePinnedMessages: toSessionKey(store.activeSessionId()) === key ? snapshot : store.activePinnedMessages(),
      });
    },
  }))
);
