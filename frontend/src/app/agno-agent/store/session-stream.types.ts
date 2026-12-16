/**
 * 会话流式消息状态的类型定义和工具函数
 * 
 * 本模块定义了会话级别消息缓冲的核心数据结构：
 * - SessionStreamState: SignalStore的完整状态
 * - DraftPayload: 待发送消息的草稿
 * - PendingDraftRecord: 无会话ID时的临时草稿缓存
 * 
 * 使用场景：
 * 1. 新聊天时，消息先入pending，待RunStarted后迁移到具体会话
 * 2. 多会话间消息隔离，避免切换会话时数据污染
 */

import { ChatMessage, SessionRunWorkerRef } from '../../services/chat/agent-chat-state.service';
import type { ChatMessageFile } from '@domain/chat-file';

export const NO_SESSION_KEY = '__NO_SESSION__';

export interface DraftPayload {
  sessionId: string | null;
  inputText: string;
  files?: ChatMessageFile[];
  /** 本地发送时已知的数字员工（如报障 feedback-analyst），用于气泡展示与内容屏蔽 */
  runWorkers?: SessionRunWorkerRef[];
  createdAt?: number;
}

export interface PendingDraftRecord {
  sessionKey: string;
  inputText: string;
  createdAt: number;
}

export interface SessionStreamState {
  activeSessionId: string | null;
  historyBySession: Record<string, ChatMessage[]>;
  historyRunningRunIdBySession: Record<string, string | null>;
  inflightBySession: Record<string, ChatMessage[]>;
  runSessionMap: Record<string, string>;
  pendingDraft: PendingDraftRecord | null;
  activePinnedSessionKey: string | null;
  activePinnedMessages: ChatMessage[] | null;
}

export function toSessionKey(sessionId: string | null | undefined): string {
  const normalized = typeof sessionId === 'string' ? sessionId.trim() : '';
  return normalized || NO_SESSION_KEY;
}
