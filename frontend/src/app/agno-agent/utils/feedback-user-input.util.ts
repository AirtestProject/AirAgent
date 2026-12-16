import { ChatMessage, SessionRunWorkerRef } from '../../services/chat/agent-chat-state.service';

/** 报障排查数字员工 name；有它时 UI 不展示「快照文件名…」 */
export const FEEDBACK_ANALYST_WORKER_NAME = 'feedback-analyst';

/** 匹配「快照文件名」及其后紧跟的文件名（无空白） */
const SNAPSHOT_FILENAME_RE = /\s*快照文件名\S+/g;

export function hasFeedbackAnalystWorker(
  workers: readonly SessionRunWorkerRef[] | null | undefined,
): boolean {
  return (workers ?? []).some((w) => (w.name || '').trim() === FEEDBACK_ANALYST_WORKER_NAME);
}

export function messageHasFeedbackAnalyst(message: Pick<ChatMessage, 'runWorkers'>): boolean {
  return hasFeedbackAnalystWorker(message.runWorkers);
}

/** 从用户输入里去掉「快照文件名xxx」，仅用于 UI 展示 / 复制 */
export function stripFeedbackSnapshotFilename(content: string): string {
  if (!content || !content.includes('快照文件名')) return content;
  return content.replace(SNAPSHOT_FILENAME_RE, '').replace(/[ \t]+$/g, '');
}

export function displayUserInputForMessage(message: Pick<ChatMessage, 'content' | 'runWorkers'>): string {
  const content = String(message.content ?? '');
  if (!messageHasFeedbackAnalyst(message)) return content;
  return stripFeedbackSnapshotFilename(content);
}
