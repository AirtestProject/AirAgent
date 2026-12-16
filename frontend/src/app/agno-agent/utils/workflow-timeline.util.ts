import {
  WorkflowMainAgentReplySegment,
  WorkflowTimelineMessage,
  WorkflowStatus,
} from '@domain/workflow';

/** 事件要求把内容流到主会话，不按子任务 runId 归属 */
export function isStreamToMainChat(metadata?: unknown): boolean {
  if (!metadata || typeof metadata !== 'object') {
    return false;
  }
  const presentation = (metadata as Record<string, unknown>)['presentation'];
  if (!presentation || typeof presentation !== 'object') {
    return false;
  }
  const record = presentation as Record<string, unknown>;
  return record['stream_to_main_chat'] === true || record['streamToMainChat'] === true;
}

/** 判定是否为编排 Main Agent 的主 workflow run 事件 */
export function isMainAgentRun(
  agentId?: string,
  agentName?: string,
  taskRunId?: string,
  metadata?: unknown
): boolean {
  if (isStreamToMainChat(metadata)) {
    return true;
  }
  if (taskRunId && taskRunId.includes(':')) {
    return false;
  }
  if (agentId === 'main-agent') {
    return true;
  }
  return typeof agentName === 'string' && agentName.trim() === 'Main Agent';
}

export function extractSteerMessagesFromPayload(payload: unknown): string[] {
  if (!payload || typeof payload !== 'object') {
    return [];
  }
  const record = payload as Record<string, unknown>;
  const raw = record['steer_messages'] ?? record['steerMessages'];
  if (!Array.isArray(raw)) {
    return [];
  }
  return raw.filter((item): item is string => typeof item === 'string' && item.trim() !== '');
}

export function countMainAgentSteerMessages(segments: WorkflowMainAgentReplySegment[] | undefined): number {
  if (!segments?.length) {
    return 0;
  }
  return segments.reduce((total, segment) => {
    if (segment.type !== 'steer') {
      return total;
    }
    return total + segment.steer.messages.length;
  }, 0);
}

export function appendRunContentToSegments(
  segments: WorkflowMainAgentReplySegment[],
  text: string
): WorkflowMainAgentReplySegment[] {
  if (!text) {
    return segments;
  }
  const next = [...segments];
  const last = next[next.length - 1];
  if (last?.type === 'run_content') {
    next[next.length - 1] = { type: 'run_content', text: last.text + text };
  } else {
    next.push({ type: 'run_content', text });
  }
  return next;
}

/** 连续纯 reasoning 合并为同一窗口；遇到非 reasoning 片段后再次写入会新开窗口（封口） */
export function appendReasoningToSegments(
  segments: WorkflowMainAgentReplySegment[],
  text: string
): WorkflowMainAgentReplySegment[] {
  if (!text) {
    return segments;
  }
  const next = [...segments];
  const last = next[next.length - 1];
  if (last?.type === 'reasoning') {
    next[next.length - 1] = { type: 'reasoning', text: last.text + text };
  } else {
    next.push({ type: 'reasoning', text });
  }
  return next;
}

export function appendSteerToSegments(
  segments: WorkflowMainAgentReplySegment[],
  messages: string[],
  createdAt: number
): WorkflowMainAgentReplySegment[] {
  if (!messages.length) {
    return segments;
  }
  const startIndex = countMainAgentSteerMessages(segments) + 1;
  return [
    ...segments,
    {
      type: 'steer',
      steer: { messages, startIndex, createdAt },
    },
  ];
}

/** 追加 HITL 引用片段到主 agent 内容流末尾（按接收顺序；同 hitlId 不重复追加） */
export function appendHitlToSegments(
  segments: WorkflowMainAgentReplySegment[],
  hitlId: string
): WorkflowMainAgentReplySegment[] {
  if (!hitlId) {
    return segments;
  }
  if (segments.some((segment) => segment.type === 'hitl' && segment.hitlId === hitlId)) {
    return segments;
  }
  return [...segments, { type: 'hitl', hitlId }];
}

/**
 * 生成稳定的 HITL 条目 id（直播 / 历史共用）。
 * 优先 remoteHitlId，其次 executorId 列表；禁止使用 Date.now / random。
 */
export function buildStableHitlItemId(params: {
  remoteHitlId?: string | null;
  executorIds?: Array<string | null | undefined>;
  /** 缺少业务 id 时的兜底键（如 `${runId}-${seq}`），禁止时间戳 */
  fallbackKey?: string | null;
}): string {
  const remoteId = params.remoteHitlId?.trim();
  if (remoteId) {
    return `hitl-remote-${remoteId}`;
  }
  const executorIds = (params.executorIds ?? [])
    .map((id) => (id ?? '').trim())
    .filter((id) => !!id)
    .sort();
  if (executorIds.length > 0) {
    return `hitl-main-${executorIds.join('_')}`;
  }
  const fallback = params.fallbackKey?.trim();
  if (fallback) {
    return `hitl-fallback-${fallback}`;
  }
  return 'hitl-unknown';
}

/** 追加 Checkpoint 引用片段到主 agent 内容流末尾（按接收顺序） */
export function appendCheckpointToSegments(
  segments: WorkflowMainAgentReplySegment[],
  checkpointKey: string
): WorkflowMainAgentReplySegment[] {
  if (!checkpointKey) {
    return segments;
  }
  return [...segments, { type: 'checkpoint', checkpointKey }];
}

/** 删除引用指定 hitlId 的片段（external HITL 完成后同步清理） */
export function removeHitlSegment(
  segments: WorkflowMainAgentReplySegment[],
  hitlId: string
): WorkflowMainAgentReplySegment[] {
  if (!hitlId) {
    return segments;
  }
  return segments.filter((s) => !(s.type === 'hitl' && s.hitlId === hitlId));
}

export function flattenMainAgentReplySegments(segments: WorkflowMainAgentReplySegment[] | undefined): string {
  if (!segments?.length) {
    return '';
  }
  return segments
    .map((segment) => {
      if (segment.type === 'run_content') {
        return segment.text;
      }
      if (segment.type === 'reasoning' || segment.type === 'hitl' || segment.type === 'checkpoint') {
        return '';
      }
      return segment.steer.messages
        .map((message, index) => `#${segment.steer.startIndex + index} ${message}`)
        .join('\n');
    })
    .filter((part) => part.trim() !== '')
    .join('\n\n');
}

export function hasMainAgentStreamedContent(segments: WorkflowMainAgentReplySegment[] | undefined): boolean {
  if (!segments?.length) {
    return false;
  }
  return segments.some((segment) => {
    if (segment.type === 'steer') {
      return segment.steer.messages.length > 0;
    }
    if (segment.type === 'hitl' || segment.type === 'checkpoint') {
      return false;
    }
    // run_content / reasoning
    return !!segment.text?.trim();
  });
}

/** 主会话区展示正文：优先 main-agent 有序片段，否则 WorkflowCompleted */
export function resolveWorkflowReplyContent(
  timeline: Pick<WorkflowTimelineMessage, 'mainAgentReplySegments' | 'finalContent'>
): string {
  const fromSegments = flattenMainAgentReplySegments(timeline.mainAgentReplySegments);
  if (fromSegments.trim() !== '') {
    return fromSegments;
  }
  return timeline.finalContent ?? '';
}

/** 终态事件写入 timeline：与 WorkflowCompleted 互斥；error/cancel 可追加在 RunContent 后 */
export function applyWorkflowTerminalContent(
  timeline: WorkflowTimelineMessage,
  status: WorkflowStatus,
  terminalText?: string
): void {
  const text = typeof terminalText === 'string' && terminalText !== '' ? terminalText : '';
  if (!text) {
    return;
  }

  if (hasMainAgentStreamedContent(timeline.mainAgentReplySegments)) {
    if (status === 'error' || status === 'cancelled') {
      timeline.mainAgentReplySegments = appendRunContentToSegments(timeline.mainAgentReplySegments ?? [], text);
    }
    return;
  }

  if (status === 'completed' || status === 'error' || status === 'cancelled') {
    timeline.finalContent = text;
  }
}

export function hasDisplayableMainAgentReply(
  timeline: Pick<WorkflowTimelineMessage, 'mainAgentReplySegments' | 'finalContent'> | undefined
): boolean {
  if (!timeline) {
    return false;
  }
  if (hasMainAgentStreamedContent(timeline.mainAgentReplySegments)) {
    return true;
  }
  return resolveWorkflowReplyContent(timeline).trim() !== '';
}

/** 解析事件 created_at / createdAt（Unix 秒），无有效值时不回落到 Date.now()。 */
export function parseEventCreatedAtUnix(input: unknown): number | undefined {
  if (typeof input === 'number' && Number.isFinite(input)) {
    return Math.floor(input);
  }

  if (typeof input === 'string' && input.trim() !== '') {
    const asNumber = Number(input);
    if (Number.isFinite(asNumber)) {
      return Math.floor(asNumber);
    }

    const ms = Date.parse(input);
    if (!Number.isNaN(ms)) {
      return Math.floor(ms / 1000);
    }
  }

  return undefined;
}

/**
 * 历史重建：run.events 从末尾向前取第一条带 created_at 的事件时间；
 * 若均无则使用 run 级 createdAt。
 */
export function resolveRunUpdatedAtFromHistoryEvents(events: unknown[] | undefined, runCreatedAt: number): number {
  const arr = Array.isArray(events) ? events : [];
  for (let i = arr.length - 1; i >= 0; i--) {
    const raw = arr[i] as Record<string, unknown>;
    const parsed = parseEventCreatedAtUnix(raw?.['created_at'] ?? raw?.['createdAt']);
    if (parsed != null) {
      return parsed;
    }
  }
  return runCreatedAt;
}

/**
 * 直播：用当前收到的 WS 事件的 created_at 覆盖 timeline.updatedAt（无 created_at 则保持原值）。
 */
export function applyTimelineUpdatedAtFromLatestEvent(
  timeline: WorkflowTimelineMessage,
  createdAtInput: unknown
): void {
  const parsed = parseEventCreatedAtUnix(createdAtInput);
  if (parsed != null) {
    timeline.updatedAt = parsed;
  }
}
