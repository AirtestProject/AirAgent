import {
  WorkflowTaskStatus,
  WorkflowTaskTabItem,
  WorkflowTaskTabReplySegment,
} from '@domain/workflow';

/** run_content 与 steer 片段展平为纯文本（不含 tool_call）；无则空字符串 */
export function resolveTaskTabPrimaryContent(
  segments: WorkflowTaskTabReplySegment[] | undefined
): string {
  if (!segments?.length) {
    return '';
  }
  return segments
    .map((segment) => {
      if (segment.type === 'run_content') {
        return segment.text;
      }
      if (segment.type === 'steer') {
        return segment.steer.messages
          .map((message, index) => `#${segment.steer.startIndex + index} ${message}`)
          .join('\n');
      }
      return '';
    })
    .filter((part) => part.trim() !== '')
    .join('\n\n');
}

export function migrateTaskTabSegments(tab: WorkflowTaskTabItem): WorkflowTaskTabReplySegment[] {
  if (tab.replySegments?.length) {
    return tab.replySegments.map((segment) =>
      segment.type === 'steer'
        ? { type: 'steer', steer: { ...segment.steer, messages: [...segment.steer.messages] } }
        : { ...segment }
    );
  }
  return [];
}

export function countTaskTabSteerMessages(segments: WorkflowTaskTabReplySegment[]): number {
  return segments.reduce((total, segment) => {
    if (segment.type !== 'steer') {
      return total;
    }
    return total + segment.steer.messages.length;
  }, 0);
}

export function appendTaskTabRunContent(
  segments: WorkflowTaskTabReplySegment[],
  text: string
): WorkflowTaskTabReplySegment[] {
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
export function appendTaskTabReasoning(
  segments: WorkflowTaskTabReplySegment[],
  text: string
): WorkflowTaskTabReplySegment[] {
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

export function appendTaskTabToolCall(
  segments: WorkflowTaskTabReplySegment[],
  toolCallId: string
): WorkflowTaskTabReplySegment[] {
  if (!toolCallId) {
    return segments;
  }
  const last = segments[segments.length - 1];
  if (last?.type === 'tool_call' && last.toolCallId === toolCallId) {
    return segments;
  }
  return [...segments, { type: 'tool_call', toolCallId }];
}

export function appendTaskTabSteer(
  segments: WorkflowTaskTabReplySegment[],
  messages: string[],
  createdAt: number
): WorkflowTaskTabReplySegment[] {
  if (!messages.length) {
    return segments;
  }
  const startIndex = countTaskTabSteerMessages(segments) + 1;
  return [
    ...segments,
    {
      type: 'steer',
      steer: { messages, startIndex, createdAt },
    },
  ];
}

export function hasTaskTabStreamedContent(segments: WorkflowTaskTabReplySegment[] | undefined): boolean {
  if (!segments?.length) {
    return false;
  }
  return segments.some((segment) => {
    if (segment.type === 'run_content') {
      return !!segment.text.trim();
    }
    if (segment.type === 'steer') {
      return segment.steer.messages.length > 0;
    }
    if (segment.type === 'tool_call') {
      return true;
    }
    return false;
  });
}

export function applyTaskTabTerminalContent(
  segments: WorkflowTaskTabReplySegment[],
  status: WorkflowTaskStatus,
  terminalText?: string
): WorkflowTaskTabReplySegment[] {
  const text = typeof terminalText === 'string' && terminalText.trim() !== '' ? terminalText : '';
  if (!text) {
    return segments;
  }

  if (status === 'completed') {
    if (hasTaskTabStreamedContent(segments)) {
      return segments;
    }
    return appendTaskTabRunContent([], text);
  }

  if (status === 'error' || status === 'cancelled') {
    if (hasTaskTabStreamedContent(segments)) {
      return appendTaskTabRunContent(segments, text);
    }
    return appendTaskTabRunContent([], text);
  }

  return segments;
}

export function syncTaskTabFromSegments(
  tab: WorkflowTaskTabItem,
  segments: WorkflowTaskTabReplySegment[]
): WorkflowTaskTabItem {
  const primaryContent = resolveTaskTabPrimaryContent(segments);
  return {
    ...tab,
    replySegments: segments.length > 0 ? segments : undefined,
    summaryText: primaryContent ? primaryContent.slice(0, 120) : tab.summaryText,
  };
}

/** 就地更新 step 上匹配的 task tab 片段（历史重建用） */
export function mutateTaskTabSegmentsInPlace(
  step: {
    taskBundle?: { tabs: WorkflowTaskTabItem[] };
    planTaskCards?: Array<{ planBindingKey: string; taskBundle: { tabs: WorkflowTaskTabItem[] }; updatedAt: number }>;
    updatedAt: number;
  },
  taskRunId: string,
  planBindingKey: string | undefined,
  mutate: (segments: WorkflowTaskTabReplySegment[]) => WorkflowTaskTabReplySegment[],
  tabPatch?: Partial<WorkflowTaskTabItem>
): boolean {
  const location = findTaskTabLocation(step, taskRunId, planBindingKey);
  if (!location) {
    return false;
  }

  const apply = (tab: WorkflowTaskTabItem): WorkflowTaskTabItem => {
    const segments = mutate(migrateTaskTabSegments(tab));
    const synced = syncTaskTabFromSegments(tab, segments);
    return tabPatch ? { ...synced, ...tabPatch } : synced;
  };

  if (location.inPlanCard && location.cardIndex != null) {
    const card = step.planTaskCards![location.cardIndex];
    const tabs = [...card.taskBundle.tabs];
    tabs[location.tabIndex] = apply(tabs[location.tabIndex]);
    step.planTaskCards![location.cardIndex] = {
      ...card,
      taskBundle: { ...card.taskBundle, tabs },
      updatedAt: Math.max(card.updatedAt, tabPatch?.updatedAt ?? card.updatedAt),
    };
    step.updatedAt = Math.max(step.updatedAt, tabPatch?.updatedAt ?? step.updatedAt);
    return true;
  }

  const tabs = [...(step.taskBundle?.tabs ?? [])];
  tabs[location.tabIndex] = apply(tabs[location.tabIndex]);
  step.taskBundle = { ...(step.taskBundle ?? { stepId: '', totalCount: 0, runningCount: 0, completedCount: 0, failedCount: 0, cancelledCount: 0, latestActiveAt: 0, summaryText: '', tabs: [] }), tabs };
  step.updatedAt = Math.max(step.updatedAt, tabPatch?.updatedAt ?? step.updatedAt);
  return true;
}

export function findTaskTabLocation(
  step: { taskBundle?: { tabs: WorkflowTaskTabItem[] }; planTaskCards?: Array<{ planBindingKey: string; taskBundle: { tabs: WorkflowTaskTabItem[] } }> },
  taskRunId: string,
  planBindingKey?: string
): { planBindingKey?: string; tabIndex: number; inPlanCard: boolean; cardIndex?: number } | null {
  if (planBindingKey || taskRunId.includes(':')) {
    for (let cardIndex = 0; cardIndex < (step.planTaskCards ?? []).length; cardIndex++) {
      const card = step.planTaskCards![cardIndex];
      if (planBindingKey && card.planBindingKey !== planBindingKey) {
        continue;
      }
      const tabIndex = card.taskBundle.tabs.findIndex((tab) => tab.runId === taskRunId);
      if (tabIndex >= 0) {
        return { planBindingKey: card.planBindingKey, tabIndex, inPlanCard: true, cardIndex };
      }
    }
  }

  const tabIndex = (step.taskBundle?.tabs ?? []).findIndex((tab) => tab.runId === taskRunId);
  if (tabIndex >= 0) {
    return { tabIndex, inPlanCard: false };
  }
  return null;
}

/** merge 时择优保留 replySegments（与旧 fullText 取长逻辑一致） */
export function preferMergedTaskTabReplySegments(
  existing: WorkflowTaskTabItem,
  incoming: WorkflowTaskTabItem
): WorkflowTaskTabReplySegment[] | undefined {
  const existingPrimary = resolveTaskTabPrimaryContent(existing.replySegments);
  const incomingPrimary = resolveTaskTabPrimaryContent(incoming.replySegments);
  if (incomingPrimary.length >= existingPrimary.length) {
    return incoming.replySegments;
  }
  return existing.replySegments;
}
