import { WorkflowHistoryRunEvent } from '@domain/workflow';

/** 与历史事件树共用的过滤游标。每个 RunStarted 之后只留第一条 RunContent。 */
export interface HistoryEventFilterCursor {
  inRunStartedScope: boolean;
  keptFirstRunContent: boolean;
}

export function createHistoryEventFilterCursor(): HistoryEventFilterCursor {
  return { inRunStartedScope: false, keptFirstRunContent: false };
}

/**
 * 历史事件树的单条过滤。无 event 名的帧丢掉；RunContent 在 RunStarted 之前丢掉，
 * 每个 RunStarted 之后只留第一条。调用会推进 cursor。
 */
export function acceptHistoryEvent(event: { event?: string }, cursor: HistoryEventFilterCursor): boolean {
  const eventName = typeof event.event === 'string' ? event.event.trim() : '';
  if (!eventName) return false;

  if (eventName === 'RunStarted') {
    cursor.inRunStartedScope = true;
    cursor.keptFirstRunContent = false;
    return true;
  }

  if (eventName === 'RunContent') {
    if (cursor.inRunStartedScope && !cursor.keptFirstRunContent) {
      cursor.keptFirstRunContent = true;
      return true;
    }
    return false;
  }

  return true;
}

export function filterHistoryEvents(events: WorkflowHistoryRunEvent[]): {
  filteredEvents: WorkflowHistoryRunEvent[];
  rawEventsByIndex: Record<number, WorkflowHistoryRunEvent>;
} {
  const cursor = createHistoryEventFilterCursor();
  const filteredEvents: WorkflowHistoryRunEvent[] = [];
  const rawEventsByIndex: Record<number, WorkflowHistoryRunEvent> = {};

  for (const event of events) {
    if (!acceptHistoryEvent(event, cursor)) continue;
    filteredEvents.push(event);
    rawEventsByIndex[filteredEvents.length - 1] = event;
  }

  return { filteredEvents, rawEventsByIndex };
}
