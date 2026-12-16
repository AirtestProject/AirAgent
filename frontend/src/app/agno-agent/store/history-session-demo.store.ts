import { Injectable } from '@angular/core';
import { WorkflowHistoryRun, WorkflowHistoryRunEvent } from '@domain/workflow';
import { filterHistoryEvents } from '../utils/history-event-filter.util';

export interface SessionDemoRunData {
  runId: string;
  workflowId: string;
  sessionId: string;
  filteredEvents: WorkflowHistoryRunEvent[];
  rawEventsByIndex: Record<number, WorkflowHistoryRunEvent>;
}

function toTextId(value: unknown): string {
  return typeof value === 'string' ? value.trim() : '';
}

function toRunId(run: WorkflowHistoryRun): string {
  return toTextId(run.runId ?? run.run_id);
}

function toWorkflowId(run: WorkflowHistoryRun): string {
  return toTextId(run.workflowId ?? run.workflow_id) || 'unknown-workflow';
}

function toSessionId(run: WorkflowHistoryRun, fallbackSessionId?: string): string {
  const direct = toTextId(run.sessionId ?? run.session_id);
  if (direct) return direct;

  const events = Array.isArray(run.events) ? run.events : [];
  for (const event of events) {
    const eventSessionId = toTextId(event.sessionId ?? event.session_id);
    if (eventSessionId) return eventSessionId;
  }

  return fallbackSessionId ?? '';
}

function filterEvents(events: WorkflowHistoryRunEvent[]): {
  filteredEvents: WorkflowHistoryRunEvent[];
  rawEventsByIndex: Record<number, WorkflowHistoryRunEvent>;
} {
  return filterHistoryEvents(events);
}

function extractRuns(res: unknown): WorkflowHistoryRun[] {
  const runs = Array.isArray(res)
    ? res
    : (res as { runs?: unknown[] })?.runs
      ?? (res as { memory?: { runs?: unknown[] } })?.memory?.runs
      ?? (res as { data?: { runs?: unknown[] } })?.data?.runs
      ?? (res != null && typeof res === 'object' ? [res] : []);

  return Array.isArray(runs) ? (runs as WorkflowHistoryRun[]) : [];
}

@Injectable({
  providedIn: 'root'
})
export class HistorySessionDemoStore {
  private readonly runsBySessionId: Record<string, SessionDemoRunData[]> = {};

  setSessionRunsFromResponse(sessionId: string, res: unknown): void {
    const runs = extractRuns(res);
    this.runsBySessionId[sessionId] = runs
      .map((run) => {
        const runId = toRunId(run);
        if (!runId) return null;
        const events = Array.isArray(run.events) ? run.events : [];
        const { filteredEvents, rawEventsByIndex } = filterEvents(events);
        return {
          runId,
          workflowId: toWorkflowId(run),
          sessionId: toSessionId(run, sessionId) || sessionId,
          filteredEvents,
          rawEventsByIndex
        } as SessionDemoRunData;
      })
      .filter((item): item is SessionDemoRunData => !!item);
  }

  getRun(sessionId: string, runId: string): SessionDemoRunData | null {
    const items = this.runsBySessionId[sessionId] ?? [];
    return items.find((item) => item.runId === runId) ?? null;
  }
}
