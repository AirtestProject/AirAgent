import { Injectable, inject } from '@angular/core';
import { FeedbackActionTrailService } from './feedback-action-trail.service';
import { FeedbackHttpTrailService } from './feedback-http-trail.service';
import { WorkflowHistoryRun, WorkflowHistoryRunEvent } from '@domain/workflow';
import { EXTERNAL_URLS } from '@config/app.config.helpers';
import {
  acceptHistoryEvent,
  createHistoryEventFilterCursor,
  HistoryEventFilterCursor,
} from '../../agno-agent/utils/history-event-filter.util';

export const FEEDBACK_SNAPSHOT_GROUP = '_demo';
export const FEEDBACK_SNAPSHOT_DIR = 'Feedback Logs';

/** 快照里的当前路由；无会话时再带上报障人 */
export interface FeedbackSnapshotPageContext {
  pageUrl: string;
  user: {
    id: number | null;
    username: string;
    displayName: string;
  };
}

interface RunSnapshot {
  runId: string;
  /** 最近一次历史响应里、过滤前的事件条数 */
  historyReceivedCount: number;
  /** 历史水位之后新收到的实时帧数（过滤前） */
  liveReceivedCount: number;
  historyEvents: WorkflowHistoryRunEvent[];
  liveEvents: WorkflowHistoryRunEvent[];
  cursor: HistoryEventFilterCursor;
  maxEventIndex: number;
}

interface SessionSnapshot {
  sessionId: string;
  runs: RunSnapshot[];
}

/**
 * 报障用的会话事件快照。只留当前会话，以及切走后仍在跑的会话。
 * 大对象放普通字段，不进变更检测。
 */
@Injectable({
  providedIn: 'root',
})
export class FeedbackSnapshotCacheService {
  private actionTrail = inject(FeedbackActionTrailService);
  private httpTrail = inject(FeedbackHttpTrailService);
  private readonly sessions = new Map<string, SessionSnapshot>();
  private activeSessionId = '';
  /** 切走后仍在 live streaming 的会话 */
  private retainedSessionIds = new Set<string>();

  setActiveSession(sessionId: string, liveSessionIds: readonly string[]): void {
    const nextActive = (sessionId || '').trim();
    this.activeSessionId = nextActive;
    this.retainedSessionIds = new Set(
      liveSessionIds.map((id) => (id || '').trim()).filter((id) => !!id && id !== nextActive)
    );
    for (const id of [...this.sessions.keys()]) {
      if (id !== nextActive && !this.retainedSessionIds.has(id)) {
        this.sessions.delete(id);
      }
    }
  }

  /** 切组或不再需要任何现场时清空 */
  clearAll(): void {
    this.sessions.clear();
    this.retainedSessionIds.clear();
    this.activeSessionId = '';
  }

  /** 后台会话的 run 已结束，现场可以丢掉 */
  drop(sessionId: string): void {
    const id = (sessionId || '').trim();
    if (!id) return;
    this.retainedSessionIds.delete(id);
    this.sessions.delete(id);
  }

  /**
   * 把 getSessionDetail 的 runs 抄进缓存。必须在最新 running run 的 events 被清空之前调用。
   */
  stashHistory(sessionId: string, res: unknown): void {
    const id = (sessionId || '').trim();
    if (!id || !this.accepts(id)) return;

    const existing = this.sessions.get(id);
    const nextRuns: RunSnapshot[] = [];
    const seen = new Set<string>();

    for (const run of extractRuns(res)) {
      const runId = toRunId(run);
      if (!runId || seen.has(runId)) continue;
      seen.add(runId);
      const rawEvents = Array.isArray(run.events) ? run.events : [];
      const previous = existing?.runs.find((item) => item.runId === runId);
      nextRuns.push(this.mergeHistoryRun(runId, rawEvents, previous));
    }

    for (const previous of existing?.runs ?? []) {
      if (!seen.has(previous.runId)) {
        nextRuns.push(previous);
      }
    }

    this.sessions.set(id, { sessionId: id, runs: nextRuns });
  }

  /** 实时帧或 replay payload 里的一条事件。过滤前计数，重复的 event_index 跳过。 */
  ingestLive(sessionId: string, runId: string, event: WorkflowHistoryRunEvent): void {
    const id = (sessionId || '').trim();
    const rid = (runId || '').trim();
    if (!id || !rid || !this.accepts(id)) return;

    let session = this.sessions.get(id);
    if (!session) {
      session = { sessionId: id, runs: [] };
      this.sessions.set(id, session);
    }

    let run = session.runs.find((item) => item.runId === rid);
    if (!run) {
      run = this.emptyRun(rid);
      session.runs.push(run);
    }

    const eventIndex = readEventIndex(event);
    if (eventIndex > 0 && eventIndex <= run.maxEventIndex) return;

    run.liveReceivedCount += 1;
    if (eventIndex > run.maxEventIndex) {
      run.maxEventIndex = eventIndex;
    }
    if (acceptHistoryEvent(event, run.cursor)) {
      run.liveEvents.push({ ...event });
    }
  }

  toSnapshotFile(
    sessionId: string,
    groupName: string | undefined,
    content: string,
    timeline: unknown,
    page?: FeedbackSnapshotPageContext | null,
  ): File {
    const id = (sessionId || '').trim();
    const snap = id ? this.sessions.get(id) : undefined;
    const payload: Record<string, unknown> = {
      version: 1,
      sessionId: id,
      groupName: groupName ?? '',
      content,
      env: resolveFeedbackEnv(),
      capturedAt: new Date().toISOString(),
      runs: (snap?.runs ?? []).map((run) => ({
        runId: run.runId,
        receivedCount: run.historyReceivedCount + run.liveReceivedCount,
        events: [...run.historyEvents, ...run.liveEvents],
      })),
      timeline,
      recentActions: this.actionTrail.snapshot(),
      recentHttp: this.httpTrail.snapshot(),
    };
    if (page?.pageUrl) {
      payload['pageUrl'] = page.pageUrl;
    }
    if (!id && page) {
      payload['user'] = page.user;
    }
    let body: string;
    try {
      body = JSON.stringify(payload, null, 2);
    } catch {
      body = JSON.stringify({ ...payload, timeline: null }, null, 2);
    }
    const fileKey = id || `page-${page?.user.username || 'anon'}`;
    return new File([body], snapshotFileName(fileKey), { type: 'application/json' });
  }

  private accepts(sessionId: string): boolean {
    return sessionId === this.activeSessionId || this.retainedSessionIds.has(sessionId);
  }

  private emptyRun(runId: string): RunSnapshot {
    return {
      runId,
      historyReceivedCount: 0,
      liveReceivedCount: 0,
      historyEvents: [],
      liveEvents: [],
      cursor: createHistoryEventFilterCursor(),
      maxEventIndex: 0,
    };
  }

  private mergeHistoryRun(runId: string, rawEvents: WorkflowHistoryRunEvent[], previous: RunSnapshot | undefined): RunSnapshot {
    const cursor = createHistoryEventFilterCursor();
    const historyEvents: WorkflowHistoryRunEvent[] = [];
    let maxEventIndex = 0;

    for (const event of rawEvents) {
      const eventIndex = readEventIndex(event);
      if (eventIndex > maxEventIndex) maxEventIndex = eventIndex;
      if (!acceptHistoryEvent(event, cursor)) continue;
      historyEvents.push({ ...event });
    }

    const liveEvents: WorkflowHistoryRunEvent[] = [];
    for (const event of previous?.liveEvents ?? []) {
      const eventIndex = readEventIndex(event);
      if (eventIndex > 0 && eventIndex <= maxEventIndex) continue;
      if (eventIndex > maxEventIndex) maxEventIndex = eventIndex;
      acceptHistoryEvent(event, cursor);
      liveEvents.push(event);
    }

    return {
      runId,
      historyReceivedCount: rawEvents.length,
      liveReceivedCount: previous?.liveReceivedCount ?? 0,
      historyEvents,
      liveEvents,
      cursor,
      maxEventIndex,
    };
  }
}

function readEventIndex(event: WorkflowHistoryRunEvent): number {
  const raw = (event as { event_index?: unknown; eventIndex?: unknown }).event_index
    ?? (event as { eventIndex?: unknown }).eventIndex;
  return typeof raw === 'number' && raw > 0 ? raw : 0;
}

function toRunId(run: WorkflowHistoryRun): string {
  const value = run.runId ?? run.run_id;
  return typeof value === 'string' ? value.trim() : '';
}

function extractRuns(res: unknown): WorkflowHistoryRun[] {
  const runs = Array.isArray(res)
    ? res
    : (res as { runs?: unknown[] })?.runs
      ?? (res as { data?: { runs?: unknown[] } })?.data?.runs
      ?? (res != null && typeof res === 'object' ? [res] : []);
  return Array.isArray(runs) ? (runs as WorkflowHistoryRun[]) : [];
}

function snapshotFileName(sessionId: string): string {
  const safe = sessionId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 80) || 'session';
  const now = new Date();
  const pad = (n: number) => String(n).padStart(2, '0');
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}`;
  return `${stamp}-${safe}.json`;
}

/** 仅配置的正式站点域名记为 prod，其余一律 test */
export function resolveFeedbackEnv(): 'test' | 'prod' {
  try {
    if (typeof location !== 'undefined') {
      const prodHost = EXTERNAL_URLS.site.origin ? new URL(EXTERNAL_URLS.site.origin).hostname : '';
      if (prodHost && location.hostname === prodHost) {
        return 'prod';
      }
    }
  } catch {
    // ignore
  }
  return 'test';
}
