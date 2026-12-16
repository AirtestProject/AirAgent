import { Injectable } from '@angular/core';
import { Observable, of, Subject, throwError } from 'rxjs';
import { map, switchMap } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

export interface SessionReportIssueFieldGroup {
  project: string;
  tracker: string;
  bugIds: number[];
  fields: unknown;
}

export interface SessionReportBugSummary {
  p0?: number;
  p1?: number;
  p2?: number;
}

export interface SessionReportTokenUsage {
  inputTokens?: number;
  outputTokens?: number;
  totalTokens?: number;
}

export interface SessionReportTestcaseSummary {
  total?: number;
  passed?: number;
  failed?: number;
}

export interface SessionReportOverview {
  bugSummary?: SessionReportBugSummary;
  tokenUsage?: SessionReportTokenUsage;
  testcaseSummary?: SessionReportTestcaseSummary;
}

export interface SessionReportItem {
  id: number;
  sessionId: string;
  report: string;
  /** 报告标题（后端 title），为空时前端按序号兜底 */
  title?: string;
  /** 报告级 testagent 录像地址（video_url） */
  videoUrl?: string;
  createdAt: string;
  updatedAt?: string;
  resultsIsBugCount?: number;
  results?: SessionReportBugResult[];
  overview?: SessionReportOverview;
}

export interface SessionReportBugResult {
  [key: string]: unknown;
  id?: number;
  bug: string;
  reason: string;
  operationStep: string;
  level: string;
  source: string;
  isBug?: boolean;
  type?: string;
  duration?: {
    start: number;
    end: number;
  };
}

export interface TestagentInfo {
  event?: string;
  title?: string;
  status?: string;
  endTime?: string;
  hostname?: string;
  clientId?: string;
  logCount?: number;
  videoUrl?: string;
  projectId?: string;
  sessionId?: string;
  startTime?: string;
  errorCount?: number;
  dashboardUrl?: string;
  warningCount?: number;
  workflowRunId?: string;
  durationSeconds?: number;
}

export interface SessionReportCard {
  sessionId: string;
  testagentSessionId?: string;
  testagentInfo?: TestagentInfo;
  title: string;
  resultsIsBugCount?: number;
  reports: SessionReportItem[];
}

export interface SessionReportPageResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: SessionReportCard[];
}

export interface SessionReportQueryOptions {
  search?: string;
  relatedMe?: boolean;
  createdAfter?: string;
  createdBefore?: string;
  hasBug?: boolean;
  relatedPerson?: string;
  confidenceGte?: number;
  confidenceLte?: number;
}

export interface BugResultItem {
  id: number;
  report: number;
  sessionId: string;
  sessionTitle: string;
  group: number;
  bug: string;
  reason: string;
  operationStep: string;
  type: string;
  level: string;
  source: string;
  duration: Record<string, unknown>;
  isBug: boolean;
  confidence: number | null;
  tickets: Array<{ url: string; issueId: string; createdAt: string }>;
  detail: Record<string, unknown>;
  createdAt: string;
  updatedAt: string;
  updatedBy: number;
}

@Injectable({
  providedIn: 'root'
})
export class SessionReportService {
  private base = (environment.serverHost ?? '').replace(/\/$/, '');

  /**
   * 侧边栏标记是否为 Bug 成功后通知列表页本地同步卡片「已确认BUG」计数。
   * delta：本次净增（标为 bug 为正，标为非 bug 为负）。
   */
  private readonly bugMarkChangedSubject = new Subject<{ sessionId: string; delta: number }>();
  readonly bugMarkChanged$ = this.bugMarkChangedSubject.asObservable();

  constructor(private http: HttpClientService) { }

  /** 标记接口成功后调用，供报告列表卡片本地加减 resultsIsBugCount */
  notifyBugMarkChanged(sessionId: string, delta: number): void {
    const sid = (sessionId || '').trim();
    if (!sid || !delta) return;
    this.bugMarkChangedSubject.next({ sessionId: sid, delta });
  }

  getSessionReports(groupName: string): Observable<SessionReportCard[]> {
    return (this.http.get(`${this.base}/agent/session-report`, { groupName }) as Observable<unknown>).pipe(
      map((res) => this.normalizeToCards(res))
    );
  }

  getSessionReportsPaged(
    groupName: string,
    limit = 10,
    offset = 0,
    options?: SessionReportQueryOptions
  ): Observable<SessionReportPageResponse> {
    const params: Record<string, any> = { groupName, limit, offset };
    const search = (options?.search ?? '').trim();
    if (search) {
      params.search = search;
    }
    if (options?.createdAfter) {
      params.createdAfter = options.createdAfter;
    }
    if (options?.createdBefore) {
      params.createdBefore = options.createdBefore;
    }
    if (options && 'relatedMe' in options) {
      params.relatedMe = options.relatedMe;
    }
    if (options && 'hasBug' in options) {
      params.hasBug = options.hasBug;
    }
    const relatedPerson = (options?.relatedPerson ?? '').trim();
    if (relatedPerson) {
      params.relatedPerson = relatedPerson;
    }
    if (options?.confidenceGte != null) {
      params.confidenceGte = options.confidenceGte;
    }
    if (options?.confidenceLte != null) {
      params.confidenceLte = options.confidenceLte;
    }
    return (this.http.get(`${this.base}/agent/session-report`, params) as Observable<unknown>).pipe(
      map((res) => {
        const obj = (res ?? {}) as Record<string, any>;
        if (Array.isArray(res)) {
          const cards = this.normalizeToCards(res);
          return {
            count: cards.length,
            next: null,
            previous: null,
            results: cards
          };
        }
        const listRaw = (obj.results ?? obj.result ?? obj.items ?? obj.data ?? obj.list ?? []) as unknown;
        const cards = this.normalizeToCards(listRaw);
        return {
          count: Number(obj.count ?? cards.length) || 0,
          next: obj.next != null ? String(obj.next) : null,
          previous: obj.previous != null ? String(obj.previous) : null,
          results: cards
        };
      })
    );
  }

  getSessionReportDetail(groupName: string, sessionId: string, options?: { confidenceGte?: number; confidenceLte?: number }): Observable<SessionReportCard | null> {
    const query: Record<string, unknown> = { groupName, sessionId };
    if (options?.confidenceGte != null) query['confidenceGte'] = options.confidenceGte;
    if (options?.confidenceLte != null) query['confidenceLte'] = options.confidenceLte;
    return (this.http.get(`${this.base}/agent/session-report`, query) as Observable<unknown>).pipe(
      map((res) => {
        if (!res || typeof res !== 'object') {
          return null;
        }

        const obj = res as Record<string, unknown>;
        const reportItems = this.extractReportItems(obj.reports);
        if (!reportItems.length) {
          return null;
        }
        const normalizedReports: SessionReportItem[] = reportItems
          .map((item) => this.normalizeReportItem(item as Record<string, unknown>, String(obj.sessionId ?? '')))
          .sort((a, b) => Date.parse(b.createdAt || '') - Date.parse(a.createdAt || ''));

        return {
          sessionId: String(obj.sessionId ?? ''),
          testagentSessionId: String(obj.testagent_session_id ?? obj.testagentSessionId ?? ''),
          testagentInfo: this.normalizeTestagentInfo(obj.testagentInfo ?? obj.testagent_info),
          title: String(obj.title ?? ''),
          reports: normalizedReports
        };
      })
    );
  }

  submitSessionReportBugMarks(
    reportId: number,
    payload: {
      groupName: string;
      results: SessionReportBugResult[];
    }
  ): Observable<unknown> {
    return this.http.patch(`${this.base}/agent/session-report/${reportId}`, payload);
  }

  /** 标注是否为 Bug */
  markBugResults(payload: {
    groupName: string;
    ids: number[];
    isBug: boolean;
  }): Observable<unknown> {
    return this.http.post(`${this.base}/agent/session-report-result/mark-bug`, payload);
  }

  /**
   *  Bug 标记详情（Patch /agent/session-report-result/{resultId}）
   */
  updateSessionReportResult(
    resultId: number,
    payload: { groupName: string; bug: string; level: string; images?: string[] }
  ): Observable<unknown> {
    return this.http.patch(`${this.base}/agent/session-report-result/${resultId}`, payload);
  }

  /** 获取 Bug 结果列表（分页） */
  getSessionReportResults(params: {
    groupName: string;
    report?: number;
    isBug?: boolean;
    confidenceGte?: number;
    confidenceLte?: number;
    level?: string;
    source?: string;
    hasTicket?: boolean;
    search?: string;
    ordering?: string;
    limit?: number;
    offset?: number;
    createdAfter?: string;
    createdBefore?: string;
    relatedMe?: boolean;
    relatedPerson?: string;
  }): Observable<{ count: number; results: BugResultItem[] }> {
    const query: Record<string, unknown> = { groupName: params.groupName };
    if (params.report != null) query['report'] = params.report;
    if (params.isBug != null) query['isBug'] = params.isBug;
    if (params.confidenceGte != null) query['confidenceGte'] = params.confidenceGte;
    if (params.confidenceLte != null) query['confidenceLte'] = params.confidenceLte;
    if (params.level) query['level'] = params.level;
    if (params.source) query['source'] = params.source;
    if (params.hasTicket != null) query['hasTicket'] = params.hasTicket;
    if (params.search) query['search'] = params.search;
    if (params.ordering) query['ordering'] = params.ordering;
    if (params.limit != null) query['limit'] = params.limit;
    if (params.offset != null) query['offset'] = params.offset;
    if (params.createdAfter) query['createdAfter'] = params.createdAfter;
    if (params.createdBefore) query['createdBefore'] = params.createdBefore;
    if (params.relatedMe) query['relatedMe'] = params.relatedMe;
    if (params.relatedPerson) query['relatedPerson'] = params.relatedPerson;
    return this.http.get(`${this.base}/agent/session-report-result`, query) as Observable<{ count: number; results: BugResultItem[] }>;
  }

  /** 测试报告提单到需求管理系统（按 issue-fields 分组，每组调用一次） */
  submitSessionReportRedmineIssue(payload: {
    groupName: string;
    bugIds: number[];
    project: string;
    tracker: string;
    extras: Record<string, unknown>;
  }): Observable<{ status: string; url: string; issueId: number; createdAt: string; msg?: string }> {
    return this.http.post(`${this.base}/agent/session-report/redmine-issue`, payload).pipe(
      switchMap((res: { status?: string; msg?: unknown }) => {
        if (String(res?.status ?? '').toLowerCase() === 'failed') {
          const raw = res?.msg;
          const msg = typeof raw === 'string' && raw.trim() ? raw.trim() : '提单失败';
          return throwError(() => ({ error: { msg } }));
        }
        return of(res);
      }),
    ) as Observable<{ status: string; url: string; issueId: number; createdAt: string; msg?: string }>;
  }

  /**
   * 按 bug 获取提单字段（POST /agent/session-report/issue-fields）。
   * 后端按 bug 所属项目分组，同一项目的 bug 归为一组；默认值已合入 fields[].default。
   */
  getSessionReportIssueFields(payload: { groupName: string; bugIds: number[] }): Observable<SessionReportIssueFieldGroup[]> {
    return this.http.post(`${this.base}/agent/session-report/issue-fields`, payload) as Observable<SessionReportIssueFieldGroup[]>;
  }

  /** 按结果项多选/全选导出（叠加筛选，无分页） */
  exportSessionReportResultItems(payload: {
    groupName: string;
    selectAll?: boolean;
    ids?: number[];
    report?: number;
    isBug?: boolean;
    confidenceGte?: number;
    confidenceLte?: number;
    level?: string;
    source?: string;
    hasTicket?: boolean;
    search?: string;
    createdAfter?: string;
    createdBefore?: string;
    relatedMe?: boolean;
    relatedPerson?: string;
  }): Observable<Blob> {
    return this.http.postRaw(`${this.base}/agent/session-report-result/export`, payload, undefined, undefined, { responseType: 'blob' }) as Observable<Blob>;
  }

  /** 导出报告维度结果 */
  exportSessionReportResults(payload: {
    groupName: string;
    reportId: number;
    selectAll?: boolean;
    ids?: number[];
    isBug?: boolean;
  }): Observable<Blob> {
    return this.http.postRaw(`${this.base}/agent/session-report/export`, payload, undefined, undefined, { responseType: 'blob' }) as Observable<Blob>;
  }

  /** 获取 BUG 置信度推荐值 */
  getSessionReportConfig(groupName: string): Observable<{ recommendedConfidence: number | null }> {
    return this.http.get(`${this.base}/agent/session-report/config`, { groupName }) as Observable<{ recommendedConfidence: number | null }>;
  }

  private normalizeToCards(input: unknown): SessionReportCard[] {
    if (!Array.isArray(input)) {
      return [];
    }

    // 已是 SessionReportCard[] 结构
    if (input.every((item) => !!item && typeof item === 'object' && this.hasReportsField(item as Record<string, unknown>))) {
      return (input as SessionReportCard[]).map((card) => {
        const raw = card as unknown as Record<string, unknown>;
        const sessionId = String(raw.sessionId ?? '');
        return {
          sessionId,
          testagentSessionId: String(raw.testagent_session_id ?? raw.testagentSessionId ?? ''),
          testagentInfo: this.normalizeTestagentInfo(raw.testagentInfo ?? raw.testagent_info),
          title: String(raw.title ?? ''),
          resultsIsBugCount: this.readNumber(raw.resultsIsBugCount ?? raw.results_is_bug_count ?? raw['results_is_bug_count ']),
          reports: this.extractReportItems(raw.reports)
            .map((report) => this.normalizeReportItem(report as Record<string, unknown>, sessionId))
            .sort((a, b) => Date.parse(b.createdAt || '') - Date.parse(a.createdAt || '')),
        };
      });
    }

    // 接口真实返回：results 为报告项列表，需按 sessionId 聚合为卡片
    const groups = new Map<string, SessionReportItem[]>();
    const testagentSessionIdBySessionId = new Map<string, string>();
    for (const raw of input) {
      if (!raw || typeof raw !== 'object') continue;
      const item = raw as Record<string, unknown>;
      const sessionId = String(item.sessionId ?? '').trim();
      if (!sessionId) continue;
      const testagentSessionId = String(item.testagent_session_id ?? item.testagentSessionId ?? '').trim();

      const reportItem = this.normalizeReportItem(item, sessionId);

      const list = groups.get(sessionId) ?? [];
      list.push(reportItem);
      groups.set(sessionId, list);
      if (testagentSessionId) {
        testagentSessionIdBySessionId.set(sessionId, testagentSessionId);
      }
    }

    return Array.from(groups.entries()).map(([sessionId, reports]) => {
      const sorted = reports.slice().sort((a, b) => Date.parse(b.createdAt || '') - Date.parse(a.createdAt || ''));
      return {
        sessionId,
        testagentSessionId: testagentSessionIdBySessionId.get(sessionId) ?? '',
        testagentInfo: undefined,
        title: `Session ${sessionId.slice(0, 8)}`,
        resultsIsBugCount: undefined,
        reports: sorted
      };
    }).sort((a, b) => {
      const aTime = a.reports[0]?.createdAt ? Date.parse(a.reports[0].createdAt) : 0;
      const bTime = b.reports[0]?.createdAt ? Date.parse(b.reports[0].createdAt) : 0;
      return bTime - aTime;
    });
  }

  private hasReportsField(item: Record<string, unknown>): boolean {
    if (Array.isArray(item.reports)) {
      return true;
    }
    const reports = item.reports;
    return !!reports && typeof reports === 'object' && Array.isArray((reports as Record<string, unknown>).items);
  }

  private extractReportItems(reportsRaw: unknown): unknown[] {
    if (Array.isArray(reportsRaw)) {
      return reportsRaw;
    }
    if (reportsRaw && typeof reportsRaw === 'object') {
      const items = (reportsRaw as Record<string, unknown>).items;
      if (Array.isArray(items)) {
        return items;
      }
    }
    return [];
  }

  private normalizeReportItem(report: Record<string, unknown>, sessionId: string): SessionReportItem {
    const rawResults = Array.isArray(report.results) ? report.results : [];
    return {
      id: Number(report.id ?? 0),
      sessionId: String(report.sessionId ?? sessionId ?? ''),
      report: String(report.report ?? ''),
      title: typeof report.title === 'string' ? report.title.trim() : undefined,
      videoUrl:
        report.videoUrl != null || report.video_url != null
          ? String(report.videoUrl ?? report.video_url)
          : undefined,
      createdAt: String(report.createdAt ?? ''),
      updatedAt: String(report.updatedAt ?? ''),
      resultsIsBugCount: this.readNumber(report.resultsIsBugCount ?? report.results_is_bug_count),
      results: rawResults.filter((row) => !!row && typeof row === 'object') as SessionReportBugResult[],
      overview: this.normalizeOverview(report.overview),
    };
  }

  private normalizeOverview(raw: unknown): SessionReportOverview | undefined {
    if (!raw || typeof raw !== 'object') {
      return undefined;
    }
    const obj = raw as Record<string, unknown>;
    const bugRaw = (obj.bugSummary ?? obj.bug_summary) as Record<string, unknown> | undefined;
    const tokenRaw = (obj.tokenUsage ?? obj.token_usage) as Record<string, unknown> | undefined;
    const testcaseRaw = (obj.testcaseSummary ?? obj.testcase_summary) as Record<string, unknown> | undefined;

    const overview: SessionReportOverview = {};

    if (bugRaw && typeof bugRaw === 'object') {
      overview.bugSummary = {
        p0: bugRaw.p0 != null ? Number(bugRaw.p0) : undefined,
        p1: bugRaw.p1 != null ? Number(bugRaw.p1) : undefined,
        p2: bugRaw.p2 != null ? Number(bugRaw.p2) : undefined,
      };
    }

    if (tokenRaw && typeof tokenRaw === 'object') {
      overview.tokenUsage = {
        inputTokens: this.readNumber(tokenRaw.inputTokens ?? tokenRaw.input_tokens),
        outputTokens: this.readNumber(tokenRaw.outputTokens ?? tokenRaw.output_tokens),
        totalTokens: this.readNumber(tokenRaw.totalTokens ?? tokenRaw.total_tokens),
      };
    }

    if (testcaseRaw && typeof testcaseRaw === 'object') {
      overview.testcaseSummary = {
        total: this.readNumber(testcaseRaw.total),
        passed: this.readNumber(testcaseRaw.passed),
        failed: this.readNumber(testcaseRaw.failed),
      };
    }

    return Object.keys(overview).length ? overview : undefined;
  }

  private readNumber(value: unknown): number | undefined {
    if (value == null || value === '') {
      return undefined;
    }
    const num = Number(value);
    return Number.isFinite(num) ? num : undefined;
  }

  private normalizeTestagentInfo(raw: unknown): TestagentInfo | undefined {
    if (!raw || typeof raw !== 'object') return undefined;
    const obj = raw as Record<string, unknown>;
    return {
      event: obj.event != null ? String(obj.event) : undefined,
      title: obj.title != null ? String(obj.title) : undefined,
      status: obj.status != null ? String(obj.status) : undefined,
      endTime: obj.endTime != null ? String(obj.endTime) : (obj.end_time != null ? String(obj.end_time) : undefined),
      hostname: obj.hostname != null ? String(obj.hostname) : undefined,
      clientId: obj.clientId != null ? String(obj.clientId) : (obj.client_id != null ? String(obj.client_id) : undefined),
      logCount: obj.logCount != null ? Number(obj.logCount) : (obj.log_count != null ? Number(obj.log_count) : undefined),
      videoUrl: obj.videoUrl != null ? String(obj.videoUrl) : (obj.video_url != null ? String(obj.video_url) : undefined),
      projectId: obj.projectId != null ? String(obj.projectId) : (obj.project_id != null ? String(obj.project_id) : undefined),
      sessionId: obj.sessionId != null ? String(obj.sessionId) : (obj.session_id != null ? String(obj.session_id) : undefined),
      startTime: obj.startTime != null ? String(obj.startTime) : (obj.start_time != null ? String(obj.start_time) : undefined),
      errorCount: obj.errorCount != null ? Number(obj.errorCount) : (obj.error_count != null ? Number(obj.error_count) : undefined),
      dashboardUrl: obj.dashboardUrl != null ? String(obj.dashboardUrl) : (obj.dashboard_url != null ? String(obj.dashboard_url) : undefined),
      warningCount: obj.warningCount != null ? Number(obj.warningCount) : (obj.warning_count != null ? Number(obj.warning_count) : undefined),
      workflowRunId: obj.workflowRunId != null ? String(obj.workflowRunId) : (obj.workflow_run_id != null ? String(obj.workflow_run_id) : undefined),
      durationSeconds: obj.durationSeconds != null ? Number(obj.durationSeconds) : (obj.duration_seconds != null ? Number(obj.duration_seconds) : undefined),
    };
  }
}
