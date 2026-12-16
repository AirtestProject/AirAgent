import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

export interface L3StageSignal {
  hit: boolean;
  name?: string;
  evidence: string | null;
}

export interface L3AgentCoverageItem {
  satisfied: boolean;
  agentName: string;
  sessionId: string;
  sessionLink: string;
}

export interface L3QualifiedSession {
  signal1?: L3StageSignal;
  signal2?: L3StageSignal;
  signal3?: L3StageSignal;
  agentName: string[];
  sessionId: string;
  durationMs: number;
  invokeTime: string;
  sessionLink: string;
}

export interface L3StageResult {
  level: 'led' | 'involved' | 'none';
  agentName: string | string[];
  sessionId?: string;
  sessionLink?: string;
  outputCount: number;
  durationMs?: number | null;
  lastOutputAt?: string | null;
  executionRatio?: number | null;
  signal1?: L3StageSignal;
  signal2?: L3StageSignal;
  signal3?: L3StageSignal;
  agentCoverage?: L3AgentCoverageItem[];
  qualifiedSessions?: L3QualifiedSession[];
  unqualifiedSessions?: L3QualifiedSession[];
  unsatisfiedAgents?: string[];
}

export interface L3ReasonCondition1 {
  met: boolean;
  executionRatio: number | null;
  detail: string;
}

export interface L3ReasonCondition2 {
  met: boolean;
  stages: Record<string, 'led' | 'not_led' | 'missing'>;
  detail: string;
}

export interface L3ReasonCondition3 {
  met: boolean;
  status: string;
  closedOn: string | null;
  detail: string;
}

export interface L3Reason {
  condition1: L3ReasonCondition1;
  condition2: L3ReasonCondition2;
  condition3?: L3ReasonCondition3;
  summary: string;
}

export interface L3DashboardRelatedUser {
  name: string;
  email?: string;
}

export interface L3DashboardItem {
  id: number;
  redmineId: string;
  redmineUrl: string;
  redmineTitle: string;
  groupName: string;
  relatedUser: L3DashboardRelatedUser[];
  pipelineName: string;
  stageResults: {
    docAnalysis?: L3StageResult;
    caseGeneration?: L3StageResult;
    testExecution?: L3StageResult;
    resultJudgment?: L3StageResult;
  };
  isAgentLed: boolean;
  reason?: L3Reason;
  lastUpdatedAt: string | null;
}

export interface L3DashboardResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: L3DashboardItem[];
}

export interface L3DashboardParams {
  limit: number;
  offset: number;
  [key: string]: string | number | boolean;
}

export interface L3PhaseComparisonEntry {
  led: number;
  involved: number;
  none: number;
  /** 环节已执行总数（led + involved + none） */
  total: number;
  ratio: number;
  /** 分母=上报单数口径：ratioReported = led / totalReported */
  ratioReported: number;
  totalReported: number;
  /** 分母=总单数（预估）口径：ratioAll = led / totalAll */
  ratioAll: number;
  totalAll: number;
}

export interface L3PhaseComparison {
  docAnalysis: L3PhaseComparisonEntry;
  caseGeneration: L3PhaseComparisonEntry;
  testExecution: L3PhaseComparisonEntry;
  resultJudgment: L3PhaseComparisonEntry;
}

export interface L3PipelineStageCount {
  led: number;
  involved: number;
  none: number;
  /** 环节已执行总数（led + involved + none） */
  total: number;
}

export interface L3PipelineStageDistribution {
  docAnalysis: L3PipelineStageCount;
  caseGeneration: L3PipelineStageCount;
  testExecution: L3PipelineStageCount;
  resultJudgment: L3PipelineStageCount;
}

export interface L3PipelineBreakdownItem {
  groupName: string;
  pipelineName: string;
  pipelineTotal: number;
  agentTotal: number;
  agentTotalRatio: number | null;
  l3Total: number;
  l3TotalRatio: number | null;
  /** 是否已认证（后端 is_certified） */
  isCertified?: boolean;
  /** 认证编号（后端 cert_no） */
  certNo?: string | null;
}

/** 需求单漏斗三级数据（后端 funnel；HttpClientService 已把 snake_case 转为 camelCase） */
export interface L3FunnelData {
  /** 全部需求单 */
  total: number;
  /** 纳入管线的需求单（后端 pipeline_named_total） */
  pipelineNamedTotal: number;
  /** 纳入管线中 L3（Agent 主导）的需求单（后端 pipeline_agent_led_total） */
  pipelineAgentLedTotal: number;
}

export interface L3DashboardOverviewResponse {
  funnel: L3FunnelData | null;
  totalRequirements: number;
  agentLedCount: number;
  agentLedRatio: number;
  l3PipelineRatio: number;
  pipelineGrandTotal: number;
  l3PipelineRatioNamed: number;
  agentLedCountNamed: number;
  pipelineGrandTotalNamed: number;
  l3PipelineCount: number;
  namedPipelineCount: number;
  phaseAgentLedCount: number;
  phaseExecutedCount: number;
  phaseAgentLedRatio: number | null;
  humanLedCount: number;
  topHumanLedPhase: string | null;
  phaseComparison: L3PhaseComparison;
  pipelineBreakdown: L3PipelineBreakdownItem[];
}

export interface L3DashboardOverviewParams {
  [key: string]: string | number | boolean;
}

export interface L3SyncPipelineItem {
  groupName: string;
  pipelineName: string;
  period: string;
}

export interface L3CertifiedPipelineItem {
  id: number;
  department: string;
  projectName: string;
  groupName: string;
  pipelineName: string;
  owner: string;
  coreStages: string;
  certNo: string;
  createdAt: string;
  updatedAt: string;
}

export interface L3CertifiedPipelineResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: L3CertifiedPipelineItem[];
}

export interface L3SyncPipelineResponse {
  /** 异步任务 ID，用于匹配 WS l3_pipelines_sync_complete 事件 */
  taskId: string;
}

/** 已屏蔽需求管理系统工单：字段与看板明细一致，仅多 hiddenAt */
export interface L3HiddenTicketItem extends L3DashboardItem {
  hiddenAt: string;
}

export interface L3HiddenTicketResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: L3HiddenTicketItem[];
}

@Injectable({ providedIn: 'root' })
export class L3DashboardService {
  constructor(private http: HttpClientService) {}

  getDashboard(params: L3DashboardParams): Observable<L3DashboardResponse> {
    return this.http.get(`${environment.serverHost}/evaluate/l3/dashboard`, params) as Observable<L3DashboardResponse>;
  }

  getOverview(params: L3DashboardOverviewParams): Observable<L3DashboardOverviewResponse> {
    return this.http.get(`${environment.serverHost}/evaluate/l3/dashboard/overview`, params) as Observable<L3DashboardOverviewResponse>;
  }

  exportPipeline(params: L3DashboardOverviewParams): Observable<Blob> {
    return this.http.getBlob(`${environment.serverHost}/evaluate/l3/dashboard/export-pipeline`, params);
  }

  exportResult(params: L3DashboardOverviewParams): Observable<Blob> {
    return this.http.getBlob(`${environment.serverHost}/evaluate/l3/dashboard/export-result`, params);
  }

  setVisible(groupName: string, ids: number[], visible: boolean): Observable<unknown> {
    return this.http.post(`${environment.serverHost}/evaluate/l3/dashboard/visible`, { groupName, ids, visible });
  }

  syncRatio(ids: number[], groupName: string): Observable<unknown> {
    return this.http.post(`${environment.serverHost}/evaluate/l3/dashboard/sync-ratio`, { ids, groupName });
  }

  syncPipeline(groupName: string, pipelineName: string, period: string): Observable<L3SyncPipelineResponse> {
    return this.syncPipelines([{ groupName, pipelineName, period }]);
  }

  /**
   * 批量同步管线（异步任务）：body 为数组，每项 { groupName, pipelineName, period }（HttpClientService 自动转 snake_case）。
   * 接口仅返回 taskId，完成结果经 stats WS 的 l3_pipelines_sync_complete 事件推送。
   */
  syncPipelines(items: L3SyncPipelineItem[]): Observable<L3SyncPipelineResponse> {
    return this.http.post(`${environment.serverHost}/evaluate/l3/dashboard/sync-pipeline`, items) as Observable<L3SyncPipelineResponse>;
  }

  syncIssueStatus(groupName: string, redmineIds: string[]): Observable<unknown> {
    return this.http.post(`${environment.serverHost}/evaluate/l3/dashboard/sync-issue-status`, { groupName, redmineIds });
  }

  getVersions(groupName: string, period: string | Record<string, string>): Observable<L3Version[]> {
    const params = typeof period === 'string' ? { groupName, period } : { groupName, ...period };
    return this.http.get(`${environment.serverHost}/evaluate/l3/versions`, params) as Observable<L3Version[]>;
  }

  /** 已认证管线分页列表（权限：管理员按 scope 过滤，项目成员传自己的 group_name） */
  getCertifiedPipelines(params: L3DashboardParams): Observable<L3CertifiedPipelineResponse> {
    return this.http.get(`${environment.serverHost}/evaluate/l3/certified-pipelines`, params) as Observable<L3CertifiedPipelineResponse>;
  }

  /** 已屏蔽需求管理系统工单分页列表（参数口径与看板筛选一致，另加 limit / offset） */
  getHiddenTickets(params: L3DashboardParams): Observable<L3HiddenTicketResponse> {
    return this.http.get(`${environment.serverHost}/evaluate/l3/dashboard/hidden`, params) as Observable<L3HiddenTicketResponse>;
  }
}

export interface L3Version {
  id: number;
  name: string;
  effectiveDate: string;
  startDate: string;
  status: string;
  isThisWeek?: boolean;
}
