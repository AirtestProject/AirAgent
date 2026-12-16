import { Injectable, signal } from '@angular/core';
import { Observable, Subject } from 'rxjs';
import { map } from 'rxjs/operators';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';
import { UserRoleService } from '../core/userRole.service';
import { DashboardScopeType } from './dashboard-ws.service';
import { ApiDepartment } from '@domain/admin-config';

/** GET /agent/stats/overview?trend_range=xxx 返回类型 */
export interface OverviewKpi {
  adoptedTeams: number;
  totalTeams: number;
  deployedAgents: number;
  newAgentsThisMonth: number;
  todayActiveAgents: number;
  monthActiveAgents: number;
  realtimeSessions: number;
  todaySessions: number;
  /** 后端可能暂未返回此字段，前端做 ?? 0 兜底 */
  todayPeakSessions?: number;
  monthSessions: number;
  /** 本月关联需求管理系统工单数量 */
  monthIssues?: number;
  monthTotalTokens: number;
  perSessionTokens: number;
  /** 本月成本（人民币） */
  monthTotalCost?: number;
  /** 单 Session 成本（人民币） */
  perSessionCost?: number;
  /** 今日对话轮数 */
  todayDialogueRounds?: number;
  /** 本月对话轮数 */
  monthDialogueRounds?: number;
}

export interface OverviewByModel {
  model: string;
  tokens: number;
  inputTokens: number;
  outputTokens: number;
}

export interface OverviewTokenUsage {
  totalTokens: number;
  totalInputTokens: number;
  totalOutputTokens: number;
  perSessionTokens: number;
  byModel: OverviewByModel[];
}

export interface OverviewDailyTrend {
  date: string;
  sessions: number;
  activeAgents: number;
  tokens: number;
  inputTokens: number;
  outputTokens: number;
  peakSessions: number;
}

export interface OverviewAgentTop10 {
  agentId: string;
  displayName: string;
  activeProjects: number;
  todaySessions: number;
  perSessionTokens: number;
  /** 单 Session 成本（人民币） */
  perSessionCost?: number;
  status: 'healthy' | 'warning' | 'critical';
  reliability: number;
  successRate: number;
  interventionRate: number;
}

export interface OverviewGroupTop10 {
  groupId: number;
  groupName: string;
  todaySessions: number;
  todayActiveAgents: number;
  monthTotalTokens: number;
  /** 本月总成本（人民币） */
  monthTotalCost?: number;
}

export interface OverviewMeta {
  role: string;
  trendRange: string;
  trendStart: string;
  trendEnd: string;
  monthStart: string;
}

export interface OverviewResponse {
  kpi: OverviewKpi;
  tokenUsage: OverviewTokenUsage;
  dailyTrend: OverviewDailyTrend[];
  agentTop10: OverviewAgentTop10[];
  groupTop10: OverviewGroupTop10[];
  meta: OverviewMeta;
}

export type TrendRange = '1m' | '2m' | '3m' | '6m' | '12m';

// ─────────────────────────────────────────────
// GET /agent/stats/project-usage
// ─────────────────────────────────────────────
export type QuadrantLabel = 'benchmark' | 'shallow' | 'narrow' | 'idle';

export interface ProjectQuadrantItem {
  groupId: number;
  groupName: string;
  department: string;
  breadth: number;
  depth: number;
  quadrant: QuadrantLabel;
}

export interface ProjectGroupTableItem {
  groupId: number;
  groupName: string;
  department: string;
  sessions: number;
  dailyAvgSessions: number;
  avgTurns: number;
  activeAgents: number;
  deployedAgents: number;
  totalTokens: number;
  /** 总成本（人民币） */
  totalCost?: number;
  perSessionTokens: number;
  /** 单 Session 成本（人民币） */
  perSessionCost?: number;
  breadth: number;
  depth: number;
  quadrant: QuadrantLabel;
}

export interface ProjectDeptSummaryItem {
  department: string;
  groupCount: number;
  totalGroups: number;
  groupPenetration: number;
  totalSessions: number;
  dailyAvgSessions: number;
  totalTokens: number;
  /** 总成本（人民币） */
  totalCost?: number;
  activeAgents: number;
  deployedAgents: number;
  realtimeActiveAgents: number;
  qaTotal: number;
  qaUsed: number;
  qaPenetration: number;
}

export interface ProjectUsageMeta {
  period: string;
  earliestDate: string;
  latestDate: string;
  periodStart?: string;
  periodEnd?: string;
  periodDays?: number;
  breadthMidline?: number;
  depthMidline?: number;
}

export interface ProjectUsageSummary {
  totalSessions: number;
  /** 关联需求管理系统工单数量 */
  totalIssues?: number;
  totalTokens: number;
  totalCost: number;
  perSessionTokens: number;
  perSessionCost: number;
  totalTurns: number;
}

export interface ProjectUsageResponse {
  quadrant: ProjectQuadrantItem[];
  groupTable: ProjectGroupTableItem[];
  deptSummary: ProjectDeptSummaryItem[];
  meta: ProjectUsageMeta;
  summary?: ProjectUsageSummary;
}

// ─────────────────────────────────────────────
// GET /agent/stats/agent-usage
// period: today=当天 | week=本周 | month=本月；查历史月用 period=month + month=YYYY-MM
// ─────────────────────────────────────────────
export type AgentUsagePeriod = 'today' | 'week' | 'month';

/** 后端 status 取值（兜底 string） */
export type AgentUsageHealth = 'healthy' | 'warning' | 'critical' | string;

export interface AgentUsageKpi {
  totalDeployed: number;
  activeAgents: number;
  totalSessions: number;
}

export interface AgentUsageAgent {
  agentName: string;
  displayName: string;
  category: string;
  linkedProjects: number;
  activeProjects: number;
  sessions: number;
  calls: number;
  successRate: number;
  avgTurns: number;
  totalTokens: number;
  totalCost: number;
  perSessionCost: number;
  interventionRate: number;
  status: AgentUsageHealth;
}

export interface AgentUsageData {
  kpi: AgentUsageKpi;
  agentList: AgentUsageAgent[];
}

// ─────────────────────────────────────────────
// GET /api/group?only_stats=true
// 当前权限下所有项目组
// ─────────────────────────────────────────────
export interface StatsGroupItem {
  id: number;
  name: string;
  department?: string | null;
  dep4?: string | null;
  appName?: string;
  appIcon?: string;
  primaryQaName?: string;
  primaryQaEmail?: string;
}

/** /api/department 级联选项数据源（一级=department，二级=groups） */
export interface DeptOption {
  department: string;
  groups: string[];
}

/** 单份优化建议报告（GET /evaluate/reports） */
export interface EvalReport {
  id: number;
  worker: number;
  periodType: string;
  periodKey: string;
  reportHtml: string;
  reportUrl: string;
  score: number | null;
  reportData: unknown;
  status: string;
  createdAt: string;
  updatedAt: string;
  periodStart: string;
  periodEnd: string;
}

/** 评测大盘单条记录（GET /evaluate/reports/dashboard） */
export interface EvalDashboardItem {
  workerId: number;
  agent: string;
  category: string;
  owner: string;
  totalScore: number | null;
  itemScores: { name: string; score: number; weight: number }[] | null;
  sessionCount: number;
  hasReport: boolean;
  status: string;
}

/** GET /evaluate/reports/dashboard 请求参数 */
export interface EvalDashboardParams {
  startTime?: string;
  endTime?: string;
  workerId?: number;
  dwName?: string;
  owner?: string;
  category?: number;
}

@Injectable({ providedIn: 'root' })
export class DataDashboardService {
  /** 全局筛选范围：一级目录（部门）。null = 全部 */
  readonly scopeDepartment = signal<string | null>(null);
  /** 全局筛选范围：二级目录（项目组 group_name）。null = 仅选到一级 */
  readonly scopeGroupName = signal<string | null>(null);
  /** 范围变更通知，供各 tab 订阅以重新请求 */
  readonly scopeChange$ = new Subject<void>();

  constructor(
    private http: HttpClientService,
    private userRole: UserRoleService
  ) {}

  /** 是否为可使用部门级联的管理员（系统管理员 / 二级部门管理员） */
  isScopeAdmin(): boolean {
    return this.userRole.isSysAdmin() || this.userRole.isDepartmentAdmin();
  }

  /**
   * 设置全局筛选范围并通知订阅者。
   * @param department 一级目录（部门）；null = 全部
   * @param groupName 二级目录（项目组）；null = 仅选到一级
   */
  setScope(department: string | null, groupName: string | null): void {
    this.scopeDepartment.set(department);
    this.scopeGroupName.set(groupName);
    this.scopeChange$.next();
  }

  /**
   * 当前 cascader 选中维度对应的数据 scope，用于与 WS 推送的 scope 比对。
   * - 管理员：选到项目组 → group；仅选到部门 → department；未选 → platform（全量）
   * - 非管理员：固定看自己当前项目组 → group；无当前组则回退 platform
   */
  getCurrentScope(): { type: DashboardScopeType; id: string } {
    if (this.isScopeAdmin()) {
      const grp = this.scopeGroupName();
      if (grp) return { type: 'group', id: grp };
      const dep = this.scopeDepartment();
      if (dep) return { type: 'department', id: dep };
      return { type: 'platform', id: '' };
    }
    const grp = localStorage.getItem('selectTeam');
    return grp ? { type: 'group', id: grp } : { type: 'platform', id: '' };
  }

  /** WS 推送的维度是否匹配当前 cascader 选中维度（用于过滤实时更新） */
  matchesScope(scopeType: DashboardScopeType, scopeId: string): boolean {
    const cur = this.getCurrentScope();
    return cur.type === scopeType && cur.id === scopeId;
  }

  /**
   * 构造范围筛选参数（department / group_name，HttpClient 自动转 snake_case）。
   * - 管理员：取级联选择；未选 = 全部（不带任何范围参数）。
   * - 非管理员：沿用 localStorage 当前项目组，且不下发 department。
   */
  private buildScopeParams(): Record<string, string> {
    if (this.isScopeAdmin()) {
      const params: Record<string, string> = {};
      const dep = this.scopeDepartment();
      const grp = this.scopeGroupName();
      if (dep) params['department'] = dep;
      if (grp) params['groupName'] = grp;
      return params;
    }
    const groupName = localStorage.getItem('selectTeam');
    return groupName ? { groupName } : {};
  }

  /** GET /api/department → 级联选项数据源（一级=department，二级=groups） */
  getDepartmentOptions(extra = false): Observable<DeptOption[]> {
    const params: Record<string, string | boolean> = {};
    if (extra) params['extra'] = true;
    return this.http.get(`${environment.serverHost}/api/department`, params).pipe(
      map((list: ApiDepartment[]) =>
        (Array.isArray(list) ? list : []).map((d) => ({
          department: d.department,
          groups: Array.isArray(d.groups) ? d.groups : [],
        }))
      )
    );
  }

  getOverview(trendRange: TrendRange = '1m'): Observable<OverviewResponse> {
    const params: Record<string, string> = { trendRange, ...this.buildScopeParams() };
    return this.http.get(`${environment.serverHost}/agent/stats/overview`, params) as Observable<OverviewResponse>;
  }

  /**
   * 仅获取趋势图数据，复用 getOverview 接口但只取 dailyTrend 字段，
   */
  getTrend(trendRange: TrendRange): Observable<OverviewDailyTrend[]> {
    return this.getOverview(trendRange).pipe(map((res) => res.dailyTrend));
  }

  getProjectUsage(month?: string): Observable<ProjectUsageResponse> {
    const params: Record<string, string> = { ...this.buildScopeParams() };
    if (month) params['month'] = month;
    return this.http.get(`${environment.serverHost}/agent/stats/project-usage`, params) as Observable<ProjectUsageResponse>;
  }

  /**
   * GET /agent/stats/agent-usage
   * @param period today=当天 | week=本周 | month=本月
   * @param month  查历史月时传 'YYYY-MM'，需配合 period='month'
   * 范围参数（department / group_name）由全局级联（buildScopeParams）统一注入。
   */
  getAgentUsage(period: AgentUsagePeriod, month?: string): Observable<AgentUsageData> {
    const params: Record<string, string> = { period, format: 'json', ...this.buildScopeParams() };
    if (period === 'month' && month) params['month'] = month;
    return this.http.get(`${environment.serverHost}/agent/stats/agent-usage`, params) as Observable<AgentUsageData>;
  }

  /** GET /api/group?only_stats=true 获取当前权限下所有项目组（返回数组） */
  getStatsGroups(): Observable<StatsGroupItem[]> {
    return this.http.get(`${environment.serverHost}/api/group`, { onlyStats: true }) as Observable<StatsGroupItem[]>;
  }

  /** 评测大盘列表（GET /evaluate/reports/dashboard） */
  getEvalDashboard(params: EvalDashboardParams): Observable<EvalDashboardItem[]> {
    const query: Record<string, string | number> = { ...this.buildScopeParams() };
    if (params.startTime) query['startTime'] = params.startTime;
    if (params.endTime) query['endTime'] = params.endTime;
    if (params.workerId != null) query['workerId'] = params.workerId;
    if (params.dwName) query['dwName'] = params.dwName;
    if (params.owner) query['owner'] = params.owner;
    if (params.category != null) query['category'] = params.category;
    return this.http.get(`${environment.serverHost}/evaluate/reports/dashboard`, query);
  }

  /** 报告历史列表（GET /evaluate/reports） */
  getEvalReports(params: {
    workerId: number;
    startTime?: string;
    endTime?: string;
  }): Observable<EvalReport[]> {
    const query: Record<string, string | number> = { workerId: params.workerId, ...this.buildScopeParams() };
    if (params.startTime) query['startTime'] = params.startTime;
    if (params.endTime) query['endTime'] = params.endTime;
    return this.http.get(`${environment.serverHost}/evaluate/reports`, query);
  }
}
