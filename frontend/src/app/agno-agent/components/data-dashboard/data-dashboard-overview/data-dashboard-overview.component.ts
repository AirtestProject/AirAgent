import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  OnDestroy,
  OnInit,
  TemplateRef,
  ViewChild,
  computed,
  signal,
} from '@angular/core';
import { Router } from '@angular/router';
import { Subject } from 'rxjs';
import { filter, skip, takeUntil } from 'rxjs/operators';
import { EXTERNAL_URLS, hasConfiguredUrl, isProjectConfigPageEnabled, openExternalUrl } from '@config/app.config.helpers';
import {
  DataDashboardService,
  OverviewAgentTop10,
  OverviewDailyTrend,
  OverviewGroupTop10,
  OverviewKpi,
  OverviewResponse,
  TrendRange,
} from '../../../../services/data-dashboard/data-dashboard.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { DashboardWsService } from '../../../../services/data-dashboard/dashboard-ws.service';
import { DashboardGroupSwitchService } from '../../../../services/data-dashboard/dashboard-group-switch.service';

// 避免硬依赖 echarts 类型（ngx-echarts 接受任意 options 对象）
type EChartsOptions = Record<string, unknown>;

export type TrendRangeKey = '1m' | '2m' | '3m' | '6m' | '12m';
export type KpiTone = 'accent' | 'success' | 'warning' | 'cost';

export interface MetricTip {
  meaning: string;
  formula: string;
  source: string;
}

interface KpiCardSub {
  label: string;
  value: string;
  tip: MetricTip;
}

interface KpiCard {
  key: string;
  label: string;
  value: string;
  sub: KpiCardSub;
  /** 与底部「今日 Session」同一行的额外小字，如「关联需求管理系统工单 xxx」 */
  extraSub?: { label: string; value: string };
  tip: MetricTip;
  tone: KpiTone;
  /** 暂无数据，置灰展示 */
  disabled?: boolean;
}

interface TrendRangeItem {
  key: TrendRangeKey;
  label: string;
}

interface TopAgentRow {
  rank: number;
  /** Agent slug（数字员工 worker.name），用于跳转详情精确匹配 */
  agentId: string;
  name: string;
  activeProjects: number;
  todaySessions: number;
  perSessionTokens: number;
  perSessionCost: number;
  status: 'healthy' | 'warning' | 'critical';
  reliability: number;
  successRate: number;
  interventionRate: number;
}

interface TopTeamRow {
  rank: number;
  team: string;
  sessions: number;
  activeAgents: number;
  totalTokens: number;
  monthTotalCost: number;
}

@Component({
  selector: 'app-data-dashboard-overview',
  templateUrl: './data-dashboard-overview.component.html',
  styleUrls: ['./data-dashboard-overview.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class DataDashboardOverviewComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();

  // ============ 加载状态 ============
  loading = true;
  trendLoading = false;
  error = false;

  // ============ KPI 卡 ============
  kpiCards: ReadonlyArray<KpiCard> = [];
  /** 原始 KPI 数据，供 WS 局部更新时 merge */
  private readonly rawKpi = signal<OverviewKpi | null>(null);

  // ============ Trend chart ============
  readonly trendRanges: ReadonlyArray<TrendRangeItem> = [
    { key: '1m', label: '1个月' },
    { key: '2m', label: '2个月' },
    { key: '3m', label: '3个月' },
    { key: '6m', label: '6个月' },
    // { key: '12m', label: '12个月' },
  ];
  readonly activeRange = signal<TrendRangeKey>('1m');

  // 自渲染图例
  readonly legendItems = [
    { label: 'Session 数', color: '#629bfd' },
    { label: '活跃 Agent 数', color: '#22c55e' },
    { label: '峰值并发 Session 数', color: '#f97316' },
  ] as const;

  // 趋势原始数据（切换 range 后重新请求）
  private dailyTrend = signal<OverviewDailyTrend[]>([]);

  readonly chartOptions = computed<EChartsOptions>(() => this.buildChartOptions(this.dailyTrend()));

  // ============ Top10 双表 ============
  private readonly rawTopAgents = signal<ReadonlyArray<TopAgentRow>>([]);
  private readonly rawTopTeams = signal<ReadonlyArray<TopTeamRow>>([]);

  // ============ 项目组切组确认弹框 ============
  /** 弹框中展示的目标项目组名（点击 Top10 项目组单元格时设置） */
  pendingGroupName = '';
  /** 切组确认弹框内容模板 */
  @ViewChild('groupSwitchTpl', { static: true }) groupSwitchTpl!: TemplateRef<void>;

  readonly statusLabelMap: Record<TopAgentRow['status'], string> = {
    healthy: '健康',
    warning: '关注',
    critical: '异常',
  };

  // ============ Top10 表头指标说明 ============
  readonly agentTipMap: Record<string, MetricTip> = {
    activeProjects: { meaning: '该 Agent 今日有 Session 的项目组数量', formula: '/', source: 'QA Agent' },
    todaySessions: { meaning: '该 Agent 今日累计发起的 Session 数量', formula: '/', source: 'QA Agent' },
    perSessionTokens: {
      meaning: '该 Agent 本月平均每个 Session 消耗的 Token 量',
      formula: '该 Agent 本月总 Token ÷ 该 Agent 本月 Session 数',
      source: 'QA Agent',
    },
    perSessionCost: {
      meaning: '该 Agent 本月平均每个 Session 的预估费用',
      formula: '该 Agent 本月总预估成本 ÷ 该 Agent 本月 Session 数',
      source: 'QA Agent',
    },
    successRate: {
      meaning: '该 Agent 本月 Session 中成功完成任务的比例',
      formula: '成功 Session 数 ÷ 总 Session 数',
      source: 'QA Agent',
    },
    interventionRate: {
      meaning: '该 Agent 本月 Session 中触发人工干预的比例',
      formula: '人工干预 Session 数 ÷ 总 Session 数',
      source: 'QA Agent',
    },
  };

  readonly teamTipMap: Record<string, MetricTip> = {
    sessions: { meaning: '该项目组今日累计发起的 Session 数量', formula: '/', source: 'QA Agent' },
    activeAgents: { meaning: '该项目组今日有成功 Session 的 Agent 数量', formula: '/', source: 'QA Agent' },
    totalTokens: {
      meaning: '该项目组本月累计消耗的 Token 量（单位：百万 tokens）',
      formula: '/',
      source: 'QA Agent',
    },
    monthTotalCost: {
      meaning: '该项目组本月 Token 消耗折算的预估费用',
      formula: 'Token 消耗量 × 单价',
      source: 'QA Agent、LLM 接口',
    },
  };

  // Agent 表排序
  readonly agentSortKey = signal<keyof TopAgentRow | null>('activeProjects');
  readonly agentSortDir = signal<'asc' | 'desc'>('desc');

  readonly sortedAgents = computed<ReadonlyArray<TopAgentRow>>(() => {
    const rows = this.rawTopAgents();
    const key = this.agentSortKey();
    if (!key) return rows;
    const dir = this.agentSortDir() === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      const av = a[key],
        bv = b[key];
      if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir;
      return String(av).localeCompare(String(bv)) * dir;
    });
  });

  // 项目组表排序
  readonly teamSortKey = signal<keyof TopTeamRow | null>('sessions');
  readonly teamSortDir = signal<'asc' | 'desc'>('desc');

  readonly sortedTeams = computed<ReadonlyArray<TopTeamRow>>(() => {
    const rows = this.rawTopTeams();
    const key = this.teamSortKey();
    if (!key) return rows;
    const dir = this.teamSortDir() === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      const av = a[key],
        bv = b[key];
      if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir;
      return String(av).localeCompare(String(bv)) * dir;
    });
  });

  constructor(
    private readonly dashboardService: DataDashboardService,
    private readonly userRoleService: UserRoleService,
    private readonly dashboardWsService: DashboardWsService,
    private readonly dashboardGroupSwitchService: DashboardGroupSwitchService,
    private readonly router: Router,
    private readonly cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.fetchOverview(this.activeRange());

    // 项目组切换 → 重新加载（跳过 BehaviorSubject 的初始 undefined + 订阅时的重放值）
    this.userRoleService.selectTeamChange
      .pipe(
        filter((v) => v !== undefined),
        skip(1),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        this.fetchOverview(this.activeRange());
      });

    // 顶部部门级联变更 → 重新加载
    this.dashboardService.scopeChange$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.fetchOverview(this.activeRange());
    });

    // WS 实时更新：仅当推送维度匹配当前 cascader 选中维度时，局部刷新 KPI 字段
    this.dashboardWsService.start();
    this.dashboardWsService.dashboardUpdate$.pipe(takeUntil(this.destroy$)).subscribe((event) => {
      if (!this.dashboardService.matchesScope(event.scopeType, event.scopeId)) return;
      if (!event.overview) return;
      const kpi = this.rawKpi();
      if (!kpi) return;
      const updated: OverviewKpi = {
        ...kpi,
        realtimeSessions: event.overview.realtimeSessions,
        todayPeakSessions: event.overview.todayPeakSessions,
      };
      this.rawKpi.set(updated);
      this.kpiCards = this.buildKpiCards(updated);
      this.cdr.markForCheck();
    });
  }

  selectRange(key: TrendRangeKey): void {
    if (this.activeRange() === key) return;
    this.activeRange.set(key);
    this.fetchTrend(key);
  }

  reload(): void {
    this.fetchOverview(this.activeRange());
  }

  sortAgent(key: keyof TopAgentRow): void {
    if (this.agentSortKey() === key) {
      this.agentSortDir.set(this.agentSortDir() === 'asc' ? 'desc' : 'asc');
    } else {
      this.agentSortKey.set(key);
      this.agentSortDir.set('desc');
    }
  }

  sortTeam(key: keyof TopTeamRow): void {
    if (this.teamSortKey() === key) {
      this.teamSortDir.set(this.teamSortDir() === 'asc' ? 'desc' : 'asc');
    } else {
      this.teamSortKey.set(key);
      this.teamSortDir.set('desc');
    }
  }

  /** 跳转到数字员工页（新开页面），填入搜索词并自动打开该 Agent 详情 */
  goToAgentDetail(agent: TopAgentRow): void {
    if (agent.name === 'test-agent平台Agent') {
      if (hasConfiguredUrl(EXTERNAL_URLS.testAgent.origin)) {
        openExternalUrl(EXTERNAL_URLS.testAgent.origin);
        return;
      }
    }
    const url = this.router.serializeUrl(
      this.router.createUrlTree(['/digital-worker'], {
        queryParams: { dwAgent: agent.agentId, dwName: agent.name },
      })
    );
    window.open(url, '_blank', 'noopener');
  }

  /** 点击 Top10 项目组单元格：同组不切换，不同组弹确认后切组并跳首页 */
  switchToGroup(group: string): void {
    this.pendingGroupName = group || '';
    this.dashboardGroupSwitchService.confirmAndSwitch(group, this.groupSwitchTpl);
  }

  trackByKpi(_: number, k: KpiCard): string {
    return k.key;
  }
  trackByRange(_: number, r: TrendRangeItem): string {
    return r.key;
  }
  trackByLegend(_: number, l: { label: string }): string {
    return l.label;
  }
  trackByAgentRank(_: number, r: TopAgentRow): number {
    return r.rank;
  }
  trackByTeamRank(_: number, r: TopTeamRow): number {
    return r.rank;
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ============ 数据请求 ============
  private fetchOverview(range: TrendRangeKey): void {
    this.loading = true;
    this.error = false;
    this.cdr.markForCheck();

    this.dashboardService
      .getOverview(range as TrendRange)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.applyResponse(res);
          this.loading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.loading = false;
          this.error = true;
          this.cdr.markForCheck();
        },
      });
  }

  /** 仅刷新趋势图，不影响 KPI / Top10 */
  private fetchTrend(range: TrendRangeKey): void {
    this.trendLoading = true;
    this.cdr.markForCheck();

    this.dashboardService
      .getTrend(range as TrendRange)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (trend) => {
          this.dailyTrend.set(trend);
          this.trendLoading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.trendLoading = false;
          this.cdr.markForCheck();
        },
      });
  }

  private applyResponse(res: OverviewResponse): void {
    this.rawKpi.set(res.kpi);
    this.kpiCards = this.buildKpiCards(res.kpi);
    this.rawTopAgents.set(this.buildTopAgents(res.agentTop10));
    this.rawTopTeams.set(this.buildTopTeams(res.groupTop10));
    this.dailyTrend.set(res.dailyTrend);
  }

  // ============ KPI 映射 ============
  private buildKpiCards(kpi: OverviewKpi): KpiCard[] {
    const n = (v: number | undefined) => (v ?? 0).toLocaleString();
    const toM = (v: number | undefined) => ((v ?? 0) / 1_000_000).toFixed(2);
    const cny = (v: number | undefined) => `¥${(v ?? 0).toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    const cnyW = (v: number | undefined) =>
      `¥${((v ?? 0) / 10000).toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}万`;
    return [
      {
        key: 'projects',
        label: '接入团队数',
        value: String(kpi.adoptedTeams ?? 0),
        tip: { meaning: '已接入 QA Agent 的项目组数量', formula: '/', source: 'QA Agent' },
        sub: {
          label: '总项目数',
          value: String(kpi.totalTeams ?? 0),
          tip: { meaning: '已接入 QA Agent 的项目组总数', formula: '/', source: 'QA Agent' },
        },
        tone: 'accent',
      },
      {
        key: 'agents',
        label: '已部署 Agent',
        value: String(kpi.deployedAgents ?? 0),
        tip: { meaning: '已完成部署、可提供服务的 Agent 总数', formula: '/', source: 'QA Agent' },
        sub: {
          label: '本月新增',
          value: String(kpi.newAgentsThisMonth ?? 0),
          tip: { meaning: '本月新完成部署的 Agent 数量', formula: '/', source: 'QA Agent' },
        },
        tone: 'success',
      },
      {
        key: 'todayAgt',
        label: '今日活跃 Agent',
        value: String(kpi.todayActiveAgents ?? 0),
        tip: { meaning: '今日至少成功发起过 1 个 Session 的 Agent 数量', formula: '/', source: 'QA Agent' },
        sub: {
          label: '本月活跃 Agent',
          value: String(kpi.monthActiveAgents ?? 0),
          tip: { meaning: '本月至少发起过 1 个 Session 的 Agent 数量', formula: '/', source: 'QA Agent' },
        },
        tone: 'accent',
      },
      {
        key: 'realtime',
        label: '实时运行 Session',
        value: n(kpi.realtimeSessions),
        tip: { meaning: '当前时刻正在运行中或待人工确认的 Session 数量', formula: '/', source: 'QA Agent' },
        sub: {
          label: '峰值并发',
          value: n(kpi.todayPeakSessions),
          tip: { meaning: '当日实时并发 Session 的历史最高值', formula: '/', source: 'QA Agent' },
        },
        tone: 'warning',
      },
      {
        key: 'cost',
        label: '本月成本 (百万tokens)',
        value: toM(kpi.monthTotalTokens),
        tip: { meaning: '本月累计消耗的 Token 量', formula: '/', source: 'QA Agent' },
        sub: {
          label: '单 Session tokens',
          value: n(kpi.perSessionTokens),
          tip: {
            meaning: '本月平均每个 Session 消耗的 Token 量',
            formula: '本月总 Token 消耗 ÷ 本月 Session 数',
            source: 'QA Agent',
          },
        },
        tone: 'cost',
      },
      {
        key: 'costCny',
        label: '本月成本 (预估)',
        value: cnyW(kpi.monthTotalCost),
        tip: { meaning: '根据本月 Token 消耗量折算的预估费用', formula: 'Token 消耗量 × 单价', source: 'QA Agent、LLM 接口' },
        sub: {
          label: '单 Session 预估',
          value: cny(kpi.perSessionCost),
          tip: {
            meaning: '本月平均每个 Session 的预估费用',
            formula: '本月总预估成本 ÷ 本月 Session 数',
            source: 'QA Agent',
          },
        },
        tone: 'cost',
      },
      {
        key: 'monthSession',
        label: '本月 Session',
        value: n(kpi.monthSessions),
        tip: { meaning: '本月累计发起的 Session 总数', formula: '/', source: 'QA Agent' },
        sub: {
          label: '今日 Session',
          value: n(kpi.todaySessions),
          tip: { meaning: '今日累计发起的 Session 数量', formula: '/', source: 'QA Agent' },
        },
        extraSub: isProjectConfigPageEnabled('redmine')
          ? { label: '关联Redmine单', value: n(kpi.monthIssues) }
          : undefined,
        tone: 'accent',
      },
      {
        key: 'dialogueRounds',
        label: '本月对话轮数',
        value: n(kpi.monthDialogueRounds),
        tip: { meaning: '本月所有 Session 累计的对话轮数', formula: '/', source: 'QA Agent' },
        sub: {
          label: '今日对话轮数',
          value: n(kpi.todayDialogueRounds),
          tip: { meaning: '今日所有 Session 累计的对话轮数', formula: '/', source: 'QA Agent' },
        },
        tone: 'success',
      },
    ];
  }

  // ============ Top10 映射 ============
  private buildTopAgents(list: OverviewAgentTop10[]): TopAgentRow[] {
    return list.map((a, i) => ({
      rank: i + 1,
      agentId: a.agentId,
      name: a.displayName || a.agentId || '',
      activeProjects: a.activeProjects ?? 0,
      todaySessions: a.todaySessions ?? 0,
      perSessionTokens: a.perSessionTokens ?? 0,
      perSessionCost: a.perSessionCost ?? 0,
      status: (['healthy', 'warning', 'critical'].includes(a.status) ? a.status : 'healthy') as TopAgentRow['status'],
      reliability: a.reliability ?? 0,
      successRate: a.successRate ?? 0,
      interventionRate: a.interventionRate ?? 0,
    }));
  }

  private buildTopTeams(list: OverviewGroupTop10[]): TopTeamRow[] {
    return list.map((g, i) => ({
      rank: i + 1,
      team: g.groupName ?? '',
      sessions: g.todaySessions ?? 0,
      activeAgents: g.todayActiveAgents ?? 0,
      totalTokens: g.monthTotalTokens ?? 0,
      monthTotalCost: g.monthTotalCost ?? 0,
    }));
  }

  // ============ ECharts options（从真实 dailyTrend 数据构建） ============
  private buildChartOptions(trend: OverviewDailyTrend[]): EChartsOptions {
    const dates = trend.map((d) => {
      const parts = d.date.split('-');
      return `${parts[1]}/${parts[2]}`;
    });
    const sess = trend.map((d) => d.sessions);
    const agent = trend.map((d) => d.activeAgents);
    const peak = trend.map((d) => d.peakSessions ?? 0);

    const COLOR_BLUE = '#629bfd';
    const COLOR_GREEN = '#22c55e';
    const COLOR_ORANGE = '#f97316';

    return {
      tooltip: {
        trigger: 'axis',
        backgroundColor: 'rgba(15, 23, 42, 0.92)',
        borderWidth: 0,
        textStyle: { color: '#ffffff', fontSize: 12 },
        padding: [10, 12],
        axisPointer: {
          type: 'line',
          lineStyle: { color: 'rgba(0,0,0,0.12)', width: 1, type: 'dashed' },
        },
      },
      legend: { show: false },
      grid: { left: 56, right: 60, top: 36, bottom: 40, containLabel: false },
      xAxis: {
        type: 'category',
        boundaryGap: false,
        data: dates,
        name: '日期',
        nameLocation: 'end',
        nameGap: 24,
        nameTextStyle: { color: '#a8a29e', fontSize: 11 },
        axisLine: { lineStyle: { color: 'rgba(0,0,0,0.08)' } },
        axisTick: { show: false },
        axisLabel: { color: '#78716c', fontSize: 11, hideOverlap: true, margin: 12 },
      },
      yAxis: [
        {
          // 左轴：Session 数
          type: 'value',
          name: 'Session 数',
          nameLocation: 'end',
          nameGap: 8,
          nameTextStyle: { color: COLOR_BLUE, fontSize: 11, align: 'left' },
          splitLine: { lineStyle: { color: 'rgba(0,0,0,0.06)', type: 'dashed' } },
          axisLine: { show: true, lineStyle: { color: COLOR_BLUE, opacity: 0.5 } },
          axisTick: { show: false },
          axisLabel: { color: '#a8a29e', fontSize: 10 },
        },
        {
          // 右轴：活跃 Agent 数 & 每日峰值 Session（量级相近，共轴）
          type: 'value',
          name: '{a|活跃 Agent} / {b|峰值并发}',
          nameLocation: 'end',
          nameGap: 8,
          nameTextStyle: {
            color: '#a8a29e',
            fontSize: 11,
            align: 'right',
            rich: {
              a: { color: COLOR_GREEN },
              b: { color: COLOR_ORANGE },
            },
          },
          position: 'right',
          splitLine: { show: false },
          axisLine: { show: true, lineStyle: { color: COLOR_GREEN, opacity: 0.5 } },
          axisTick: { show: false },
          axisLabel: { color: '#a8a29e', fontSize: 10 },
        },
      ],
      series: [
        {
          name: 'Session 数',
          type: 'line',
          yAxisIndex: 0,
          smooth: true,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 8,
          lineStyle: { color: COLOR_BLUE, width: 2 },
          itemStyle: { color: COLOR_BLUE, borderColor: '#fff', borderWidth: 2 },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: 'rgba(98, 155, 253, 0.22)' },
                { offset: 1, color: 'rgba(98, 155, 253, 0)' },
              ],
            },
          },
          emphasis: { focus: 'series' },
          data: sess,
        },
        {
          name: '活跃 Agent 数',
          type: 'line',
          yAxisIndex: 1,
          smooth: true,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 8,
          lineStyle: { color: COLOR_GREEN, width: 2 },
          itemStyle: { color: COLOR_GREEN, borderColor: '#fff', borderWidth: 2 },
          emphasis: { focus: 'series' },
          data: agent,
        },
        {
          name: '峰值并发 Session 数',
          type: 'line',
          yAxisIndex: 1,
          smooth: true,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 8,
          lineStyle: { color: COLOR_ORANGE, width: 2 },
          itemStyle: { color: COLOR_ORANGE, borderColor: '#fff', borderWidth: 2 },
          emphasis: { focus: 'series' },
          data: peak,
        },
      ],
    };
  }
}
