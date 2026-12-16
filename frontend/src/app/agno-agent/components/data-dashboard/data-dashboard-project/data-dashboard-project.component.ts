import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  OnDestroy,
  OnInit,
  TemplateRef,
  ViewChild,
  computed,
  signal,
} from '@angular/core';
import { Subject } from 'rxjs';
import { filter, skip, takeUntil } from 'rxjs/operators';
import { isProjectConfigPageEnabled } from '@config/app.config.helpers';
import {
  DataDashboardService,
  ProjectDeptSummaryItem,
  ProjectGroupTableItem,
  ProjectQuadrantItem,
  ProjectUsageSummary,
  QuadrantLabel,
} from '../../../../services/data-dashboard/data-dashboard.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { DashboardWsService } from '../../../../services/data-dashboard/dashboard-ws.service';
import { DashboardGroupSwitchService } from '../../../../services/data-dashboard/dashboard-group-switch.service';
import { KpiTone, MetricTip } from '../data-dashboard-overview/data-dashboard-overview.component';

type EChartsOptions = Record<string, unknown>;
type SortDir = 'asc' | 'desc';

interface DeptRow {
  name: string;
  groupCount: number;
  groupPenetration: number; // %
  qaUsed: number;
  qaPenetration: number; // %
  totalSessions: number;
  dailyAvgSessions: number;
  activeAgents: number;
  realtimeActiveAgents: number;
  totalTokens: number;
  totalCost: number;
  [key: string]: string | number;
}

interface TeamRow {
  id: string;
  name: string;
  dept: string;
  sessions: number;
  dailyAvgSessions: number;
  activeAgents: number;
  deployedAgents: number;
  totalTokens: number;
  totalCost: number;
  perSessionTokens: number;
  perSessionCost: number;
  avgTurns: number;
  breadth: number;
  depth: number;
  [key: string]: string | number;
}

interface QuadrantPoint {
  id: string;
  name: string;
  dept: string;
  breadth: number;
  depth: number;
  quadrant: QuadrantLabel;
}

interface SummaryCard {
  key: string;
  label: string;
  value: string;
  sub?: { label: string; value: string; tip: MetricTip };
  /** 与底部副信息同一行的额外小字，如「关联需求管理系统工单 xxx」 */
  extraSub?: { label: string; value: string };
  tip: MetricTip;
  tone: KpiTone;
}

/** 四象限颜色映射（按 breadth/depth 与后端中线分界自算） */
const QUADRANT_COLORS: Record<QuadrantLabel, string> = {
  benchmark: '#629bfd', // 标杆项目        breadth≥中线 & depth≥中线 - 蓝
  shallow: '#f59e0b', // 接入后待深化    breadth≥中线 & depth<中线  - 橙
  narrow: '#a78bfa', // 低广度高深度    breadth<中线 & depth≥中线  - 紫
  idle: '#a8a29e', // 待运营推进      breadth<中线 & depth<中线  - 灰
};

/** 中线缺省值（后端 meta 未下发时回退） */
const DEFAULT_MIDLINE = 60;

/** hex 颜色转 rgba（用于象限计数标签的半透明主题色） */
function hexWithAlpha(hex: string, alpha: number): string {
  const r = parseInt(hex.slice(1, 3), 16);
  const g = parseInt(hex.slice(3, 5), 16);
  const b = parseInt(hex.slice(5, 7), 16);
  return `rgba(${r}, ${g}, ${b}, ${alpha})`;
}

/** 前端四象限分类（中线由后端 meta 下发，与后端 Python 逻辑保持一致） */
function classifyQuadrant(breadth: number, depth: number, breadthMid: number, depthMid: number): QuadrantLabel {
  if (breadth >= breadthMid && depth >= depthMid) return 'benchmark';
  if (breadth >= breadthMid) return 'shallow';
  if (depth >= depthMid) return 'narrow';
  return 'idle';
}

@Component({
  selector: 'app-data-dashboard-project',
  templateUrl: './data-dashboard-project.component.html',
  styleUrls: ['./data-dashboard-project.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class DataDashboardProjectComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();

  @ViewChild('deptTableEl') deptTableEl?: ElementRef<HTMLTableElement>;
  @ViewChild('teamTableEl') teamTableEl?: ElementRef<HTMLTableElement>;

  // ============ 加载状态 ============
  loading = true;
  error = false;

  // ============ 总览卡片（接口 summary 字段） ============
  summaryCards: ReadonlyArray<SummaryCard> = [];

  // ============ 原始数据 signal ============
  private readonly rawDeptRows = signal<DeptRow[]>([]);
  private readonly rawTeamRows = signal<TeamRow[]>([]);
  private readonly rawQuadrantPoints = signal<QuadrantPoint[]>([]);

  // ============ 四象限分界中线（由后端 meta 下发） ============
  private readonly breadthMidline = signal<number>(DEFAULT_MIDLINE);
  private readonly depthMidline = signal<number>(DEFAULT_MIDLINE);

  // ============ 部门表 ============
  readonly deptColumns: ReadonlyArray<{
    key: keyof DeptRow;
    label: string;
    unit?: string;
    sortable?: boolean;
    tip?: MetricTip;
  }> = [
    { key: 'name', label: '二级部门' },
    {
      key: 'groupCount',
      label: '接入项目组数',
      sortable: true,
      tip: { meaning: '该部门下已接入 QA Agent 的项目组数量', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'groupPenetration',
      label: '项目组渗透率',
      sortable: true,
      unit: '%',
      tip: {
        meaning: '接入项目组数占该部门总项目组数的比例',
        formula: '接入项目组数 ÷ 部门总项目组数',
        source: 'QA Agent；mtl（总项目组分母）',
      },
    },
    {
      key: 'qaUsed',
      label: '使用 QA 数',
      sortable: true,
      tip: { meaning: '该部门下登录并在 QA Agent 发起过任务的 QA 人数', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'qaPenetration',
      label: 'QA 渗透率',
      sortable: true,
      unit: '%',
      tip: {
        meaning: '使用 QA 人数占该部门 QA 总人数的比例',
        formula: '使用 QA 数 ÷ 部门 QA 总人数',
        source: 'QA Agent；mtl（QA 总人数分母）',
      },
    },
    {
      key: 'totalSessions',
      label: '总 Session 数',
      sortable: true,
      tip: { meaning: '该部门累计发起的 Session 总数', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'dailyAvgSessions',
      label: '日均 Session',
      sortable: true,
      tip: { meaning: '统计周期内该部门平均每日 Session 数量', formula: '总 Session 数 ÷ 统计天数', source: 'QA Agent' },
    },
    {
      key: 'activeAgents',
      label: '活跃 Agent 数',
      sortable: true,
      tip: { meaning: '该部门下本月至少有 1 个 Session 的 Agent 数量', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'realtimeActiveAgents',
      label: '当前实时活跃',
      sortable: true,
      tip: { meaning: '当前时刻该部门下正在运行 Session 的 Agent 数量', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'totalTokens',
      label: '总 Token 成本(百万tokens)',
      sortable: true,
      tip: { meaning: '该部门累计消耗的 Token 量（单位：百万 tokens）', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'totalCost',
      label: '总成本(预估)',
      sortable: true,
      tip: { meaning: '该部门 Token 消耗折算的预估总费用', formula: 'Token 消耗量 × 单价', source: 'QA Agent' },
    },
  ];

  readonly deptSortKey = signal<keyof DeptRow | null>(null);
  readonly deptSortDir = signal<SortDir>('desc');

  readonly sortedDeptRows = computed<ReadonlyArray<DeptRow>>(() => {
    const rows = this.rawDeptRows();
    const key = this.deptSortKey();
    if (!key) return rows;
    const dir = this.deptSortDir() === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      const av = a[key],
        bv = b[key];
      if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir;
      return String(av).localeCompare(String(bv)) * dir;
    });
  });

  // ============ 项目组表 ============
  readonly teamColumns: ReadonlyArray<{
    key: keyof TeamRow;
    label: string;
    sortable?: boolean;
    tip?: MetricTip;
  }> = [
    { key: 'name', label: '项目组' },
    { key: 'dept', label: '二级部门' },
    {
      key: 'sessions',
      label: 'Session 数',
      sortable: true,
      tip: { meaning: '该项目组统计周期内累计发起的 Session 总数', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'dailyAvgSessions',
      label: '日均 Session',
      sortable: true,
      tip: {
        meaning: '统计周期内该项目组平均每日 Session 数量',
        formula: '总 Session 数 ÷ 统计天数',
        source: 'QA Agent',
      },
    },
    {
      key: 'activeAgents',
      label: '活跃 Agent 数',
      sortable: true,
      tip: { meaning: '该项目组本月至少有 1 个 Session 的 Agent 数量', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'totalTokens',
      label: '总 Token 成本(百万tokens)',
      sortable: true,
      tip: { meaning: '该项目组累计消耗的 Token 量（单位：百万 tokens）', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'totalCost',
      label: '总成本(预估)',
      sortable: true,
      tip: {
        meaning: '该项目组 Token 消耗折算的预估总费用',
        formula: 'Token 消耗量 × 单价',
        source: 'QA Agent、LLM 接口',
      },
    },
    {
      key: 'perSessionTokens',
      label: '单 Session 成本(tokens)',
      sortable: true,
      tip: {
        meaning: '该项目组平均每个 Session 消耗的 Token 量',
        formula: '总 Token 消耗 ÷ Session 数',
        source: 'QA Agent',
      },
    },
    {
      key: 'perSessionCost',
      label: '单 Session 成本(预估)',
      sortable: true,
      tip: {
        meaning: '该项目组平均每个 Session 的预估费用',
        formula: '总预估成本 ÷ Session 数',
        source: 'QA Agent',
      },
    },
    {
      key: 'avgTurns',
      label: '平均会话轮数',
      sortable: true,
      tip: { meaning: '该项目组平均每个 Session 的对话轮数', formula: '总对话轮数 ÷ Session 数', source: 'QA Agent' },
    },
  ];

  readonly teamSortKey = signal<keyof TeamRow | null>('sessions');
  readonly teamSortDir = signal<SortDir>('desc');

  readonly sortedTeamRows = computed<ReadonlyArray<TeamRow>>(() => {
    const rows = this.rawTeamRows();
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

  // 供模板用的团队总数（不受排序影响）
  readonly teamCount = computed(() => this.rawTeamRows().length);

  // ============ 项目组切组确认弹框 ============
  /** 弹框中展示的目标项目组名（点击项目组统计表项目组单元格时设置） */
  pendingGroupName = '';
  /** 切组确认弹框内容模板 */
  @ViewChild('groupSwitchTpl', { static: true }) groupSwitchTpl!: TemplateRef<void>;

  // ============ 月份筛选 ============
  /** 可选月份列表（当前月向前推 12 个月） */
  readonly monthOptions: ReadonlyArray<{ value: string; label: string }> = DataDashboardProjectComponent.buildMonthOptions();

  /** 当前选中月份，格式 YYYY-MM */
  selectedMonth: string = this.monthOptions[0].value;

  /** 供模板展示用，格式 YYYY年M月 */
  get selectedMonthLabel(): string {
    return DataDashboardProjectComponent.formatMonthLabel(this.selectedMonth);
  }

  /** 顶部级联选中的范围文案（含尾随空格），无范围时为空串，便于模板直接拼接月份 */
  readonly scopeLabel = computed<string>(() => {
    const dept = this.dashboardService.scopeDepartment();
    const grp = this.dashboardService.scopeGroupName();
    if (dept && grp) return `${dept}/${grp} `;
    if (dept) return `${dept} `;
    // 管理员未选级联 = 全部部门；非管理员无级联，保持空（数据为其本组）
    return this.dashboardService.isScopeAdmin() ? '全部部门 ' : '';
  });

  private static buildMonthOptions(): Array<{ value: string; label: string }> {
    const options: Array<{ value: string; label: string }> = [];
    const start = new Date(2026, 2, 1); // 2026-03
    const now = new Date();
    const end = new Date(now.getFullYear(), now.getMonth(), 1);
    for (let d = new Date(start); d <= end; d.setMonth(d.getMonth() + 1)) {
      const value = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`;
      options.push({ value, label: DataDashboardProjectComponent.formatMonthLabel(value) });
    }
    options.reverse();
    console.log('[ProjectDashboard] monthOptions generated:', options);
    return options;
  }

  private static formatMonthLabel(ym: string): string {
    const [y, m] = ym.split('-');
    return `${y}年${Number(m)}月`;
  }

  onMonthChange(month: string): void {
    console.log('[ProjectDashboard] onMonthChange:', month);
    this.selectedMonth = month;
    this.fetchData();
  }

  // ============ 四象限图 ============
  readonly quadrantOptions = computed<EChartsOptions>(() => this.buildQuadrantOptions(this.rawQuadrantPoints()));

  // ============ 图例（四象限，前端按 breadth/depth 60 分界） ============
  readonly quadrantLegend = [
    { label: '标杆项目', color: QUADRANT_COLORS.benchmark, key: 'benchmark' },
    { label: '接入后待深化', color: QUADRANT_COLORS.shallow, key: 'shallow' },
    { label: '低广度高深度', color: QUADRANT_COLORS.narrow, key: 'narrow' },
    { label: '待运营推进', color: QUADRANT_COLORS.idle, key: 'idle' },
  ] as const;

  constructor(
    private readonly dashboardService: DataDashboardService,
    private readonly userRoleService: UserRoleService,
    private readonly dashboardWsService: DashboardWsService,
    private readonly dashboardGroupSwitchService: DashboardGroupSwitchService,
    private readonly cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    console.log(
      '[ProjectDashboard] init — selectedMonth:',
      this.selectedMonth,
      'options count:',
      this.monthOptions.length,
      'first option:',
      this.monthOptions[0]
    );
    this.fetchData();

    // 项目组切换 → 重新加载（跳过 BehaviorSubject 的初始 undefined + 订阅时的重放值）
    this.userRoleService.selectTeamChange
      .pipe(
        filter((v) => v !== undefined),
        skip(1),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        this.fetchData();
      });

    // 顶部部门级联变更 → 重新加载
    this.dashboardService.scopeChange$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.fetchData();
    });

    // WS 实时更新：仅当推送维度匹配当前 cascader 选中维度时，局部刷新二级部门表的「当前实时活跃」字段
    this.dashboardWsService.start();
    this.dashboardWsService.dashboardUpdate$.pipe(takeUntil(this.destroy$)).subscribe((event) => {
      if (!this.dashboardService.matchesScope(event.scopeType, event.scopeId)) return;
      if (!event.deptActiveAgents) return;
      const map = event.deptActiveAgents;
      const updated = this.rawDeptRows().map((row) =>
        Object.prototype.hasOwnProperty.call(map, row.name) ? { ...row, realtimeActiveAgents: map[row.name] ?? 0 } : row
      );
      this.rawDeptRows.set(updated);
      this.cdr.markForCheck();
    });
  }

  reload(): void {
    this.fetchData();
  }

  // ============ 排序 ============
  sortDept(col: { key: keyof DeptRow; sortable?: boolean }): void {
    if (!col.sortable) return;
    if (this.deptSortKey() === col.key) {
      this.deptSortDir.set(this.deptSortDir() === 'asc' ? 'desc' : 'asc');
    } else {
      this.deptSortKey.set(col.key);
      this.deptSortDir.set('desc');
    }
  }

  sortTeam(col: { key: keyof TeamRow; sortable?: boolean }): void {
    if (!col.sortable) return;
    if (this.teamSortKey() === col.key) {
      this.teamSortDir.set(this.teamSortDir() === 'asc' ? 'desc' : 'asc');
    } else {
      this.teamSortKey.set(col.key);
      this.teamSortDir.set('desc');
    }
  }

  /** 点击项目组统计表项目组单元格：同组不切换，不同组弹确认后切组并跳首页 */
  switchToGroup(group: string): void {
    this.pendingGroupName = group || '';
    this.dashboardGroupSwitchService.confirmAndSwitch(group, this.groupSwitchTpl);
  }

  // ============ 导出 CSV ============
  exportDept(): void {
    this.exportTableToCsv(this.deptTableEl?.nativeElement, 'dept-summary');
  }

  exportTeam(): void {
    this.exportTableToCsv(this.teamTableEl?.nativeElement, 'team-summary');
  }

  // ============ 格式化（部门表通用列） ============
  formatDeptCell(row: DeptRow, key: keyof DeptRow, unit?: string): string {
    const v = row[key];
    if (unit === '%') return `${typeof v === 'number' ? v.toFixed(1) : v}%`;
    if (key === 'totalTokens' && typeof v === 'number') return (v / 1_000_000).toFixed(2);
    if (key === 'totalCost' && typeof v === 'number')
      return `¥${v.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    if (typeof v === 'number') return v.toLocaleString();
    return String(v);
  }

  // ============ trackBy ============
  trackByDeptKey(_: number, c: { key: string }): string {
    return c.key;
  }
  trackByTeamKey(_: number, c: { key: string }): string {
    return c.key;
  }
  trackByDeptRow(_: number, r: DeptRow): string {
    return r.name;
  }
  trackByTeamRow(_: number, r: TeamRow): string {
    return r.id;
  }
  trackByLegend(_: number, l: { key: string }): string {
    return l.key;
  }
  trackBySummary(_: number, c: SummaryCard): string {
    return c.key;
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ============ 请求 ============
  private fetchData(): void {
    this.loading = true;
    this.error = false;
    this.cdr.markForCheck();

    this.dashboardService
      .getProjectUsage(this.selectedMonth)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.breadthMidline.set(res.meta?.breadthMidline ?? DEFAULT_MIDLINE);
          this.depthMidline.set(res.meta?.depthMidline ?? DEFAULT_MIDLINE);
          this.rawDeptRows.set(this.mapDeptRows(res.deptSummary));
          this.rawTeamRows.set(this.mapTeamRows(res.groupTable));
          this.rawQuadrantPoints.set(this.mapQuadrantPoints(res.quadrant));
          this.summaryCards = this.buildSummaryCards(res.summary);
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

  // ============ 数据映射 ============
  private mapDeptRows(list: ProjectDeptSummaryItem[]): DeptRow[] {
    return list.map((d) => ({
      name: d.department ?? '',
      groupCount: d.groupCount ?? 0,
      groupPenetration: d.groupPenetration ?? 0,
      qaUsed: d.qaUsed ?? 0,
      qaPenetration: d.qaPenetration ?? 0,
      totalSessions: d.totalSessions ?? 0,
      dailyAvgSessions: d.dailyAvgSessions ?? 0,
      activeAgents: d.activeAgents ?? 0,
      realtimeActiveAgents: d.realtimeActiveAgents ?? 0,
      totalTokens: d.totalTokens ?? 0,
      totalCost: d.totalCost ?? 0,
    }));
  }

  private mapTeamRows(list: ProjectGroupTableItem[]): TeamRow[] {
    return list.map((g) => ({
      id: String(g.groupId ?? ''),
      name: g.groupName ?? '',
      dept: g.department ?? '',
      sessions: g.sessions ?? 0,
      dailyAvgSessions: g.dailyAvgSessions ?? 0,
      activeAgents: g.activeAgents ?? 0,
      deployedAgents: g.deployedAgents ?? 0,
      totalTokens: g.totalTokens ?? 0,
      totalCost: g.totalCost ?? 0,
      perSessionTokens: g.perSessionTokens ?? 0,
      perSessionCost: g.perSessionCost ?? 0,
      avgTurns: g.avgTurns ?? 0,
      breadth: g.breadth ?? 0,
      depth: g.depth ?? 0,
    }));
  }

  private mapQuadrantPoints(list: ProjectQuadrantItem[]): QuadrantPoint[] {
    const breadthMid = this.breadthMidline();
    const depthMid = this.depthMidline();
    return list.map((q) => ({
      id: String(q.groupId ?? ''),
      name: q.groupName ?? '',
      dept: q.department ?? '',
      breadth: q.breadth ?? 0,
      depth: q.depth ?? 0,
      // 按后端 meta 下发的广度/深度中线重算，与后端 Python 逻辑保持一致
      quadrant: classifyQuadrant(q.breadth ?? 0, q.depth ?? 0, breadthMid, depthMid),
    }));
  }

  // ============ 总览卡片映射 ============
  private buildSummaryCards(s: ProjectUsageSummary | undefined): SummaryCard[] {
    const n = (v: number | undefined) => (v ?? 0).toLocaleString();
    const toM = (v: number | undefined) => ((v ?? 0) / 1_000_000).toFixed(2);
    const cnyW = (v: number | undefined) =>
      `¥${((v ?? 0) / 10000).toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}万`;
    const cny = (v: number | undefined) => `¥${(v ?? 0).toFixed(2)}`;
    return [
      {
        key: 'sessions',
        label: '总Session 数',
        value: n(s?.totalSessions),
        tip: { meaning: '该月份累计发起的 Session 总数', formula: '/', source: 'QA Agent' },
        sub: {
          label: '总对话轮数',
          value: n(s?.totalTurns),
          tip: { meaning: '该月份所有 Session 累计的对话轮数', formula: '/', source: 'QA Agent' },
        },
        extraSub: isProjectConfigPageEnabled('redmine')
          ? { label: '关联Redmine单', value: n(s?.totalIssues) }
          : undefined,
        tone: 'accent',
      },
      {
        key: 'turns',
        label: '总对话轮数',
        value: n(s?.totalTurns),
        tip: { meaning: '该月份所有 Session 累计的对话轮数', formula: '/', source: 'QA Agent' },
        sub: {
          label: 'Session 数',
          value: n(s?.totalSessions),
          tip: { meaning: '该月份累计发起的 Session 总数', formula: '/', source: 'QA Agent' },
        },
        tone: 'success',
      },
      {
        key: 'totalTokens',
        label: '总Token 消耗(百万)',
        value: toM(s?.totalTokens),
        tip: { meaning: '该月份累计消耗的 Token 量（单位：百万 tokens）', formula: '/', source: 'QA Agent' },
        sub: {
          label: '单 Session (百万tokens)',
          value: toM(s?.perSessionTokens),
          tip: {
            meaning: '该月份平均每个 Session 消耗的 Token 量',
            formula: '总 Token ÷ Session 数',
            source: 'QA Agent',
          },
        },
        tone: 'cost',
      },
      {
        key: 'totalCost',
        label: '总成本(预估)',
        value: cnyW(s?.totalCost),
        tip: { meaning: '该月份 Token 消耗折算的预估费用', formula: 'Token 消耗量 × 单价', source: 'QA Agent、LLM 接口' },
        sub: {
          label: '单 Session 预估',
          value: cny(s?.perSessionCost),
          tip: {
            meaning: '该月份平均每个 Session 的预估费用',
            formula: '总预估成本 ÷ Session 数',
            source: 'QA Agent',
          },
        },
        tone: 'cost',
      },
      {
        key: 'perSessionTokens',
        label: '单 Session Token(百万)',
        value: toM(s?.perSessionTokens),
        tip: {
          meaning: '该月份平均每个 Session 消耗的 Token 量（单位：百万 tokens）',
          formula: '总 Token ÷ Session 数',
          source: 'QA Agent',
        },
        sub: {
          label: '总 Token (百万)',
          value: toM(s?.totalTokens),
          tip: { meaning: '该月份累计消耗的 Token 量', formula: '/', source: 'QA Agent' },
        },
        tone: 'cost',
      },
      {
        key: 'perSessionCost',
        label: '单 Session 成本(预估)',
        value: cny(s?.perSessionCost),
        tip: {
          meaning: '该月份平均每个 Session 的预估费用',
          formula: '总预估成本 ÷ Session 数',
          source: 'QA Agent',
        },
        sub: {
          label: '总成本(万)',
          value: cnyW(s?.totalCost),
          tip: { meaning: '该月份 Token 消耗折算的预估费用', formula: 'Token 消耗量 × 单价', source: 'QA Agent、LLM 接口' },
        },
        tone: 'warning',
      },
    ];
  }

  // ============ ECharts 四象限 ============
  private buildQuadrantOptions(points: QuadrantPoint[]): EChartsOptions {
    if (points.length === 0) return {};

    // 中线由后端 meta 下发（广度、深度可不同）
    const xMid = this.breadthMidline();
    const yMid = this.depthMidline();
    // 中线始终居中：轴范围固定为 [0, 2×中线]，两根中线恰好把图均分为四等份
    const xMax = xMid * 2;
    const yMax = yMid * 2;

    const COLOR_SOFT_GRID = 'rgba(0, 0, 0, 0.06)';
    const COLOR_MID_LINE = 'rgba(0, 0, 0, 0.32)';

    // 坐标 clamp 后完全相同的点聚合为一个簇点：避免重叠时只剩一个可见，hover 展开全部成员
    interface ClusterMember {
      name: string;
      dept: string;
      breadth: number;
      depth: number;
    }
    const clusterMap = new Map<string, { value: [number, number]; color: string; members: ClusterMember[] }>();
    for (const p of points) {
      // 离群点（> 2×中线）被钉在边缘：坐标 clamp 到轴上限；members 保留真实值供 tooltip 显示
      const vx = Math.min(p.breadth, xMax);
      const vy = Math.min(p.depth, yMax);
      const key = `${vx}|${vy}`;
      let cluster = clusterMap.get(key);
      if (!cluster) {
        cluster = { value: [vx, vy], color: QUADRANT_COLORS[p.quadrant] ?? QUADRANT_COLORS.idle, members: [] };
        clusterMap.set(key, cluster);
      }
      cluster.members.push({ name: p.name, dept: p.dept, breadth: p.breadth, depth: p.depth });
    }

    const data = Array.from(clusterMap.values()).map((c) => {
      const count = c.members.length;
      return {
        value: c.value,
        name: count > 1 ? `${count} 个项目` : c.members[0].name,
        count,
        itemStyle: { color: c.color, borderColor: '#ffffff', borderWidth: 2 },
        payload: { members: c.members },
      };
    });

    // 各象限项目组计数（按原始未 clamp 分类统计），显示在象限中心
    const quadrantCounts: Record<QuadrantLabel, number> = { benchmark: 0, shallow: 0, narrow: 0, idle: 0 };
    for (const p of points) {
      quadrantCounts[p.quadrant]++;
    }
    const quadrantCountData: { value: [number, number]; count: number; label: { color: string } }[] = [
      { value: [xMid * 1.5, yMid * 1.5], count: quadrantCounts.benchmark, label: { color: hexWithAlpha(QUADRANT_COLORS.benchmark, 0.35) } },
      { value: [xMid * 1.5, yMid * 0.5], count: quadrantCounts.shallow, label: { color: hexWithAlpha(QUADRANT_COLORS.shallow, 0.4) } },
      { value: [xMid * 0.5, yMid * 1.5], count: quadrantCounts.narrow, label: { color: hexWithAlpha(QUADRANT_COLORS.narrow, 0.4) } },
      { value: [xMid * 0.5, yMid * 0.5], count: quadrantCounts.idle, label: { color: hexWithAlpha(QUADRANT_COLORS.idle, 0.45) } },
    ];

    return {
      tooltip: {
        trigger: 'item',
        enterable: true,
        backgroundColor: 'rgba(15, 23, 42, 0.92)',
        borderWidth: 0,
        textStyle: { color: '#ffffff', fontSize: 12 },
        padding: [10, 12],
        extraCssText: 'max-height: 260px; overflow-y: auto;',
        formatter: (params: { data?: { payload?: { members?: ClusterMember[] } } }) => {
          const members = params.data?.payload?.members ?? [];
          if (members.length <= 1) {
            const m = members[0];
            if (!m) return '';
            return `
              <div style="font-weight:600;margin-bottom:4px;">${m.name}</div>
              <div style="opacity:.7;font-size:11px;margin-bottom:6px;">${m.dept}</div>
              <div>接入广度：<strong>${m.breadth}</strong></div>
              <div>使用深度：<strong>${m.depth}</strong></div>`;
          }
          const header = `<div style="font-weight:600;margin-bottom:6px;">${members.length} 个项目重叠（广度 / 深度）</div>`;
          const rows = members
            .map(
              (m) => `
              <div style="display:flex;justify-content:space-between;gap:16px;padding:2px 0;line-height:1.5;">
                <span>${m.name}</span>
                <span style="opacity:.75;white-space:nowrap;">${m.breadth} / ${m.depth}</span>
              </div>`
            )
            .join('');
          return header + rows;
        },
      },
      grid: { left: 0, right: 52, top: 32, bottom: 18, containLabel: true },
      xAxis: {
        type: 'value',
        min: 0,
        max: xMax,
        splitLine: { lineStyle: { color: COLOR_SOFT_GRID } },
        axisLine: { lineStyle: { color: 'rgba(0,0,0,0.08)' } },
        axisTick: { show: false },
        axisLabel: { color: '#a8a29e', fontSize: 11 },
        name: '接入广度',
        nameLocation: 'end',
        nameGap: 8,
        nameTextStyle: { color: '#a8a29e', fontSize: 11 },
      },
      yAxis: {
        type: 'value',
        min: 0,
        max: yMax,
        splitLine: { lineStyle: { color: COLOR_SOFT_GRID } },
        axisLine: { lineStyle: { color: 'rgba(0,0,0,0.08)' } },
        axisTick: { show: false },
        axisLabel: { color: '#a8a29e', fontSize: 11 },
        name: '使用深度',
        nameLocation: 'end',
        nameGap: 8,
        nameTextStyle: { color: '#a8a29e', fontSize: 11 },
      },
      series: [
        {
          type: 'scatter',
          // 簇点按聚合数量放大，腾出空间放数量徽标
          symbolSize: (_value: unknown, params: { data?: { count?: number } }) => {
            const count = params?.data?.count ?? 1;
            if (count >= 10) return 28;
            if (count > 1) return 22;
            return 14;
          },
          data,
          label: {
            show: true,
            position: 'inside',
            color: '#ffffff',
            fontSize: 11,
            fontWeight: 700,
            // 仅多点簇显示数量徽标，单点不显示
            formatter: (params: { data?: { count?: number } }) => {
              const count = params?.data?.count ?? 1;
              return count > 1 ? String(count) : '';
            },
          },
          markLine: {
            symbol: 'none',
            silent: true,
            lineStyle: { color: COLOR_MID_LINE, type: 'solid', width: 2 },
            label: { show: false },
            data: [{ xAxis: xMid }, { yAxis: yMid }],
          },
          markArea: {
            silent: true,
            itemStyle: { color: 'rgba(98, 155, 253, 0.04)' },
            data: [[{ coord: [xMid, yMid] }, { coord: [xMax, yMax] }]],
          },
          emphasis: {
            scale: 1.3,
            itemStyle: { shadowBlur: 12, shadowColor: 'rgba(98, 155, 253, 0.45)' },
          },
        },
        {
          // 象限中心计数标签（静默，不参与 tooltip / hover）
          // symbol 用 1px 透明圆点承载 label（symbol: 'none' 时 label 不渲染）
          type: 'scatter',
          silent: true,
          symbol: 'circle',
          symbolSize: 1,
          itemStyle: { color: 'transparent' },
          data: quadrantCountData,
          label: {
            show: true,
            position: 'inside',
            formatter: (params: { data?: { count?: number } }) => String(params?.data?.count ?? 0),
            fontSize: 22,
            fontWeight: 400,
          },
          z: 1,
        },
      ],
    };
  }

  private exportTableToCsv(table: HTMLTableElement | undefined, filename: string): void {
    if (!table) return;
    const rows = Array.from(table.querySelectorAll('tr')).map((tr) =>
      Array.from(tr.children)
        .map((td) => `"${(td as HTMLElement).innerText.replace(/"/g, '""').trim()}"`)
        .join(',')
    );
    const blob = new Blob(['\ufeff' + rows.join('\n')], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `${filename}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
  }
}
