import { ChangeDetectionStrategy, Component, ElementRef, OnDestroy, OnInit, TemplateRef, ViewChild, computed, signal } from '@angular/core';
import { Router } from '@angular/router';
import { Subject, debounceTime, distinctUntilChanged } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import {
  AgentUsageAgent,
  AgentUsageData,
  AgentUsagePeriod,
  DataDashboardService,
  EvalDashboardItem,
  EvalReport,
  StatsGroupItem,
} from '../../../../services/data-dashboard/data-dashboard.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { MetricTip } from '../data-dashboard-overview/data-dashboard-overview.component';
import { EXTERNAL_URLS, hasConfiguredUrl, openExternalUrl } from '@config/app.config.helpers';
import { DigitalWorkerService } from '../../../../services/digital-worker/digital-worker.service';
import { DwCategory } from '@domain/digital-worker/digital-worker.types';
import { NzModalService } from 'ng-zorro-antd/modal';

export type TimePreset = 'today' | 'week' | 'month' | 'history';
export type AgentHealth = 'healthy' | 'watch' | 'failed' | 'no-data';
type SortKey = 'linkedTeams' | 'activeTeams' | 'calls' | 'successRate' | 'avgRounds' | 'totalCost' | 'perSessionCost';
type SortDir = 'asc' | 'desc';

export interface EvalSubScore {
  name: string;
  score: number | null;
  weight: number;
}

export interface EvalRow {
  id: string;       // workerId 转字符串
  workerId: number;
  agent: string;    // display_name
  color: string;    // UI 着色，本地分配
  category: string;
  owner: string;
  totalScore: number | null;
  sessions: number;
  itemScores: EvalSubScore[] | null;
  hasReport: boolean;
  status: string;
}

interface HiveAgent {
  id: string;
  name: string;
  role: string;
  color: string;
  sessions: number;
  present: boolean; // 是否在当前筛选范围内
}

interface HiveCellVM {
  key: string;
  agentId: string | null;
  agentName: string | null;
  sessions: number;
  color: string;
  opacity: number;
  inactive: boolean;
  centerGap: boolean;
  filled: boolean;
}

interface HiveLabelVM {
  agentId: string;
  shortLabel: string; // TEST / BUG / TROU ...
  agentName: string;
  sessionsText: string;
  leftPct: number;
  topPct: number;
}

interface AgentRow {
  id: string;
  name: string;
  role: string; // 后端 category
  color: string;
  linkedTeams: number; // linked_projects
  activeTeams: number; // active_projects
  calls: number; // calls 调用次数
  sessions: number; // sessions（蜂巢面积）
  successRate: number;
  avgRounds: number; // avg_turns
  totalCost: number;
  perSessionCost: number;
  interventionRate: number;
  totalTokens: number; // total_tokens（暂存，未上表）
  status: AgentHealth;
  [key: string]: string | number;
}

interface MonthOption {
  val: string; // YYYY-MM
  label: string; // YYYY年M月
}

interface TableColumn {
  key: keyof AgentRow;
  label: string;
  sortable?: boolean;
  lockTag?: string; // 表头锁标识，如「全量」
  /** 指标说明气泡内容；提供后在表头渲染 app-metric-tip-icon */
  tip?: MetricTip;
  /** 自定义 tooltip 模板（如健康度的分级说明）；提供时优先于 tip */
  customTipTpl?: 'status';
}

// 蜂巢 zones：环绕中心节点的对称布局（上3 / 左2 / 右2 / 下3），
// 中心列 cols 12-21 × rows 10-20 留空给 center 节点，任何 zone 不得侵入。
const ZONES: ReadonlyArray<{ x: number; y: number; w: number; h: number }> = [
  // 上排 3
  { x: 2, y: 2, w: 8, h: 6 }, // 上-左
  { x: 13, y: 2, w: 8, h: 6 }, // 上-中
  { x: 24, y: 2, w: 8, h: 6 }, // 上-右
  // 中段左右各 2（中心让位给 center 节点）
  { x: 2, y: 10, w: 7, h: 5 }, // 左-上
  { x: 25, y: 10, w: 7, h: 5 }, // 右-上
  { x: 2, y: 16, w: 7, h: 5 }, // 左-下
  { x: 25, y: 16, w: 7, h: 5 }, // 右-下
  // 下排 3
  { x: 2, y: 23, w: 8, h: 6 }, // 下-左
  { x: 13, y: 23, w: 8, h: 6 }, // 下-中
  { x: 24, y: 23, w: 8, h: 6 }, // 下-右
];

const GRID_COLS = 34;
const GRID_ROWS = 31;

/** Agent 颜色调色板（按返回顺序循环分配，保证同一组数据颜色稳定） */
const AGENT_PALETTE: ReadonlyArray<string> = [
  '#2D95CF',
  '#5BB24C',
  '#2FB2BD',
  '#F5A142',
  '#7B8FA0',
  '#8E67B5',
  '#E6C84F',
  '#5976D6',
  '#759FF7',
  '#13C2C2',
];

/** 后端 health_status → 前端健康度枚举（按后端状态展示，后端无状态才算无数据） */
function mapHealth(status: string): AgentHealth {
  if (!status) return 'no-data';
  switch (status) {
    case 'healthy':
      return 'healthy';
    case 'warning':
    case 'watch':
      return 'watch';
    case 'critical':
    case 'failed':
    case 'error':
      return 'failed';
    default:
      return 'watch';
  }
}

@Component({
  selector: 'app-data-dashboard-agent',
  templateUrl: './data-dashboard-agent.component.html',
  styleUrls: ['./data-dashboard-agent.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class DataDashboardAgentComponent implements OnInit, OnDestroy {
  @ViewChild('agentTableEl') agentTableEl?: ElementRef<HTMLTableElement>;
  @ViewChild('reportHistoryTpl') reportHistoryTpl?: TemplateRef<void>;

  private readonly destroy$ = new Subject<void>();

  // ============ 静态配置 ============
  readonly timePresets: ReadonlyArray<{ key: TimePreset; label: string }> = [
    { key: 'today', label: '当天' },
    { key: 'week', label: '当周' },
    { key: 'month', label: '当月' },
    { key: 'history', label: '历史月' },
  ];

  readonly chips: ReadonlyArray<{ label: string; key: 'color' | 'area' }> = [
    { key: 'color', label: '颜色 = Agent 类型' },
    { key: 'area', label: '面积 = Session  数' },
  ];

  /** 已结束的自然月（不含当前进行中的月），最早只到数据下限月 */
  readonly historyMonthOptions: ReadonlyArray<MonthOption> = (() => {
    const now = new Date();
    // 业务数据最早只到该月，更早的月份不展示
    const MIN_HISTORY_MONTH = new Date(2026, 2, 1); // 2026-03
    const opts: MonthOption[] = [];
    // 从最近一个已结束的自然月往回，直到下限月（含）
    let cursor = new Date(now.getFullYear(), now.getMonth() - 1, 1);
    while (cursor >= MIN_HISTORY_MONTH) {
      const val = `${cursor.getFullYear()}-${String(cursor.getMonth() + 1).padStart(2, '0')}`;
      opts.push({ val, label: `${cursor.getFullYear()}年${cursor.getMonth() + 1}月` });
      cursor = new Date(cursor.getFullYear(), cursor.getMonth() - 1, 1);
    }
    return opts;
  })();

  readonly tableColumns: ReadonlyArray<TableColumn> = [
    { key: 'name', label: 'Agent' },
    { key: 'role', label: '类型' },
    {
      key: 'linkedTeams',
      label: '关联项目组数',
      sortable: true,
      lockTag: '全量',
      tip: { meaning: '部署该 Agent 的项目组（可用态）总数', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'activeTeams',
      label: '使用项目组数',
      sortable: true,
      tip: { meaning: '统计周期内实际调用过该 Agent 的项目组数量', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'calls',
      label: '调用次数',
      sortable: true,
      tip: { meaning: '统计周期内该 Agent 被调用（发起 Session）的总次数', formula: '/', source: 'QA Agent' },
    },
    {
      key: 'successRate',
      label: '成功率',
      sortable: true,
      tip: {
        meaning: '统计周期内该 Agent Session 成功完成任务的比例',
        formula: '成功 Session 数 ÷ 总 Session 数',
        source: 'QA Agent',
      },
    },
    {
      key: 'avgRounds',
      label: '平均轮数',
      sortable: true,
      tip: {
        meaning: '统计周期内该 Agent 平均每个 Session 的对话轮数',
        formula: '总对话轮数 ÷ Session 数',
        source: 'QA Agent',
      },
    },
    {
      key: 'totalCost',
      label: '总成本',
      sortable: true,
      tip: {
        meaning: '统计周期内该 Agent 累计 Token 消耗折算的预估费用',
        formula: 'Token 消耗量 × 单价',
        source: 'QA Agent、LLM 接口',
      },
    },
    {
      key: 'perSessionCost',
      label: '单 Session 成本',
      sortable: true,
      tip: {
        meaning: '统计周期内该 Agent 平均每个 Session 的预估费用',
        formula: '总预估成本 ÷ Session 数',
        source: 'QA Agent',
      },
    },
    {
      key: 'interventionRate',
      label: '人工干预率',
      tip: {
        meaning: '统计周期内该 Agent 触发人工干预的 Session 比例',
        formula: '人工干预 Session 数 ÷ 总 Session 数',
        source: 'QA Agent',
      },
    },
    { key: 'status', label: '健康度', customTipTpl: 'status' },
  ];

  readonly statusMeta: Record<AgentHealth, { label: string; cls: string }> = {
    healthy: { label: '健康', cls: 'dd-pill--healthy' },
    watch: { label: '关注', cls: 'dd-pill--busy' },
    failed: { label: '异常', cls: 'dd-pill--failed' },
    'no-data': { label: '无数据', cls: 'dd-pill--muted' },
  };

  // ============ 远端数据 ============
  readonly groups = signal<ReadonlyArray<StatsGroupItem>>([]);
  private readonly usage = signal<AgentUsageData | null>(null);
  readonly loading = signal(true);
  readonly errored = signal(false);

  // ============ 筛选状态（项目组范围由顶部部门级联接管） ============
  readonly filterTeamGroup = signal<string | null>(null); // 当前生效 group_name，null = 未选二级
  /** 仅选到一级部门时的部门名（用于「当前口径」展示） */
  readonly scopeDeptLabel = signal<string | null>(null);
  readonly filterTimePreset = signal<TimePreset>('week'); // 默认当周
  readonly filterHistoryMonth = signal<string | null>(null); // 'YYYY-MM'
  readonly monthPickerOpen = signal(false);
  readonly sortKey = signal<SortKey | null>(null);
  readonly sortDir = signal<SortDir>('desc');
  readonly highlightedAgentId = signal<string | null>(null);

  /** 防止 groups / userInfo 双触发导致重复请求 */
  private lastFetchKey = '';
  /** 防止 groups / userInfo 双触发导致评测大盘重复请求 */
  private lastEvalFetchKey = '';

  constructor(
    private readonly dashboard: DataDashboardService,
    private readonly userRole: UserRoleService,
    private readonly router: Router,
    private readonly dwService: DigitalWorkerService,
    private readonly modal: NzModalService
  ) { }

  // ============ 派生：筛选口径 ============
  readonly effectiveTeamGroupName = computed<string>(() => {
    const name = this.filterTeamGroup();
    if (name) {
      const g = this.groups().find((g) => g.name === name);
      return g?.appName || name;
    }
    // 仅选到一级部门时展示部门名；都未选则「全部项目组」
    return this.scopeDeptLabel() || '全部项目组';
  });

  /**
   * 顶部级联选中范围文案（含尾随空格），与项目页 hint 口径一致：
   * 部门+组 → `部门/组 `；仅部门 → `部门 `；都未选 → `''`。
   * 用于 hint 与项目页对齐，避免 appName 与级联原始值混用导致格式不一。
   */
  readonly scopeLabel = computed<string>(() => {
    const dept = this.dashboard.scopeDepartment();
    const grp = this.dashboard.scopeGroupName();
    if (dept && grp) return `${dept}/${grp} `;
    if (dept) return `${dept} `;
    // 管理员未选级联 = 全部部门；非管理员无级联，保持空（数据为其本组）
    return this.dashboard.isScopeAdmin() ? '全部部门 ' : '';
  });

  /** 当前生效项目组名首字（蜂巢中心 badge） */
  readonly effectiveBadge = computed<string>(() => this.effectiveTeamGroupName().charAt(0));

  readonly timePresetLabel = computed<string>(() => {
    const p = this.filterTimePreset();
    if (p === 'history') return this.monthLabel(this.filterHistoryMonth());
    return ({ today: '当天', week: '当周', month: '当月' } as const)[p];
  });

  /** 历史月按钮文案：选中后展示具体月份 */
  readonly historyButtonLabel = computed<string>(() => {
    if (this.filterTimePreset() === 'history' && this.filterHistoryMonth()) {
      return '历史月：' + this.monthLabel(this.filterHistoryMonth());
    }
    return '历史月';
  });

  readonly timeWindowDesc = computed<string>(() => {
    switch (this.filterTimePreset()) {
      case 'today':
        return '今日 00:00 至当前';
      case 'week':
        return '本周一 00:00 至当前';
      case 'month':
        return '本月 1 号 00:00 至当前';
      case 'history':
        return `${this.monthLabel(this.filterHistoryMonth())} 全月（1 号 00:00 ~ 月末 23:59:59）`;
    }
  });

  // ============ 派生：Agent 行 ============
  readonly agentRows = computed<ReadonlyArray<AgentRow>>(() => {
    const data = this.usage();
    if (!data?.agentList) return [];
    return data.agentList.map((a, i) => this.toRow(a, i));
  });

  readonly sortedRows = computed<ReadonlyArray<AgentRow>>(() => {
    const key = this.sortKey();
    const rows = this.agentRows();
    if (!key) return rows;
    const dir = this.sortDir() === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      const av = a[key];
      const bv = b[key];
      if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir;
      return String(av).localeCompare(String(bv)) * dir;
    });
  });

  // ============ 派生：蜂巢 ============
  readonly hiveAgents = computed<ReadonlyArray<HiveAgent>>(() =>
    this.agentRows().map((r) => ({
      id: r.id,
      name: r.name,
      role: r.role,
      color: r.color,
      sessions: r.calls, // = total_sessions
      present: true,
    }))
  );

  readonly hiveActiveCount = computed(() => this.usage()?.kpi?.activeAgents ?? this.hiveAgents().filter((a) => a.sessions > 0).length);
  readonly hiveDeployedCount = computed(() => {
    const total = this.usage()?.kpi?.totalDeployed;
    if (total != null) return total;
    return this.hiveAgents().length;
  });
  readonly hiveTotalSessions = computed(
    () => this.usage()?.kpi?.totalSessions ?? this.hiveAgents().reduce((s, a) => s + a.sessions, 0)
  );
  readonly hiveActiveRate = computed(() => {
    const deployed = this.hiveDeployedCount();
    return deployed ? Math.round((this.hiveActiveCount() / deployed) * 100) : 0;
  });
  readonly hiveEmpty = computed(() => this.hiveActiveCount() === 0);

  /** 蜂巢最多展示的 Agent 数（= zone 容量） */
  readonly hiveLimit = ZONES.length;
  /** 全部 Agent，按 Session 数降序（图例分页用） */
  readonly hiveSortedAgents = computed<ReadonlyArray<HiveAgent>>(() =>
    [...this.hiveAgents()].sort((a, b) => b.sessions - a.sessions)
  );
  /** 活跃 Agent（sessions>0），按 Session 降序 —— 蜂巢只展示活跃的 */
  readonly hiveActiveAgents = computed<ReadonlyArray<HiveAgent>>(() => this.hiveSortedAgents().filter((a) => a.sessions > 0));
  /** 蜂巢实际绘制的 Agent：活跃 Agent 取前 N（N = zone 容量） */
  readonly hiveVisibleAgents = computed<ReadonlyArray<HiveAgent>>(() => this.hiveActiveAgents().slice(0, this.hiveLimit));
  /** 活跃 Agent 数超过 zone 容量 → 蜂巢仅展示 Top N */
  readonly hiveOverflow = computed(() => this.hiveActiveAgents().length > this.hiveLimit);
  /** 活跃 Agent 总数（Top N 提示文案用） */
  readonly hiveTotalCount = computed(() => this.hiveActiveAgents().length);

  // ============ 派生：Agent 图例分页（全部 Agent，每页 5 个） ============
  readonly legendPageSize = 5;
  readonly legendPage = signal(0);
  readonly legendTotalPages = computed(() =>
    Math.max(1, Math.ceil(this.hiveSortedAgents().length / this.legendPageSize))
  );
  /** 实际生效页（钳制到合法范围，数据变化后避免越界） */
  readonly legendPageClamped = computed(() => Math.min(this.legendPage(), this.legendTotalPages() - 1));
  readonly legendPageAgents = computed<ReadonlyArray<HiveAgent>>(() => {
    const start = this.legendPageClamped() * this.legendPageSize;
    return this.hiveSortedAgents().slice(start, start + this.legendPageSize);
  });

  readonly hiveCells = computed<ReadonlyArray<HiveCellVM>>(() => this.buildHiveCells(this.hiveVisibleAgents()));
  readonly hiveLabels = computed<ReadonlyArray<HiveLabelVM>>(() => this.buildHiveLabels(this.hiveVisibleAgents()));

  // ============ 生命周期 ============
  ngOnInit(): void {
    this.fetchGroups();
    this.dwService.getCategories().pipe(takeUntil(this.destroy$)).subscribe((cats) => {
      this.evalCategoriesRaw.set(cats.filter((c) => c.isActive));
    });
    // dwName debounce 500ms → 重新请求
    this.dwNameChange$.pipe(
      debounceTime(500),
      distinctUntilChanged(),
      takeUntil(this.destroy$),
    ).subscribe(() => this.fetchEvalDashboard());
    // userInfo 就绪后按角色同步范围并请求（BehaviorSubject 立即回放当前值）
    this.userRole.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe(() => this.tryFetch());
    // 顶部部门级联变更 → 同步范围并重新请求
    this.dashboard.scopeChange$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.applyScope();
      this.fetchAgentUsage();
      this.fetchEvalDashboard();
    });
    // 非管理员切组（selectTeamChange 是 BehaviorSubject，会立即回放当前值，dedup key 拦掉重复请求）
    this.userRole.selectTeamChange.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.applyScope();
      this.fetchAgentUsage();
      this.fetchEvalDashboard();
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ============ 事件 ============
  /** 同步顶部级联范围到本组件（管理员取级联；非管理员取 localStorage 当前组） */
  private applyScope(): void {
    if (this.isAdmin()) {
      this.filterTeamGroup.set(this.dashboard.scopeGroupName());
      this.scopeDeptLabel.set(this.dashboard.scopeDepartment());
    } else {
      this.filterTeamGroup.set(localStorage.getItem('selectTeam'));
      this.scopeDeptLabel.set(null);
    }
  }

  onTimePresetClick(key: TimePreset): void {
    if (key === 'history') {
      this.monthPickerOpen.update((v) => !v);
    } else {
      this.filterTimePreset.set(key);
      this.filterHistoryMonth.set(null); // AC-13：清除历史月标签
      this.monthPickerOpen.set(false);
      this.fetchAgentUsage();
    }
  }

  closeMonthPicker(): void {
    this.monthPickerOpen.set(false);
  }

  selectHistoryMonth(val: string): void {
    this.filterTimePreset.set('history');
    this.filterHistoryMonth.set(val);
    this.monthPickerOpen.set(false);
    this.fetchAgentUsage();
  }

  reload(): void {
    this.lastFetchKey = '';
    this.fetchAgentUsage();
  }

  sortTable(col: TableColumn): void {
    if (!col.sortable) return;
    const key = col.key as SortKey;
    if (this.sortKey() === key) {
      this.sortDir.set(this.sortDir() === 'asc' ? 'desc' : 'asc');
    } else {
      this.sortKey.set(key);
      this.sortDir.set('desc');
    }
  }

  /** 蜂巢格子点击 → 滚动并高亮表格行 */
  onCellClick(cell: HiveCellVM): void {
    if (!cell.filled || !cell.agentId) return;
    this.highlightAgentRow(cell.agentId);
  }

  /** 跳转到数字员工页（新开页面），填入搜索词并自动打开该 Agent 详情 */
  goToAgentDetail(row: AgentRow): void {
    if (row.name === 'test-agent平台Agent') {
      if (hasConfiguredUrl(EXTERNAL_URLS.testAgent.origin)) {
        openExternalUrl(EXTERNAL_URLS.testAgent.origin);
        return;
      }
    }
    const url = this.router.serializeUrl(
      this.router.createUrlTree(['/digital-worker'], {
        queryParams: { dwAgent: row.id, dwName: row.name },
      })
    );
    window.open(url, '_blank', 'noopener');
  }

  legendPrev(): void {
    this.legendPage.set(Math.max(0, this.legendPageClamped() - 1));
  }

  legendNext(): void {
    this.legendPage.set(Math.min(this.legendTotalPages() - 1, this.legendPageClamped() + 1));
  }

  highlightAgentRow(agentId: string): void {
    this.highlightedAgentId.set(agentId);
    requestAnimationFrame(() => {
      const row = this.agentTableEl?.nativeElement.querySelector<HTMLTableRowElement>(`tr[data-agent-id="${agentId}"]`);
      row?.scrollIntoView({ behavior: 'smooth', block: 'center' });
      window.setTimeout(() => {
        if (this.highlightedAgentId() === agentId) this.highlightedAgentId.set(null);
      }, 1800);
    });
  }

  exportAgents(): void {
    const table = this.agentTableEl?.nativeElement;
    if (!table) return;
    const rows = Array.from(table.querySelectorAll('tbody tr')).map((tr) =>
      Array.from(tr.children)
        .map((td) => `"${(td as HTMLElement).innerText.replace(/"/g, '""').trim()}"`)
        .join(',')
    );
    const blob = new Blob(['\ufeff' + rows.join('\n')], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `agent-table-${this.filterTimePreset()}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
  }

  // ============ 评测表格筛选状态 ============
  readonly dwName = signal('');

  // ============ 报告历史弹窗状态 ============
  readonly evalReportList = signal<ReadonlyArray<EvalReport>>([]);
  readonly evalReportLoading = signal(false);
  readonly evalReportError = signal(false);
  readonly reportHistoryAgent = signal<string>('');
  readonly evalFilterOwner = signal('');
  readonly evalFilterCategory = signal<number | ''>('');
  private readonly evalCategoriesRaw = signal<DwCategory[]>([]);

  // ============ 评测表格数据状态 ============
  readonly evalRows = signal<ReadonlyArray<EvalRow>>([]);
  readonly evalLoading = signal(false);
  readonly evalError = signal(false);

  /** dwName 防抖触发源，避免每次输入都请求 */
  private readonly dwNameChange$ = new Subject<string>();

  /** 评测时间维度：周 | 月 */
  readonly evalTimeMode = signal<'week' | 'month'>('week');

  /** 当前选中的周（默认本周周一 Date 对象） */
  readonly evalFilterWeek = signal<Date | null>((() => {
    const now = new Date();
    const dayOfWeek = now.getDay();
    const monday = new Date(now);
    monday.setDate(now.getDate() - ((dayOfWeek + 6) % 7));
    monday.setHours(0, 0, 0, 0);
    return monday;
  })());

  /** 当前选中的月（默认本月 1 日 Date 对象） */
  readonly evalFilterMonth = signal<Date | null>((() => {
    const now = new Date();
    return new Date(now.getFullYear(), now.getMonth(), 1, 0, 0, 0, 0);
  })());

  readonly evalSubScoreExpandedId = signal<string | null>(null);

  /** 禁止选择未来日期 */
  readonly disableFutureDate = (d: Date): boolean => d > new Date();

  /** 当前生效时间窗描述 */
  readonly evalTimeWindowDesc = computed<string>(() => {
    const pad = (n: number) => String(n).padStart(2, '0');
    const fmtDate = (d: Date) =>
      `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
    if (this.evalTimeMode() === 'week') {
      const weekDate = this.evalFilterWeek();
      if (!weekDate) return '';
      const monday = new Date(weekDate);
      monday.setDate(weekDate.getDate() - ((weekDate.getDay() + 6) % 7));
      monday.setHours(0, 0, 0, 0);
      const sunday = new Date(monday);
      sunday.setDate(monday.getDate() + 6);
      const now = new Date();
      const endDate = sunday > now ? now : sunday;
      return `${fmtDate(monday)} 00:00 ~ ${fmtDate(endDate)} ${sunday > now ? '当前' : '23:59:59'}`;
    }
    // 月维度
    const monthDate = this.evalFilterMonth();
    if (!monthDate) return '';
    const y = monthDate.getFullYear();
    const mo = monthDate.getMonth() + 1;
    const now = new Date();
    const isCurrentMonth = y === now.getFullYear() && mo === now.getMonth() + 1;
    if (isCurrentMonth) {
      return `${y}年${mo}月 1日 00:00 至当前`;
    }
    return `${y}年${mo}月 1日 00:00 至月末 23:59:59`;
  });

  onEvalWeekChange(date: Date | null): void {
    this.evalFilterWeek.set(date);
    this.fetchEvalDashboard();
  }

  onEvalMonthChange(date: Date | null): void {
    this.evalFilterMonth.set(date);
    this.fetchEvalDashboard();
  }

  onEvalTimeModeChange(mode: 'week' | 'month'): void {
    this.evalTimeMode.set(mode);
    this.fetchEvalDashboard();
  }

  /** 评测大盘色板（循环使用） */
  private readonly evalColors = [
    '#759FF7', '#75C5F7', '#8D75F7', '#C775F7', '#F775CC',
    '#75DBF7', '#91DBC6', '#73D576', '#B2C988', '#F7C175',
    '#F7AB75', '#E8CE9F', '#F77575', '#E04C5A', '#6C39C4', '#4AAA7A',
  ];

  readonly evalFilteredRows = this.evalRows.asReadonly();

  readonly evalOwnerOptions = computed<string[]>(() => {
    const set = new Set(this.evalRows().map((r) => r.owner).filter(Boolean));
    return Array.from(set);
  });

  readonly evalCategoryOptions = this.evalCategoriesRaw.asReadonly();

  toggleEvalSubScore(id: string): void {
    this.evalSubScoreExpandedId.update((cur) => cur === id ? null : id);
  }

  onDwNameInput(value: string): void {
    this.dwName.set(value);
    this.dwNameChange$.next(value);
  }

  onEvalFilterOwnerChange(value: string): void {
    this.evalFilterOwner.set(value);
    this.fetchEvalDashboard();
  }

  onEvalFilterCategoryChange(value: string): void {
    this.evalFilterCategory.set(value === '' ? '' : +value);
    this.fetchEvalDashboard();
  }

  trackByEvalRow(_: number, r: EvalRow): string {
    return r.id;
  }

  trackBySubScore(_: number, s: { name: string; score: number; weight: number }): string {
    return s.name;
  }


  trackByTimePreset(_: number, t: { key: TimePreset }): string {
    return t.key;
  }
  trackByMonth(_: number, m: MonthOption): string {
    return m.val;
  }
  trackByChip(_: number, c: { key: string }): string {
    return c.key;
  }
  trackByCell(_: number, c: HiveCellVM): string {
    return c.key;
  }
  trackByLabel(_: number, l: HiveLabelVM): string {
    return l.agentId;
  }
  trackByLegend(_: number, a: HiveAgent): string {
    return a.id;
  }
  trackByCol(_: number, c: TableColumn): string {
    return String(c.key);
  }
  trackByRow(_: number, r: AgentRow): string {
    return r.id;
  }

  // ============ 请求 ============
  private fetchGroups(): void {
    this.dashboard
      .getStatsGroups()
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.groups.set(Array.isArray(res) ? res : []);
          this.tryFetch();
        },
        error: () => {
          this.groups.set([]);
          this.tryFetch();
        },
      });
  }

  /** 角色就绪后同步范围并请求（带防重，避免双触发重复请求） */
  private tryFetch(): void {
    if (!this.userRole.isLogin()) return; // userInfo 未就绪
    this.applyScope();
    this.fetchAgentUsage();
    this.fetchEvalDashboard();
  }

  private isAdmin(): boolean {
    return this.userRole.isSysAdmin() || this.userRole.isDepartmentAdmin();
  }

  private fetchAgentUsage(): void {
    const preset = this.filterTimePreset();
    const period: AgentUsagePeriod = preset === 'history' ? 'month' : preset;
    const month = preset === 'history' ? (this.filterHistoryMonth() ?? undefined) : undefined;
    // 范围参数（department / group_name）由 service 统一注入；dedup key 纳入当前范围避免漏刷新
    const scopeKey = `${this.dashboard.scopeDepartment() ?? ''}/${this.dashboard.scopeGroupName() ?? ''}/${localStorage.getItem('selectTeam') ?? ''}`;

    const key = `${period}|${month ?? ''}|${scopeKey}`;
    if (key === this.lastFetchKey) return;
    this.lastFetchKey = key;

    this.loading.set(true);
    this.errored.set(false);

    this.dashboard
      .getAgentUsage(period, month)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.usage.set(res ?? null);
          this.loading.set(false);
        },
        error: () => {
          this.usage.set(null);
          this.loading.set(false);
          this.errored.set(true);
        },
      });
  }

  // ============ 评测大盘接口 ============
  /** 打开报告历史弹窗 */
  openReportHistory(row: EvalRow): void {
    if (!row.hasReport) return;
    this.reportHistoryAgent.set(row.agent);
    this.evalReportList.set([]);
    this.evalReportLoading.set(true);
    this.evalReportError.set(false);

    const { startTime, endTime } = this.evalTimeRange();

    this.dashboard.getEvalReports({ workerId: row.workerId, startTime, endTime })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (items) => {
          this.evalReportList.set(items);
          this.evalReportLoading.set(false);
        },
        error: () => {
          this.evalReportLoading.set(false);
          this.evalReportError.set(true);
        },
      });

    this.modal.create({
      nzContent: this.reportHistoryTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 600,
      nzClassName: 'dd-report-history-modal',
    });
  }

  closeReportHistory(): void {
    this.modal.closeAll();
  }

  openReportUrl(url: string): void {
    if (!url) return;
    window.open(url, '_blank', 'noopener');
  }

  formatReportDate(dateStr: string): string {
    if (!dateStr) return '—';
    return dateStr.slice(0, 10);
  }

  formatReportDateTime(dateStr: string): string {
    if (!dateStr) return '—';
    return dateStr.slice(0, 16).replace('T', ' ');
  }

  fetchEvalDashboard(): void {
    const isAdmin = this.isAdmin();
    // 普通成员未选组时不发请求（避免 400）
    if (!isAdmin && !this.filterTeamGroup()) return;

    const { startTime, endTime } = this.evalTimeRange();
    const dwName = this.dwName().trim() || undefined;
    const owner = this.evalFilterOwner() || undefined;
    const category = this.evalFilterCategory() !== '' ? (this.evalFilterCategory() as number) : undefined;

    // 范围参数（department / group_name）由 service 统一注入；dedup key 纳入当前范围避免漏刷新
    const scopeKey = `${this.dashboard.scopeDepartment() ?? ''}/${this.dashboard.scopeGroupName() ?? ''}/${localStorage.getItem('selectTeam') ?? ''}`;
    const key = `${startTime}|${endTime}|${dwName ?? ''}|${owner ?? ''}|${category ?? ''}|${scopeKey}`;
    if (key === this.lastEvalFetchKey) return;
    this.lastEvalFetchKey = key;

    this.evalLoading.set(true);
    this.evalError.set(false);
    this.dashboard.getEvalDashboard({
      startTime,
      endTime,
      dwName,
      owner,
      category,
    }).pipe(takeUntil(this.destroy$)).subscribe({
      next: (items) => {
        this.evalRows.set(items.map((item, i) => this.toEvalRow(item, i)));
        this.evalLoading.set(false);
      },
      error: () => {
        this.evalRows.set([]);
        this.evalLoading.set(false);
        this.evalError.set(true);
      },
    });
  }

  /** 将后端响应映射为 EvalRow（补充 UI 用 color） */
  private toEvalRow(item: EvalDashboardItem, index: number): EvalRow {
    return {
      id: String(item.workerId),
      workerId: item.workerId,
      agent: item.agent,
      color: this.evalColors[index % this.evalColors.length],
      category: item.category,
      owner: item.owner,
      totalScore: item.totalScore,
      sessions: item.sessionCount,
      itemScores: item.itemScores,
      hasReport: item.hasReport,
      status: item.status,
    };
  }

  /** 当前选中时间窗转为 ISO 字符串（用于接口参数） */
  private evalTimeRange(): { startTime: string | undefined; endTime: string | undefined } {
    const pad = (n: number) => String(n).padStart(2, '0');
    const fmt = (d: Date) =>
      `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;

    if (this.evalTimeMode() === 'week') {
      const weekDate = this.evalFilterWeek();
      if (!weekDate) return { startTime: undefined, endTime: undefined };
      // 算出所选周的周一（nzMode="week" 返回周内任意一天）
      const monday = new Date(weekDate);
      monday.setDate(weekDate.getDate() - ((weekDate.getDay() + 6) % 7));
      monday.setHours(0, 0, 0, 0);
      const sunday = new Date(monday);
      sunday.setDate(monday.getDate() + 6);
      sunday.setHours(23, 59, 59, 0);
      const now = new Date();
      const endDate = sunday > now ? now : sunday;
      return { startTime: fmt(monday), endTime: fmt(endDate) };
    }

    // 月维度
    const monthDate = this.evalFilterMonth();
    if (!monthDate) return { startTime: undefined, endTime: undefined };
    const y = monthDate.getFullYear();
    const mo = monthDate.getMonth(); // 0-based
    const start = new Date(y, mo, 1, 0, 0, 0);
    const now = new Date();
    const isCurrentMonth = y === now.getFullYear() && mo === now.getMonth();
    if (isCurrentMonth) {
      return { startTime: fmt(start), endTime: fmt(now) };
    }
    const end = new Date(y, mo + 1, 0, 23, 59, 59); // 月末
    return { startTime: fmt(start), endTime: fmt(end) };
  }

  // ============ 私有：数据映射 ============
  private toRow(a: AgentUsageAgent, index: number): AgentRow {
    const sessions = a.sessions ?? a.calls ?? 0;
    return {
      id: a.agentName,
      name: a.displayName || a.agentName,
      role: a.category ?? '',
      color: AGENT_PALETTE[index % AGENT_PALETTE.length],
      linkedTeams: a.linkedProjects ?? 0,
      activeTeams: a.activeProjects ?? 0,
      calls: a.calls ?? 0,
      sessions,
      successRate: a.successRate ?? 0,
      avgRounds: a.avgTurns ?? 0,
      totalCost: a.totalCost ?? 0,
      perSessionCost: a.perSessionCost ?? 0,
      interventionRate: a.interventionRate ?? 0,
      totalTokens: a.totalTokens ?? 0,
      status: mapHealth(a.status),
    };
  }

  private monthLabel(val: string | null): string {
    if (!val) return '';
    const [y, m] = val.split('-');
    return `${y}年${parseInt(m, 10)}月`;
  }

  private buildHiveCells(hiveAgents: ReadonlyArray<HiveAgent>): ReadonlyArray<HiveCellVM> {
    const maxSessions = Math.max(...hiveAgents.map((a) => a.sessions), 1);
    const fillMap = new Map<string, { agent: HiveAgent; color: string; opacity: number; inactive: boolean }>();

    hiveAgents.forEach((a, idx) => {
      const z = ZONES[idx];
      if (!z || !a.present) return;
      const capacity = z.w * z.h;
      // 格数 = √(sessions / 最大值) × 固定参考容量(REF)，与 zone 实际大小解耦 → 同 sessions 必同格数；
      // √ 缩放让重尾数据下的中小 Agent 也能拉开层次；最少 1 格，最多不超过该 zone 容量。
      const REF = 35;
      const count = a.sessions
        ? Math.min(capacity, Math.max(1, Math.round(Math.sqrt(a.sessions / maxSessions) * REF)))
        : 0;
      const color = a.sessions ? a.color : '#C9D1D9';
      // 行优先连续填充前 count 个格子（上→下、左→右）→ 紧贴成块、无空洞
      let used = 0;
      for (let yy = 0; yy < z.h && used < count; yy++) {
        for (let xx = 0; xx < z.w && used < count; xx++) {
          const cx = z.x + xx;
          const cy = z.y + yy;
          fillMap.set(`${cx}-${cy}`, {
            agent: a,
            color,
            opacity: a.sessions ? 0.85 : 0.52,
            inactive: !a.sessions,
          });
          used++;
        }
      }
    });

    const cells: HiveCellVM[] = [];
    for (let y = 0; y < GRID_ROWS; y++) {
      for (let x = 0; x < GRID_COLS; x++) {
        const key = `${x}-${y}`;
        const fill = fillMap.get(key);
        const centerGap = x >= 12 && x <= 21 && y >= 10 && y <= 20;
        if (fill) {
          cells.push({
            key,
            agentId: fill.agent.id,
            agentName: fill.agent.name,
            sessions: fill.agent.sessions,
            color: fill.color,
            opacity: fill.opacity,
            inactive: fill.inactive,
            centerGap: false,
            filled: true,
          });
        } else {
          cells.push({
            key,
            agentId: null,
            agentName: null,
            sessions: 0,
            color: '',
            opacity: 1,
            inactive: false,
            centerGap,
            filled: false,
          });
        }
      }
    }
    return cells;
  }

  private buildHiveLabels(hiveAgents: ReadonlyArray<HiveAgent>): ReadonlyArray<HiveLabelVM> {
    return hiveAgents
      .map((a, idx) => {
        const z = ZONES[idx];
        if (!z || !a.present) return null;
        const leftPct = ((z.x + z.w / 2) / GRID_COLS) * 100;
        const topPct = ((z.y + z.h / 2) / GRID_ROWS) * 100;
        const shortLabel = a.name.replace('Agent', '').slice(0, 4).toUpperCase() || a.name.slice(0, 4).toUpperCase();
        const sessionsText = a.sessions ? `${a.sessions} Sessions` : '部署未活跃';
        return { agentId: a.id, shortLabel, agentName: a.name, sessionsText, leftPct, topPct };
      })
      .filter((x): x is HiveLabelVM => !!x);
  }
}
