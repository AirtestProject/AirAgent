import { ChangeDetectionStrategy, Component, ElementRef, OnDestroy, OnInit, TemplateRef, ViewChild, computed, signal } from '@angular/core';
import { NzContextMenuService, NzDropdownMenuComponent } from 'ng-zorro-antd/dropdown';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { canOpenImClient, EXTERNAL_URLS, getExternalUrls, getImProductName, getL3DataOwnerContacts, hasConfiguredUrl, openExternalUrl } from '@config/app.config.helpers';
import { Subject, Subscription } from 'rxjs';
import { filter, finalize, skip, takeUntil } from 'rxjs/operators';
import { FilterUser, L3DashboardFilterService, PipelineFilter } from '../../../../services/data-dashboard/l3-dashboard-filter.service';
import { DataDashboardService, DeptOption } from '../../../../services/data-dashboard/data-dashboard.service';
import { DashboardWsService, L3PipelinesSyncCompleteEvent } from '../../../../services/data-dashboard/dashboard-ws.service';
import {
  L3CertifiedPipelineItem,
  L3DashboardItem,
  L3DashboardOverviewResponse,
  L3DashboardParams,
  L3DashboardRelatedUser,
  L3DashboardService,
  L3PhaseComparisonEntry,
  L3PipelineBreakdownItem,
  L3Reason,
  L3StageResult,
  L3Version,
} from '../../../../services/data-dashboard/l3-dashboard.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import {
  PipelineTicketModalComponent,
  PipelineTicketModalData,
} from './pipeline-ticket-modal/pipeline-ticket-modal.component';
import { PipelineTicketScope } from '../../../../services/data-dashboard/pipeline-ticket.service';

interface FilterTag {
  key: string;
  label: string;
  /** 是否可关闭：月份至少保留一个时，最后一个月份 tag 不显示关闭叉 */
  closable: boolean;
}

interface MemberSearchVm {
  name: string;
  email: string;
  initial: string;
  color: string;
  meta: string;
}

interface MemberChipVm {
  name: string;
  initial: string;
  color: string;
}

type BadgeStatus = 'agent' | 'human' | 'none';

/** 选择列作用域：明细表 / 屏蔽表各自维护选中集合 */
type RowSelectScope = 'detail' | 'hidden';

/** 需求管理系统工单卡片 Tab：明细 / 已屏蔽 */
type TicketTab = RowSelectScope;

interface PersonBrief {
  name: string;
  initial: string;
  avatarColor: string;
}

interface DetailRow extends L3DashboardItem {
  ownerName: string;
  ownerInitial: string;
  ownerColor: string;
  /** 关联人展示名：邮箱只保留 @ 前缀，查询回传仍用原 name */
  ownerDisplayName: string;
  collaboratorViews: PersonBrief[];
  collaboratorNames: string;
  lastUpdated: string;
}

interface KpiData {
  l3PipelineRate: string;
  l3PipelineDetail: string;
  l3PipelineRateNamed: string;
  l3PipelineDetailNamed: string;
  l3PipelineCount: string;
  l3PipelineCountSub: string;
  agentLeadRate: string;
  agentLeadDetail: string;
  phaseAgentRate: string;
  phaseAgentDetail: string;
  totalTickets: string;
  totalTicketsSub: string;
  humanLeadPhases: string;
  humanLeadTopPhase: string;
}

type PipelineSortField = 'groupName' | 'pipelineName' | 'pipelineTotal' | 'agentTotal' | 'agentTotalRatio' | 'l3Total' | 'l3TotalRatio';

type SortDirection = 'asc' | 'desc' | null;
type NzSortOrder = 'ascend' | 'descend' | null;
type PeriodMode = 'month' | 'half';

const PIPELINE_SORT_DIRECTIONS: NzSortOrder[] = ['descend', 'ascend', null];

const PIPELINE_SORT_FIELDS: PipelineSortField[] = ['groupName', 'pipelineName', 'pipelineTotal', 'agentTotal', 'agentTotalRatio', 'l3Total', 'l3TotalRatio'];

interface VersionFilterItem {
  id: number;
  label: string;
  groupName: string;
}

interface VersionOptionVm extends VersionFilterItem {
  status: string;
  isThisWeek?: boolean;
}

interface VersionSectionVm {
  label: string;
  versions: VersionOptionVm[];
}

interface VersionOptionRowVm {
  version: VersionOptionVm;
  checked: boolean;
}

interface VersionSectionRowVm {
  label: string;
  versions: VersionOptionRowVm[];
}

interface RatioCellVm {
  ratio: number;
  label: string;
  tone: 'high' | 'mid' | 'low';
  tooltip: string;
}

interface PipelineRow extends L3PipelineBreakdownItem {
  /** 是否为具名管线（未指定管线无单号明细接口，下钻入口屏蔽） */
  hasPipeline: boolean;
  /** 同步中状态的行唯一键（groupName + pipelineName） */
  syncKey: string;
  /** 缺失单数估算（= 管线总单 − 参与单；≤0 记 0，列内不显示） */
  missingTotal: number;
  /** 溢出单数估算（= 参与单 − 管线总单；≤0 记 0，列内不显示） */
  extraTotal: number;
  agentRatioVm: RatioCellVm;
  l3RatioVm: RatioCellVm;
  /** 认证徽标 tooltip / aria 文案（仅已认证行使用）：带认证编号 */
  certTooltip: string;
}

interface CertifiedPipelineRow extends L3CertifiedPipelineItem {
  /** 更新时间展示文案（MM-DD HH:mm，预计算避免模板热点方法） */
  updatedLabel: string;
}

interface HiddenTicketRow extends DetailRow {
  /** 屏蔽时间展示文案（预计算避免模板热点方法） */
  hiddenAtLabel: string;
}

const PHASE_KEYS = ['docAnalysis', 'caseGeneration', 'testExecution', 'resultJudgment'] as const;

/** 后端未指定管线的管线名占位文案 */
const UNNAMED_PIPELINE_LABEL = '未指定管线';

type PhaseKey = typeof PHASE_KEYS[number];

const REASON_CONDITION_KEYS = ['reasonCondition1', 'reasonCondition2', 'reasonCondition3'] as const;

type ReasonConditionKey = typeof REASON_CONDITION_KEYS[number];

/** 单个条件的勾选态：达标 / 未达标可同时勾选；同时勾选或都不勾 = 不限 */
interface ReasonConditionChoice {
  met: boolean;
  unmet: boolean;
}

type ReasonConditionFilter = Record<ReasonConditionKey, ReasonConditionChoice>;

function createEmptyReasonConditionFilter(): ReasonConditionFilter {
  return {
    reasonCondition1: { met: false, unmet: false },
    reasonCondition2: { met: false, unmet: false },
    reasonCondition3: { met: false, unmet: false },
  };
}

/** 仅勾选其一时返回对应 boolean，否则 null（不传参） */
function resolveReasonCondition(choice: ReasonConditionChoice): boolean | null {
  if (choice.met === choice.unmet) return null;
  return choice.met;
}

const REASON_CONDITION_GROUPS: ReadonlyArray<{ key: ReasonConditionKey; index: string; label: string }> = [
  { key: 'reasonCondition1', index: '①', label: '测试执行有效比例 ≥ 50%' },
  { key: 'reasonCondition2', index: '②', label: '已执行环节均为 Agent 主导' },
  { key: 'reasonCondition3', index: '③', label: 'Redmine单已关闭' },
];

const PHASE_FILTER_OPTIONS: { label: string; value: BadgeStatus }[] = [
  { label: 'Agent 主导', value: 'agent' },
  { label: '人工主导', value: 'human' },
  { label: '未上报', value: 'none' },
];

const BADGE_TO_LEVEL: Record<BadgeStatus, string> = { agent: 'led', human: 'involved', none: 'none' };

const PHASE_KEY_TO_PARAM: Record<PhaseKey, string> = {
  docAnalysis: 'docAnalysisLevel',
  caseGeneration: 'caseGenerationLevel',
  testExecution: 'testExecutionLevel',
  resultJudgment: 'resultJudgmentLevel',
};

const PHASE_LABEL_MAP: Record<string, string> = {
  docAnalysis: '文档分析',
  caseGeneration: '用例生成',
  testExecution: '测试执行',
  resultJudgment: '结果判定',
};

const PHASE_LABEL_BY_SNAKE: Record<string, string> = {
  doc_analysis: '文档分析',
  case_generation: '用例生成',
  test_execution: '测试执行',
  result_judgment: '结果判定',
};

const MONTH_OPTIONS_START = new Date(2026, 7, 1);
/** 默认选中的月份数：最近 N 个月（monthOptions 按时间倒序） */
const DEFAULT_MONTH_COUNT = 2;

function buildMonthOptions(): { value: string; label: string }[] {
  const options: { value: string; label: string }[] = [];
  const now = new Date();
  const end = new Date(now.getFullYear(), now.getMonth(), 1);
  for (let d = new Date(MONTH_OPTIONS_START); d <= end; d.setMonth(d.getMonth() + 1)) {
    const value = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`;
    options.push({ value, label: formatMonthLabel(value) });
  }
  return options.reverse();
}

function buildHalfYearOptions(): { value: string; label: string; startMonth: string; endMonth: string }[] {
  const options: { value: string; label: string; startMonth: string; endMonth: string }[] = [];
  const now = new Date();
  const startYear = MONTH_OPTIONS_START.getFullYear();
  for (let year = now.getFullYear(); year >= startYear; year--) {
    const halves = [
      { half: 2, startMonth: `${year}-07`, endMonth: `${year}-12`, label: `${year}年下半年` },
      { half: 1, startMonth: `${year}-01`, endMonth: `${year}-06`, label: `${year}年上半年` },
    ];
    for (const item of halves) {
      if (item.endMonth < formatMonthValue(MONTH_OPTIONS_START)) continue;
      if (item.startMonth > formatMonthValue(now)) continue;
      options.push({ value: `${year}-H${item.half}`, label: item.label, startMonth: item.startMonth, endMonth: item.endMonth });
    }
  }
  return options;
}

function formatMonthValue(date: Date): string {
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}`;
}

function formatMonthLabel(ym: string): string {
  const [y, m] = ym.split('-');
  return `${y}年${Number(m)}月`;
}

function toPeriodValue(ym: string): string {
  return ym.replace('-', '');
}

/** filters 接口的 pipelineNames 是对象数组，页面统一下拉成字符串列表（去空、去重、保序） */
function flattenPipelineNames(filter: PipelineFilter | null): string[] {
  const seen = new Set<string>();
  const names: string[] = [];
  (filter?.pipelineNames ?? []).forEach(item => {
    const name = item?.pipelineName?.trim();
    if (!name || seen.has(name)) return;
    seen.add(name);
    names.push(name);
  });
  return names;
}

/** filters 接口的 relatedUsers 去空、去重（按 name）、保序 */
function flattenRelatedUsers(filter: PipelineFilter | null): FilterUser[] {
  const seen = new Set<string>();
  const users: FilterUser[] = [];
  (filter?.relatedUsers ?? []).forEach(item => {
    const name = item?.name?.trim();
    if (!name || seen.has(name)) return;
    seen.add(name);
    users.push({ ...item, name });
  });
  return users;
}

/** 版本唯一键：不同项目组可能存在相同 version id，必须带 groupName 才能唯一 */
function versionKeyOf(version: VersionFilterItem): string {
  return `${version.groupName}:${version.id}`;
}

@Component({
  selector: 'app-data-dashboard-l3-board',
  templateUrl: './data-dashboard-l3-board.component.html',
  styleUrls: ['./data-dashboard-l3-board.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class DataDashboardL3BoardComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private detailRequest?: Subscription;
  private overviewRequest?: Subscription;
  private filterRequest?: Subscription;
  private certRequest?: Subscription;
  private hiddenRequest?: Subscription;

  /** L3 负责人联系人由配置注入（app.config.ts contacts.dataDashboardL3Owners），开源默认空 */
  readonly dataContacts = getL3DataOwnerContacts();
  /** 上报指引链接由配置注入（app.config.ts urls.km.l3ReportGuide），未配置则不展示入口 */
  readonly reportGuideUrl = EXTERNAL_URLS.km.l3ReportGuide;
  readonly hasReportGuide = hasConfiguredUrl(this.reportGuideUrl);
  readonly imName = getImProductName();

  openReportGuide(): void {
    if (!this.hasReportGuide) return;
    openExternalUrl(this.reportGuideUrl, 'noopener');
  }

  openContactIm(imAccount: string): void {
    const account = (imAccount ?? '').trim();
    if (!account) {
      this.message.warning(`当前环境未配置联系人 ${this.imName} 账号`);
      return;
    }
    if (!canOpenImClient()) {
      this.message.warning(`当前环境未配置 ${this.imName} 跳转地址`);
      return;
    }
    // Im 不解码 %40，邮箱账号里的 @ 必须原样放进 ssid，故不走 openImClient
    const base = getExternalUrls().im.openClient.trim();
    openExternalUrl(`${base}?ssid=${account}&sstp=0`, 'noopener,noreferrer');
  }

  constructor(
    private filterService: L3DashboardFilterService,
    private dashboardService: DataDashboardService,
    private dashboardWsService: DashboardWsService,
    private l3Service: L3DashboardService,
    private userRole: UserRoleService,
    private message: NzMessageService,
    private modal: NzModalService,
    private contextMenu: NzContextMenuService,
  ) { }

  readonly monthOptions: ReadonlyArray<{ value: string; label: string }> = buildMonthOptions();
  readonly halfYearOptions: ReadonlyArray<{ value: string; label: string; startMonth: string; endMonth: string }> = buildHalfYearOptions();
  readonly periodMode = signal<PeriodMode>('month');
  private readonly defaultMonth: string[] = this.monthOptions.slice(0, DEFAULT_MONTH_COUNT).map(m => m.value);
  readonly selectedMonth = signal<string[]>([...this.defaultMonth]);
  /** 面板展开时的草稿选择：全选/全不选/勾选只改草稿，不触发请求；点"确定"才提交到 selectedMonth。 */
  readonly monthDraft = signal<string[]>([...this.defaultMonth]);
  readonly monthSelectOpen = signal(false);
  readonly selectedHalfYear = signal<string>(this.halfYearOptions[0]?.value ?? '');
  private readonly defaultHalfYear: string = this.halfYearOptions[0]?.value ?? '';
  /** 当前（面板展开用草稿，收起用已选）仅剩一个月份时该月份的 value：禁用其选项，使 nz-select 内的 tag 不显示关闭叉，避免清空到 0 个月份 */
  readonly soleSelectedMonthValue = computed<string | null>(() => {
    const base = this.monthSelectOpen() ? this.monthDraft() : this.selectedMonth();
    return base.length === 1 ? base[0] : null;
  });

  readonly pipeline = signal<string | null>(null);
  readonly ticketKeyword = signal('');
  readonly ticketKeywordDraft = signal('');
  readonly ticketKeywordFilterOpen = signal(false);

  readonly detailTableScroll = { x: '1260px' };

  readonly pipelineFilterOpen = signal(false);
  readonly pipelineFilterKeyword = signal('');
  readonly pipelineNameFilter = signal<string[]>([]);
  readonly pipelineNameFilterDraft = signal<string[]>([]);
  readonly pipelineFilterActive = computed(() => this.pipelineNameFilter().length > 0 || !!this.pipeline());

  private readonly pipelineFilterAllOptions = computed(() => flattenPipelineNames(this.filterData()));

  readonly pipelineFilterOptions = computed(() => {
    const kw = this.pipelineFilterKeyword().trim().toLowerCase();
    const all = this.pipelineFilterAllOptions();
    return kw ? all.filter(name => name.toLowerCase().includes(kw)) : all;
  });

  // ==================== 管线拆解表「管线」列拖拽调宽 ====================
  private readonly PIPELINE_NAME_COL_WIDTH_STORAGE_KEY = 'ddL3BoardPipelineNameColWidth';
  private readonly PIPELINE_NAME_COL_DEFAULT_WIDTH = 120;
  private readonly PIPELINE_NAME_COL_MIN_WIDTH = 80;
  private readonly PIPELINE_NAME_COL_MAX_WIDTH = 320;
  readonly pipelineNameColWidth = signal(this.readPersistedPipelineNameColWidth());
  /** nz-table 固定布局下列宽由 <col> 决定，需通过 th[nzWidth] 下发 */
  readonly pipelineNameColWidthPx = computed(() => `${this.pipelineNameColWidth()}px`);
  /** 其余列合计宽度 + 管线列宽度：拖宽管线列时整表同步变宽，而不是挤压其它列 */
  readonly pipelineTableScroll = computed(() => ({
    x: `${this.PIPELINE_TABLE_OTHER_COLS_WIDTH + this.pipelineNameColWidth()}px`,
  }));
  private readonly PIPELINE_TABLE_OTHER_COLS_WIDTH = 860;
  private pipelineColResizing = false;
  private pipelineColResizeStartX = 0;
  private pipelineColResizeStartWidth = this.PIPELINE_NAME_COL_DEFAULT_WIDTH;
  private boundPipelineColResizeMove: ((e: MouseEvent) => void) | null = null;
  private boundPipelineColResizeEnd: (() => void) | null = null;

  private readPersistedPipelineNameColWidth(): number {
    const raw = Number(localStorage.getItem(this.PIPELINE_NAME_COL_WIDTH_STORAGE_KEY));
    if (!Number.isFinite(raw) || raw <= 0) return this.PIPELINE_NAME_COL_DEFAULT_WIDTH;
    return Math.min(this.PIPELINE_NAME_COL_MAX_WIDTH, Math.max(this.PIPELINE_NAME_COL_MIN_WIDTH, raw));
  }

  onPipelineColResizeStart(event: MouseEvent): void {
    event.preventDefault();
    event.stopPropagation();
    this.pipelineColResizing = true;
    this.pipelineColResizeStartX = event.clientX;
    this.pipelineColResizeStartWidth = this.pipelineNameColWidth();

    this.boundPipelineColResizeMove = (e: MouseEvent) => this.onPipelineColResizeMove(e);
    this.boundPipelineColResizeEnd = () => this.onPipelineColResizeEnd();
    document.addEventListener('mousemove', this.boundPipelineColResizeMove);
    document.addEventListener('mouseup', this.boundPipelineColResizeEnd);
    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
  }

  private onPipelineColResizeMove(event: MouseEvent): void {
    if (!this.pipelineColResizing) return;
    const delta = event.clientX - this.pipelineColResizeStartX;
    const next = Math.min(
      this.PIPELINE_NAME_COL_MAX_WIDTH,
      Math.max(this.PIPELINE_NAME_COL_MIN_WIDTH, this.pipelineColResizeStartWidth + delta)
    );
    this.pipelineNameColWidth.set(next);
  }

  private onPipelineColResizeEnd(): void {
    this.pipelineColResizing = false;
    this.cleanupPipelineColResize();
    document.body.style.cursor = '';
    document.body.style.userSelect = '';
    localStorage.setItem(this.PIPELINE_NAME_COL_WIDTH_STORAGE_KEY, String(this.pipelineNameColWidth()));
  }

  private cleanupPipelineColResize(): void {
    if (this.boundPipelineColResizeMove) {
      document.removeEventListener('mousemove', this.boundPipelineColResizeMove);
      this.boundPipelineColResizeMove = null;
    }
    if (this.boundPipelineColResizeEnd) {
      document.removeEventListener('mouseup', this.boundPipelineColResizeEnd);
      this.boundPipelineColResizeEnd = null;
    }
  }

  readonly groupFilterOpen = signal(false);
  readonly groupFilterKeyword = signal('');
  readonly groupNameFilter = signal<string[]>([]);
  readonly groupNameFilterDraft = signal<string[]>([]);
  readonly groupFilterAllOptions = signal<string[]>([]);
  private groupOptionsLoaded = false;
  readonly groupFilterOptions = computed(() => {
    const kw = this.groupFilterKeyword().trim().toLowerCase();
    const all = this.groupFilterAllOptions();
    return kw ? all.filter(g => g.toLowerCase().includes(kw)) : all;
  });

  readonly versionFilter = signal<VersionFilterItem[]>([]);
  readonly versionFilterDraft = signal<VersionFilterItem[]>([]);
  readonly versionDropdownOpen = signal(false);
  readonly versionKeyword = signal('');
  readonly versionActiveGroup = signal<string | null>(null);
  readonly versionLoadingGroups = signal<Set<string>>(new Set());
  readonly versionLoadFailedGroups = signal<Set<string>>(new Set());
  readonly versionOptionsByGroup = signal<Record<string, VersionSectionVm[]>>({});
  readonly versionDraftKeySet = computed(() => new Set(this.versionFilterDraft().map(versionKeyOf)));

  readonly versionGroupOptions = computed(() => {
    const kw = this.versionKeyword().trim().toLowerCase();
    const groups = this.isAdminRole()
      ? this.groupFilterAllOptions()
      : (this.currentTeam() ? [this.currentTeam()!] : []);
    return kw ? groups.filter(g => g.toLowerCase().includes(kw)) : groups;
  });
  /** 版本缓存键：同一项目组在不同统计周期的版本列表互不复用 */
  private readonly activeVersionCacheKey = computed(() => {
    const group = this.versionActiveGroup();
    return group ? `${group}@${this.periodCacheKey()}` : null;
  });
  readonly activeVersionSections = computed(() => {
    const key = this.activeVersionCacheKey();
    return key ? (this.versionOptionsByGroup()[key] ?? []) : [];
  });
  readonly activeVersionLoadFailed = computed(() => {
    const key = this.activeVersionCacheKey();
    return !!key && this.versionLoadFailedGroups().has(key);
  });
  readonly versionDropdownLabel = computed(() => {
    const selected = this.versionFilter();
    if (selected.length === 0) return '版本：全部';
    const byGroup = new Map<string, number>();
    for (const v of selected) byGroup.set(v.groupName, (byGroup.get(v.groupName) ?? 0) + 1);
    const parts = [...byGroup].map(([g, n]) => `${g}×${n}`);
    return `已选 ${selected.length} 项（${parts.join(' / ')}）`;
  });

  private initVersionActiveGroup(): void {
    if (this.versionActiveGroup()) return;
    const first = this.versionGroupOptions()[0];
    if (first) this.selectVersionGroup(first);
  }

  onVersionDropdownVisibleChange(visible: boolean): void {
    if (visible) {
      this.versionFilterDraft.set([...this.versionFilter()]);
      this.versionKeyword.set('');
      if (this.isAdminRole()) this.loadGroupFilterOptions();
      if (!this.versionGroupOptions().includes(this.versionActiveGroup() ?? '')) this.versionActiveGroup.set(null);
      this.initVersionActiveGroup();
    }
    this.versionDropdownOpen.set(visible);
  }

  onVersionKeywordChange(value: string): void {
    this.versionKeyword.set(value);
    const active = this.versionActiveGroup();
    const groups = this.versionGroupOptions();
    if (active && groups.includes(active)) return;
    const first = groups[0] ?? null;
    this.versionActiveGroup.set(first);
    if (first) this.loadVersionsForGroup(first);
  }

  selectVersionGroup(groupName: string): void {
    this.versionActiveGroup.set(groupName);
    this.loadVersionsForGroup(groupName);
  }

  retryActiveVersionGroup(): void {
    const group = this.versionActiveGroup();
    if (group) this.loadVersionsForGroup(group);
  }

  private loadVersionsForGroup(groupName: string): void {
    const params = this.versionPeriodParams();
    const cacheKey = `${groupName}@${this.periodCacheKey()}`;
    if (this.versionOptionsByGroup()[cacheKey] || this.versionLoadingGroups().has(cacheKey)) return;
    this.versionLoadFailedGroups.update(groups => {
      const next = new Set(groups);
      next.delete(cacheKey);
      return next;
    });
    this.versionLoadingGroups.update(groups => new Set(groups).add(cacheKey));
    this.l3Service.getVersions(groupName, params).pipe(takeUntil(this.destroy$)).subscribe({
      next: (list: L3Version[]) => {
        this.versionOptionsByGroup.update(map => ({ ...map, [cacheKey]: this.buildVersionSections(groupName, list) }));
        this.versionLoadingGroups.update(groups => {
          const next = new Set(groups);
          next.delete(cacheKey);
          return next;
        });
      },
      error: (err: unknown) => {
        const detail = (err as { error?: { detail?: string } })?.error?.detail;
        this.message.error(detail || `「${groupName}」版本列表加载失败，请稍后重试`);
        this.versionLoadFailedGroups.update(groups => new Set(groups).add(cacheKey));
        this.versionLoadingGroups.update(groups => {
          const next = new Set(groups);
          next.delete(cacheKey);
          return next;
        });
      },
    });
  }

  private buildVersionSections(groupName: string, list: L3Version[]): VersionSectionVm[] {
    const toOption = (v: L3Version): VersionOptionVm => ({
      id: v.id,
      label: v.name.length > 30 ? `${v.name.slice(0, 30)}…` : v.name,
      groupName,
      status: v.status,
      isThisWeek: v.isThisWeek,
    });
    const groups: { label: string; versions: L3Version[] }[] = [
      { label: '本周版本', versions: list.filter(v => v.status === 'open' && v.isThisWeek) },
      { label: '打开版本', versions: list.filter(v => (v.status === 'open' && !v.isThisWeek) || v.status === 'locked') },
      { label: '关闭版本', versions: list.filter(v => v.status === 'closed') },
    ];
    return groups
      .filter(g => g.versions.length > 0)
      .map(g => ({ label: g.label, versions: g.versions.map(toOption) }));
  }

  readonly activeVersionOptions = computed<VersionOptionVm[]>(() =>
    this.activeVersionSections().flatMap(section => section.versions),
  );
  readonly activeVersionPaneVm = computed(() => {
    const cacheKey = this.activeVersionCacheKey();
    const loading = !!cacheKey && this.versionLoadingGroups().has(cacheKey);
    const draftKeys = this.versionDraftKeySet();
    const sections: VersionSectionRowVm[] = this.activeVersionSections().map(section => ({
      label: section.label,
      versions: section.versions.map(version => ({
        version,
        checked: draftKeys.has(versionKeyOf(version)),
      })),
    }));
    let total = 0;
    let selected = 0;
    for (const section of sections) {
      total += section.versions.length;
      selected += section.versions.filter(row => row.checked).length;
    }
    return {
      loading,
      sections,
      hasOptions: total > 0,
      loadFailed: this.activeVersionLoadFailed(),
      isEmpty: !loading && total === 0,
      allSelected: total > 0 && selected === total,
      indeterminate: selected > 0 && selected < total,
    };
  });

  toggleVersionDraft(version: VersionFilterItem): void {
    const key = versionKeyOf(version);
    this.versionFilterDraft.update(list =>
      list.some(v => versionKeyOf(v) === key) ? list.filter(v => versionKeyOf(v) !== key) : [...list, version],
    );
  }

  toggleAllActiveVersions(selected: boolean): void {
    if (selected) this.selectAllActiveVersions();
    else {
      const keys = new Set(this.activeVersionOptions().map(versionKeyOf));
      this.versionFilterDraft.update(versions => versions.filter(version => !keys.has(versionKeyOf(version))));
    }
  }

  selectAllActiveVersions(): void {
    const options = this.activeVersionOptions();
    const keys = new Set(options.map(versionKeyOf));
    this.versionFilterDraft.update(selected => [
      ...selected.filter(version => !keys.has(versionKeyOf(version))),
      ...options,
    ]);
  }

  invertActiveVersions(): void {
    const options = this.activeVersionOptions();
    const keys = new Set(options.map(versionKeyOf));
    this.versionFilterDraft.update(selected => {
      const selectedKeys = new Set(selected.map(versionKeyOf));
      return [
        ...selected.filter(version => !keys.has(versionKeyOf(version))),
        ...options.filter(option => !selectedKeys.has(versionKeyOf(option))),
      ];
    });
  }


  removeVersionFilterItem(key: string): void {
    this.versionFilter.update(list => list.filter(v => versionKeyOf(v) !== key));
    this.versionFilterDraft.update(list => list.filter(v => versionKeyOf(v) !== key));
    this.reloadCurrentTicketRows();
    this.loadOverview();
  }

  clearVersionFilter(): void {
    this.versionFilter.set([]);
    this.versionFilterDraft.set([]);
    this.versionDropdownOpen.set(false);
    this.reloadCurrentTicketRows();
    this.loadOverview();
  }

  clearVersionFilterDraft(): void {
    this.clearVersionFilter();
  }

  confirmVersionFilter(): void {
    this.versionFilter.set([...this.versionFilterDraft()]);
    this.versionDropdownOpen.set(false);
    this.reloadCurrentTicketRows();
    this.loadOverview();
  }

  readonly memberFilterOpen = signal(false);
  readonly memberFilterSelection = signal<{ name: string; email: string }[]>([]);
  readonly memberFilterDraft = signal<{ name: string; email: string }[]>([]);
  readonly memberFilterSearchKeyword = signal('');

  @ViewChild('memberFilterSearchInput') private memberFilterSearchInputRef?: ElementRef<HTMLInputElement>;

  readonly memberFilterChips = computed<MemberChipVm[]>(() =>
    this.memberFilterDraft().map(m => ({
      name: m.name,
      initial: m.name.charAt(0),
      color: this.avatarColor(m.name),
    })),
  );
  /** 表头筛选面板搜索结果：关键词对 filters 接口 relatedUsers 本地过滤（与顶部「关联人」共用数据源） */
  readonly memberFilterSearchResults = computed<MemberSearchVm[]>(() => {
    const kw = this.memberFilterSearchKeyword().trim().toLowerCase();
    if (!kw) return [];
    return this.relatedUserOptions()
      .filter(u => u.name.toLowerCase().includes(kw) || (u.email ?? '').toLowerCase().includes(kw))
      .map(u => this.toMemberSearchVm(u));
  });
  readonly memberFilterAppliedChips = computed<MemberChipVm[]>(() => {
    const applied = this.memberFilterSelection();
    const names = applied.length > 0 ? applied.map(m => m.name) : (this.selectedMemberName() ? [this.selectedMemberName()!] : []);
    return names.map(name => ({
      name,
      initial: name.charAt(0),
      color: this.avatarColor(name),
    }));
  });

  /** 顶部「关联人」已选值：name 用于展示，email 用于查询回传 */
  readonly selectedMemberName = signal<string | null>(null);
  readonly selectedMemberEmail = signal<string | null>(null);
  readonly leadStatus = signal<boolean | null>(null);
  readonly currentTeam = signal<string | null>(localStorage.getItem('selectTeam'));
  readonly isAdminRole = signal(false);
  readonly leadStatusOptions: { label: string; value: boolean | null }[] = [
    { label: '全部', value: null },
    { label: 'AI标杆管线', value: true },
    { label: '非AI标杆管线', value: false },
  ];

  // 筛选接口数据
  readonly filterData = signal<PipelineFilter | null>(null);
  readonly filterLoading = signal(false);
  private readonly relatedUserOptions = computed(() => flattenRelatedUsers(this.filterData()));

  // 选项
  readonly pipelineSelectOptions = computed(() => [
    { label: '全部管线', value: null },
    ...this.pipelineFilterAllOptions().map(name => ({ label: name, value: name })),
  ]);

  // ============ 关联人搜索（输入姓名 → 在 filters 接口 relatedUsers 中本地过滤 → 选中） ============
  readonly memberSearchKeyword = signal('');
  readonly memberSearchResults = computed<MemberSearchVm[]>(() => {
    const kw = this.memberSearchKeyword().trim().toLowerCase();
    if (!kw) return [];
    return this.relatedUserOptions()
      .filter(u => u.name.toLowerCase().includes(kw) || (u.email ?? '').toLowerCase().includes(kw))
      .map(u => this.toMemberSearchVm(u));
  });

  @ViewChild('memberSearchInput') private memberSearchInputRef?: ElementRef<HTMLInputElement>;
  @ViewChild('blockConfirmTpl', { static: true }) blockConfirmTpl!: TemplateRef<unknown>;

  /** 已选关联人 chip 视图模型（未选时为 null） */
  readonly selectedMemberChip = computed<MemberChipVm | null>(() => {
    const name = this.selectedMemberName();
    if (!name) return null;
    return { name, initial: name.charAt(0), color: this.avatarColor(name) };
  });

  /** 组装后台查询参数（供各接口调用使用） */
  readonly filterParams = computed<Record<string, string | number | boolean>>(() => {
    const params: Record<string, string | number | boolean> = {
      ...this.periodParams(),
    };

    if (this.pipeline()) params['pipelineName'] = this.pipeline()!;
    if (this.selectedMemberEmail()) params['relatedUser'] = this.selectedMemberEmail()!;
    const ls = this.leadStatus();
    if (ls !== null) params['isAgentLed'] = ls;

    // department / groupName 来自页面级 scope 筛选）
    if (this.isAdminRole()) {
      const dept = this.dashboardService.scopeDepartment();
      const grp = this.dashboardService.scopeGroupName();
      if (dept) params['department'] = dept;
      if (grp) params['groupName'] = grp;
    } else {
      const team = this.currentTeam();
      if (team) params['groupName'] = team;
    }
    const versions = this.versionFilter();
    if (versions.length > 0) {
      params['versionId'] = versions
        .map(versionKeyOf)
        .join(',');
    }

    return params;
  });

  /**
   * 明细表专用查询参数：在 filterParams 基础上叠加「关联管线」「关联人」表头筛选（不影响管线拆解表 / KPI 概览）。
   * 表头筛选非空时覆盖顶部「管线」单选值，join(',') 传给后端（需后端支持逗号分隔多值匹配）。
   */
  readonly detailFilterParams = computed<Record<string, string | number | boolean>>(() => {
    const params = { ...this.filterParams() };
    if (this.ticketKeyword()) params['keyword'] = this.ticketKeyword();
    const pipelineNames = this.pipelineNameFilter();
    if (pipelineNames.length > 0) params['pipelineName'] = pipelineNames.join(',');
    const groupNames = this.groupNameFilter();
    if (groupNames.length > 0) params['groupNames'] = groupNames.join(',');
    const memberSelection = this.memberFilterSelection();
    if (memberSelection.length > 0) {
      params['relatedUser'] = memberSelection.map(m => m.email).join(',');
    }
    // 4 个环节表头筛选 → 后台参数（camelCase key，HttpClientService 自动转 snake_case）
    const phaseFilter = this.phaseFilter();
    for (const key of PHASE_KEYS) {
      const selected = phaseFilter[key];
      if (selected.length > 0) {
        params[PHASE_KEY_TO_PARAM[key]] = selected.map(v => BADGE_TO_LEVEL[v]).join(',');
      }
    }
    // L3 判定筛选
    const l3Judgment = this.l3JudgmentFilter();
    if (l3Judgment !== null) params['isAgentLed'] = l3Judgment;
    const reasonCondition = this.reasonConditionFilter();
    for (const key of REASON_CONDITION_KEYS) {
      const met = resolveReasonCondition(reasonCondition[key]);
      if (met !== null) params[key] = met;
    }
    // 版本筛选已在 filterParams 统一拼装（明细 + 概览共用），此处无需重复处理
    return params;
  });



  // ============ 概览数据（/evaluate/l3/dashboard/overview） ============
  readonly overviewData = signal<L3DashboardOverviewResponse | null>(null);
  readonly overviewLoading = signal(false);
  readonly overviewError = signal(false);

  /** 需求单漏斗：全部需求单 → 纳入管线的需求单 → L3 需求单，数据来自 overview.funnel；无数据时为 null。 */
  readonly funnelVm = computed(() => {
    const funnel = this.overviewData()?.funnel;
    if (!funnel) {
      return null;
    }
    const total = funnel.total ?? 0;
    const inPipeline = funnel.pipelineNamedTotal ?? 0;
    const l3 = funnel.pipelineAgentLedTotal ?? 0;
    const max = total || 1;
    // 条形宽度按数量等比例（不再开方压缩）
    const width = (value: number) => Math.min(100, Math.round((value / max) * 100));
    return {
      total,
      inPipeline,
      l3,
      inPipelineWidth: width(inPipeline),
      l3Width: width(l3),
      inPipelineRate: this.percentLabel(total ? inPipeline / total : null),
      l3PipelineRate: this.percentLabel(inPipeline ? l3 / inPipeline : null),
      l3TotalRate: this.percentLabel(total ? l3 / total : null),
    };
  });

  readonly funnelEmptyText = computed(() => {
    if (this.overviewLoading()) return '加载中';
    if (this.overviewError()) return '加载失败，请稍后重试';
    return '暂无数据';
  });

  readonly kpiData = computed<KpiData>(() => {
    const data = this.overviewData();
    if (!data) {
      return {
        l3PipelineRate: '—',
        l3PipelineDetail: '— / —',
        l3PipelineRateNamed: '—',
        l3PipelineDetailNamed: '— / —',
        l3PipelineCount: '—',
        l3PipelineCountSub: '共 — 条管线 · 占比 ≥ 80%',
        agentLeadRate: '—',
        agentLeadDetail: '— / —',
        phaseAgentRate: '—',
        phaseAgentDetail: '— / —',
        totalTickets: '—',
        totalTicketsSub: this.overviewLoading() ? '加载中' : (this.overviewError() ? '加载失败' : '暂无数据'),
        humanLeadPhases: '—',
        humanLeadTopPhase: '—',
      };
    }
    return {
      l3PipelineRate: this.percentLabel(data.l3PipelineRatio),
      l3PipelineDetail: `${data.agentLedCount} / ${data.pipelineGrandTotal}`,
      l3PipelineRateNamed: this.percentLabel(data.l3PipelineRatioNamed),
      l3PipelineDetailNamed: `${data.agentLedCountNamed} / ${data.pipelineGrandTotalNamed}`,
      l3PipelineCount: String(data.l3PipelineCount),
      l3PipelineCountSub: `共 ${data.namedPipelineCount} 条管线 · 占比 ≥ 80%`,
      agentLeadRate: this.percentLabel(data.agentLedRatio),
      agentLeadDetail: `${data.agentLedCount} / ${data.totalRequirements}`,
      phaseAgentRate: this.percentLabel(data.phaseAgentLedRatio),
      phaseAgentDetail: `${data.phaseAgentLedCount} / ${data.phaseExecutedCount}`,
      totalTickets: String(data.totalRequirements),
      totalTicketsSub: '',
      humanLeadPhases: String(data.humanLedCount),
      humanLeadTopPhase: data.topHumanLedPhase ? (PHASE_LABEL_BY_SNAKE[data.topHumanLedPhase] ?? data.topHumanLedPhase) : '—',
    };
  });

  // ============ stat-grid 数据 ============

  // 管线维度拆解排序状态：默认按 Agent 主导单占比倒序（AC-95）
  readonly pipelineSortField = signal<PipelineSortField | null>('l3TotalRatio');
  readonly pipelineSortDirection = signal<SortDirection>('desc');
  /** nz-table nzSortDirections 输入：降序 → 升序 → 取消排序 */
  readonly pipelineSortDirections = PIPELINE_SORT_DIRECTIONS;
  /** 各列 nzSortOrder 受控值：当前排序列给 'ascend'/'descend'，其余 null。预计算避免模板热点方法 */
  readonly pipelineSortOrderMap = computed<Record<PipelineSortField, NzSortOrder>>(() => {
    const active = this.pipelineSortField();
    const dir = this.pipelineSortDirection();
    const map = {} as Record<PipelineSortField, NzSortOrder>;
    for (const f of PIPELINE_SORT_FIELDS) map[f] = f === active && dir ? (dir === 'desc' ? 'descend' : 'ascend') : null;
    return map;
  });

  // 管线维度拆解：基于后端 pipelineBreakdown 排序
  readonly pipelineRows = computed<PipelineRow[]>(() => {
    const rows = (this.overviewData()?.pipelineBreakdown ?? []).map(item => ({
      ...item,
      hasPipeline: !!item.pipelineName?.trim() && item.pipelineName.trim() !== UNNAMED_PIPELINE_LABEL,
      syncKey: `${item.groupName}|${item.pipelineName}`,
      missingTotal: Math.max(0, item.pipelineTotal - item.agentTotal),
      extraTotal: Math.max(0, item.agentTotal - item.pipelineTotal),
      agentRatioVm: this.pipelineRatioCellVm(item.agentTotalRatio, item.agentTotal, item.pipelineTotal, 'Agent 参与需求单占比'),
      l3RatioVm: this.pipelineRatioCellVm(item.l3TotalRatio, item.l3Total, item.pipelineTotal, 'AI标杆管线需求单占比'),
      certTooltip: item.certNo ? `该管线已认证，认证编号：${item.certNo}` : '该管线已认证',
    }));
    const field = this.pipelineSortField();
    const direction = this.pipelineSortDirection();
    if (!field || !direction) return rows;
    rows.sort((a, b) => {
      const av = this.pipelineSortValue(a, field);
      const bv = this.pipelineSortValue(b, field);
      // 字符串列
      if (av.strValue !== undefined && bv.strValue !== undefined) {
        const cmp = av.strValue.localeCompare(bv.strValue, 'zh-CN');
        return direction === 'desc' ? -cmp : cmp;
      }
      // 数值列：无数据行始终排末尾
      if (av.hasData !== bv.hasData) return av.hasData ? -1 : 1;
      if (!av.hasData) return 0;
      return direction === 'desc' ? bv.value - av.value : av.value - bv.value;
    });
    return rows;
  });

  readonly syncingPipelineKeys = signal<ReadonlySet<string>>(new Set());
  /** 管线行右键菜单当前作用的行 */
  readonly pipelineContextRow = signal<PipelineRow | null>(null);

  /** 打开管线行右键菜单（与明细行右键同一套 contextmenu + NzContextMenuService） */
  openPipelineRowMenu(event: MouseEvent, row: PipelineRow, menu: NzDropdownMenuComponent): void {
    event.preventDefault();
    this.pipelineContextRow.set(row);
    this.contextMenu.create(event, menu);
  }

  /** 右键菜单「同步」：与行末同步按钮一致 */
  onSyncPipelineFromMenu(row: PipelineRow | null): void {
    if (!row) return;
    this.contextMenu.close();
    this.syncPipeline(row);
  }

  /** 同步该管线单据数据（异步任务，WS 完成后刷新明细与概览） */
  syncPipeline(row: PipelineRow): void {
    if (!row.hasPipeline || this.syncingPipelineKeys().has(row.syncKey)) return;
    this.submitPipelineSync([row]);
  }

  /** taskId → 该任务涉及的管线 syncKey 列表，WS 完成事件匹配后释放 */
  private readonly pendingSyncTasks = new Map<string, string[]>();

  /** 批量同步：仅同步勾选的具名管线（未指定管线不可勾选） */
  readonly batchSyncing = signal(false);
  readonly batchSyncableRows = computed(() => this.pipelineRows().filter(row => row.hasPipeline));
  readonly selectedPipelineKeys = signal<ReadonlySet<string>>(new Set());
  /** 勾选且仍在当前表格内的行（筛选/排序/切周期后自动剔除已消失的行） */
  readonly selectedPipelineRows = computed(() => {
    const keys = this.selectedPipelineKeys();
    return this.batchSyncableRows().filter(row => keys.has(row.syncKey));
  });
  readonly pipelineAllChecked = computed(() =>
    this.batchSyncableRows().length > 0 && this.selectedPipelineRows().length === this.batchSyncableRows().length);
  readonly pipelineIndeterminate = computed(() =>
    this.selectedPipelineRows().length > 0 && !this.pipelineAllChecked());

  onPipelineRowChecked(row: PipelineRow, checked: boolean): void {
    if (!row.hasPipeline) return;
    this.selectedPipelineKeys.update(keys => {
      const next = new Set(keys);
      if (checked) next.add(row.syncKey);
      else next.delete(row.syncKey);
      return next;
    });
  }

  onPipelineAllChecked(checked: boolean): void {
    this.selectedPipelineKeys.set(checked ? new Set(this.batchSyncableRows().map(row => row.syncKey)) : new Set());
  }

  syncAllPipelines(): void {
    const rows = this.selectedPipelineRows().filter(row => !this.syncingPipelineKeys().has(row.syncKey));
    if (this.batchSyncing() || rows.length === 0) return;
    this.submitPipelineSync(rows);
  }

  /**
   * 提交异步同步任务：接口返回 taskId 后，行保持「同步中」，
   * 直到 stats WS 推送匹配 taskId 的 l3_pipelines_sync_complete 事件（见 onPipelineSyncComplete）。
   */
  private submitPipelineSync(rows: PipelineRow[]): void {
    const period = this.periodParams()['period'];
    const keys = rows.map(row => row.syncKey);
    this.batchSyncing.set(true);
    this.syncingPipelineKeys.update(current => new Set([...current, ...keys]));
    this.l3Service.syncPipelines(rows.map(row => ({ groupName: row.groupName, pipelineName: row.pipelineName, period })))
      .pipe(
        finalize(() => this.batchSyncing.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: res => {
          this.selectedPipelineKeys.update(current => {
            const next = new Set(current);
            keys.forEach(key => next.delete(key));
            return next;
          });
          if (res?.taskId) {
            this.pendingSyncTasks.set(res.taskId, keys);
            this.message.info(`已提交 ${rows.length} 条管线同步，完成后自动刷新`);
          } else {
            this.clearSyncingKeys(keys);
            this.reloadDetail();
          }
        },
        error: err => {
          this.clearSyncingKeys(keys);
          this.message.error(this.resolveErrorMessage(err));
        },
      });
  }

  private clearSyncingKeys(keys: string[]): void {
    this.syncingPipelineKeys.update(current => {
      const next = new Set(current);
      keys.forEach(key => next.delete(key));
      return next;
    });
  }

  /** WS 同步完成：释放「同步中」，按 results 提示成败并刷新看板 */
  private onPipelineSyncComplete(event: L3PipelinesSyncCompleteEvent): void {
    const keys = this.pendingSyncTasks.get(event.taskId);
    if (!keys) return;
    this.pendingSyncTasks.delete(event.taskId);
    this.clearSyncingKeys(keys);

    const failed = event.results.filter(item => !item.ok);
    if (failed.length === 0) {
      this.message.success('管线同步完成');
    } else {
      const detail = failed
        .map(item => `${item.groupName} ${this.formatSyncPeriod(item.period)}：${item.detail || '同步失败'}`)
        .join('；');
      this.message.error(`${failed.length}/${event.results.length} 项同步失败：${detail}`, { nzDuration: 6000 });
    }
    if (event.results.some(item => item.ok)) this.reloadDetail();
  }

  private formatSyncPeriod(period: string): string {
    return /^\d{6}$/.test(period) ? formatMonthLabel(`${period.slice(0, 4)}-${period.slice(4)}`) : period;
  }

  /** 打开「管线需求单单号明细」弹窗：展示各口径的具体单号*/
  openPipelineTicketModal(row: PipelineRow, scope: PipelineTicketScope): void {
    if (!row.hasPipeline) return;
    const data: PipelineTicketModalData = {
      period: this.periodParams()['period'],
      groupName: row.groupName,
      pipelineName: row.pipelineName,
      pipelineTotal: row.pipelineTotal,
      agentTotal: row.agentTotal,
      l3Total: row.l3Total,
      diffTotal: row.missingTotal,
      extraTotal: row.extraTotal,
      initialScope: scope,
    };
    this.modal.create({
      nzContent: PipelineTicketModalComponent,
      nzData: data,
      nzTitle: null,
      nzFooter: null,
      nzClosable: false,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 720,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'pipeline-ticket-modal',
    });
  }

  // ============ 已认证管线表 ============
  readonly certifiedRows = signal<CertifiedPipelineRow[]>([]);
  readonly certifiedLoading = signal(false);
  readonly certifiedError = signal(false);
  /** 已认证管线表不分页（对齐「管线维度拆解」表），一次取全量 */
  private readonly CERTIFIED_FETCH_LIMIT = 500;

  /** 已认证管线只随页面级 scope（部门 / 项目组）与顶部「管线」筛选变化，与统计周期、关联人、明细表头筛选无关 */
  private certifiedScopeParams(): Record<string, string | number | boolean> {
    const params: Record<string, string | number | boolean> = {};
    if (this.isAdminRole()) {
      const dept = this.dashboardService.scopeDepartment();
      const grp = this.dashboardService.scopeGroupName();
      if (dept) params['department'] = dept;
      if (grp) params['groupName'] = grp;
    } else {
      const team = this.currentTeam();
      if (team) params['groupName'] = team;
    }
    const pipeline = this.pipeline();
    if (pipeline) params['pipelineName'] = pipeline;
    return params;
  }

  loadCertifiedPipelines(): void {
    this.certRequest?.unsubscribe();
    this.certifiedLoading.set(true);
    this.certifiedError.set(false);
    const params: L3DashboardParams = {
      ...this.certifiedScopeParams(),
      limit: this.CERTIFIED_FETCH_LIMIT,
      offset: 0,
    };
    this.certRequest = this.l3Service.getCertifiedPipelines(params)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          this.certifiedRows.set(res.results.map(item => ({ ...item, updatedLabel: this.formatInvocationAt(item.updatedAt) })));
          this.certifiedLoading.set(false);
        },
        error: () => {
          this.certifiedError.set(true);
          this.certifiedLoading.set(false);
        },
      });
  }

  // ============ 已屏蔽需求管理系统工单 ============
  readonly hiddenRows = signal<HiddenTicketRow[]>([]);
  readonly hiddenTotal = signal(0);
  readonly hiddenPageIndex = signal(1);
  readonly hiddenPageSize = signal(10);
  readonly hiddenLoading = signal(false);
  readonly hiddenError = signal(false);
  readonly selectedHiddenRowIds = signal<Set<number>>(new Set());
  readonly selectedHiddenRowCount = computed(() => this.selectedHiddenRowIds().size);
  readonly revokingHidden = signal(false);

  /** 屏蔽列表：与明细共用表头筛选（detailFilterParams）+ 独立分页 */
  loadHiddenRows(): void {
    this.hiddenRequest?.unsubscribe();
    this.hiddenLoading.set(true);
    this.hiddenError.set(false);
    const pageSize = this.hiddenPageSize();
    const pageIndex = this.hiddenPageIndex();
    const params: L3DashboardParams = {
      ...this.detailFilterParams(),
      limit: pageSize,
      offset: (pageIndex - 1) * pageSize,
    };
    this.hiddenRequest = this.l3Service.getHiddenTickets(params)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          const total = res.count ?? 0;
          const lastPage = Math.max(1, Math.ceil(total / pageSize));
          if (pageIndex > lastPage) {
            this.hiddenPageIndex.set(lastPage);
            if (total > 0) {
              this.loadHiddenRows();
              return;
            }
          }
          const rows = (res.results ?? []).map(item => ({
            ...this.mapDetailItem(item),
            hiddenAtLabel: this.formatInvocationAt(item.hiddenAt),
          }));
          this.hiddenRows.set(rows);
          this.hiddenTotal.set(total);
          // 同步剔除本页已不存在的选中项，避免批量操作命中已翻页的行
          if (this.selectedHiddenRowIds().size > 0) {
            const idsOnPage = new Set(rows.map(row => row.id));
            this.selectedHiddenRowIds.update(prev => new Set([...prev].filter(id => idsOnPage.has(id))));
          }
          this.hiddenLoading.set(false);
        },
        error: () => {
          this.hiddenError.set(true);
          this.hiddenRows.set([]);
          this.hiddenTotal.set(0);
          this.hiddenLoading.set(false);
        },
      });
  }

  onHiddenPageChange(page: number): void {
    this.hiddenPageIndex.set(page);
    this.loadHiddenRows();
  }

  onHiddenPageSizeChange(size: number): void {
    this.hiddenPageSize.set(size);
    this.hiddenPageIndex.set(1);
    this.loadHiddenRows();
  }

  /** 撤销屏蔽：与明细屏蔽同一接口，visible 置回 true */
  revokeHiddenRows(rows: HiddenTicketRow[]): void {
    if (rows.length === 0 || this.revokingHidden()) return;
    const groupName = rows[0].groupName;
    const ids = rows.map(row => row.id);
    this.revokingHidden.set(true);
    this.l3Service.setVisible(groupName, ids, true)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => this.revokingHidden.set(false)),
      )
      .subscribe({
        next: () => {
          this.selectedHiddenRowIds.set(new Set());
          this.message.success(ids.length > 1 ? `已撤销 ${ids.length} 条屏蔽` : '已撤销屏蔽');
          this.loadHiddenRows();
          this.loadDetailRows();
          this.loadOverview();
        },
        error: (err) => this.message.error(this.resolveErrorMessage(err)),
      });
  }

  onRevokeHiddenRow(row: HiddenTicketRow): void {
    this.revokeHiddenRows([row]);
  }

  onRevokeSelectedHiddenRows(): void {
    const selected = this.selectedHiddenRowIds();
    this.revokeHiddenRows(this.hiddenRows().filter(row => selected.has(row.id)));
  }

  /** 需求管理系统工单明细 / 屏蔽的需求管理系统工单两个 Tab：共用同一张表与表头筛选，仅数据源与操作列不同 */
  readonly ticketTab = signal<TicketTab>('detail');

  readonly currentTicketTotal = computed(() =>
    this.ticketTab() === 'hidden' ? this.hiddenTotal() : this.detailTotal());
  readonly currentTicketPageIndex = computed(() =>
    this.ticketTab() === 'hidden' ? this.hiddenPageIndex() : this.detailPageIndex());
  readonly currentTicketPageSize = computed(() =>
    this.ticketTab() === 'hidden' ? this.hiddenPageSize() : this.detailPageSize());

  /** 表格数据源 / 空态随 Tab 切换，模板只读 computed */
  readonly currentTicketRows = computed<DetailRow[]>(() =>
    this.ticketTab() === 'hidden' ? this.hiddenRows() : this.detailRows());
  readonly currentTicketLoading = computed(() =>
    this.ticketTab() === 'hidden' ? this.hiddenLoading() : this.detailLoading());
  readonly currentTicketError = computed(() =>
    this.ticketTab() === 'hidden' ? this.hiddenError() : this.detailError());
  readonly currentTicketEmptyText = computed(() =>
    this.ticketTab() === 'hidden' ? '暂无屏蔽单' : '暂无数据');

  setTicketTab(tab: TicketTab): void {
    if (this.ticketTab() === tab) return;
    this.ticketKeyword.set('');
    this.ticketKeywordDraft.set('');
    this.ticketKeywordFilterOpen.set(false);
    this.pipelineNameFilter.set([]);
    this.pipelineNameFilterDraft.set([]);
    this.pipelineFilterKeyword.set('');
    this.pipelineFilterOpen.set(false);
    this.groupNameFilter.set([]);
    this.groupNameFilterDraft.set([]);
    this.groupFilterKeyword.set('');
    this.groupFilterOpen.set(false);
    this.memberFilterSelection.set([]);
    this.memberFilterDraft.set([]);
    this.memberFilterSearchKeyword.set('');
    this.memberFilterOpen.set(false);
    this.phaseFilter.set({ docAnalysis: [], caseGeneration: [], testExecution: [], resultJudgment: [] });
    this.phaseFilterDraft.set([]);
    this.phaseFilterOpenKey.set(null);
    this.l3JudgmentFilter.set(null);
    this.l3JudgmentFilterDraft.set(null);
    this.reasonConditionFilter.set(createEmptyReasonConditionFilter());
    this.reasonConditionFilterDraft.set(createEmptyReasonConditionFilter());
    this.l3JudgmentFilterOpen.set(false);
    this.ticketTab.set(tab);
    this.reloadCurrentTicketRows();
  }

  onTicketPageChange(page: number): void {
    if (this.ticketTab() === 'hidden') this.onHiddenPageChange(page);
    else this.onDetailPageChange(page);
  }

  onTicketPageSizeChange(size: number): void {
    if (this.ticketTab() === 'hidden') this.onHiddenPageSizeChange(size);
    else this.onDetailPageSizeChange(size);
  }

  // ============ 明细表 ============
  readonly detailRows = signal<DetailRow[]>([]);
  readonly detailTotal = signal(0);
  readonly detailPageIndex = signal(1);
  readonly detailPageSize = signal(20);
  readonly detailLoading = signal(false);
  readonly detailError = signal(false);
  /** 明细行右键菜单当前行（屏蔽等操作目标） */
  readonly contextMenuRow = signal<DetailRow | null>(null);
  readonly blockConfirmRow = signal<DetailRow | null>(null);
  readonly blockConfirmRows = signal<DetailRow[]>([]);
  readonly selectedDetailRowIds = signal<Set<number>>(new Set());
  readonly selectedDetailRowCount = computed(() => this.selectedDetailRowIds().size);
  /** 选择列全选/半选态：按 scope 预计算，避免模板内遍历行 */
  readonly pageAllSelected = computed<Record<RowSelectScope, boolean>>(() => ({
    detail: this.allRowsSelected(this.detailRows(), this.selectedDetailRowIds()),
    hidden: this.allRowsSelected(this.hiddenRows(), this.selectedHiddenRowIds()),
  }));
  readonly pageSelectionIndeterminate = computed<Record<RowSelectScope, boolean>>(() => ({
    detail: this.pageSelectionPartial(this.detailRows(), this.selectedDetailRowIds()),
    hidden: this.pageSelectionPartial(this.hiddenRows(), this.selectedHiddenRowIds()),
  }));

  private allRowsSelected(rows: DetailRow[], selected: ReadonlySet<number>): boolean {
    return rows.length > 0 && rows.every(row => selected.has(row.id));
  }

  private pageSelectionPartial(rows: DetailRow[], selected: ReadonlySet<number>): boolean {
    const count = rows.filter(row => selected.has(row.id)).length;
    return count > 0 && count < rows.length;
  }
  private blockConfirmRef?: NzModalRef;

  // ============ 4 个环节表头多选筛选（前端本地过滤已加载的明细行；三选项：Agent主导/人工主导/未上报） ============
  readonly phaseFilterOptions = PHASE_FILTER_OPTIONS;
  /** 各环节已应用的筛选值；空数组 = 不过滤 */
  readonly phaseFilter = signal<Record<PhaseKey, BadgeStatus[]>>({
    docAnalysis: [], caseGeneration: [], testExecution: [], resultJudgment: [],
  });
  /** 当前打开的环节筛选面板对应 key（null = 全关闭，同一时刻只开一列） */
  readonly phaseFilterOpenKey = signal<PhaseKey | null>(null);
  /** 面板内待确认的勾选草稿 */
  readonly phaseFilterDraft = signal<BadgeStatus[]>([]);

  readonly docFilterOpen = computed(() => this.phaseFilterOpenKey() === 'docAnalysis');
  readonly caseFilterOpen = computed(() => this.phaseFilterOpenKey() === 'caseGeneration');
  readonly execFilterOpen = computed(() => this.phaseFilterOpenKey() === 'testExecution');
  readonly judgeFilterOpen = computed(() => this.phaseFilterOpenKey() === 'resultJudgment');
  readonly docFilterActive = computed(() => this.phaseFilter()['docAnalysis'].length > 0);
  readonly caseFilterActive = computed(() => this.phaseFilter()['caseGeneration'].length > 0);
  readonly execFilterActive = computed(() => this.phaseFilter()['testExecution'].length > 0);
  readonly judgeFilterActive = computed(() => this.phaseFilter()['resultJudgment'].length > 0);

  // L3 判定表头筛选：null = 未筛选，true/false = 是/否
  readonly l3JudgmentFilter = signal<boolean | null>(null);
  readonly l3JudgmentFilterOpen = signal(false);
  readonly l3JudgmentFilterDraft = signal<boolean | null>(null);
  /** 判定条件细分筛选：与 L3 判定结果叠加取交集；null = 不限，true = 达标，false = 未达标 */
  readonly reasonConditionFilter = signal<ReasonConditionFilter>(createEmptyReasonConditionFilter());
  readonly reasonConditionFilterDraft = signal<ReasonConditionFilter>(createEmptyReasonConditionFilter());
  readonly reasonConditionGroups = REASON_CONDITION_GROUPS;
  readonly l3JudgmentFilterActive = computed(() =>
    this.l3JudgmentFilter() !== null
    || this.leadStatus() !== null
    || REASON_CONDITION_KEYS.some(k => resolveReasonCondition(this.reasonConditionFilter()[k]) !== null));

  // 明细表「最近更新时间」排序：null 为未排序（不传 ordering，用后端默认），否则传 ordering=-last_invocation_at / last_invocation_at
  readonly detailSortDirection = signal<'asc' | 'desc' | null>(null);
  readonly detailSortOrder = computed(() => {
    const direction = this.detailSortDirection();
    if (direction === 'asc') return 'ascend';
    if (direction === 'desc') return 'descend';
    return null;
  });

  // 环节详情 popover 状态（直接持有后端 stage 对象，不再重塑字段）
  readonly activePhaseTipDetail = signal<L3StageResult | null>(null);
  readonly activePhaseTipName = signal('');
  readonly activePhaseTipStatus = signal<BadgeStatus>('none');

  // evidence 展开/收起：key = activePhaseTipKey + ':s1' / ':s2'（是否截断由 appEvidenceClamp 指令真实测量）
  private readonly evidenceExpanded = signal<Set<string>>(new Set());

  isEvidenceExpanded(key: string): boolean {
    return this.evidenceExpanded().has(key);
  }

  toggleEvidenceExpand(key: string, event: Event): void {
    event.stopPropagation();
    const next = new Set(this.evidenceExpanded());
    if (next.has(key)) next.delete(key);
    else next.add(key);
    this.evidenceExpanded.set(next);
  }

  phaseTipCoveredCount(d: L3StageResult): number {
    return d.agentCoverage?.filter(ac => ac.satisfied).length ?? 0;
  }

  phaseTipTotalDuration(d: L3StageResult): number | null {
    if (!d.qualifiedSessions || d.qualifiedSessions.length === 0) return d.durationMs ?? null;
    return d.qualifiedSessions.reduce((sum, qs) => sum + (qs.durationMs ?? 0), 0);
  }

  // L3 判定依据 popover 状态
  readonly activeL3Reason = signal<L3Reason | null>(null);

  readonly exportingPipeline = signal(false);

  exportPipeline(): void {
    if (this.exportingPipeline()) return;
    this.exportingPipeline.set(true);
    this.l3Service.exportPipeline(this.filterParams()).pipe(
      takeUntil(this.destroy$),
      finalize(() => this.exportingPipeline.set(false)),
    ).subscribe({
      next: (blob) => {
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = `管线维度拆解_${new Date().toISOString().slice(0, 10)}.xlsx`;
        a.click();
        URL.revokeObjectURL(url);
      },
      error: () => this.message.error('导出失败，请稍后重试'),
    });
  }

  readonly exportingResult = signal(false);

  exportResult(): void {
    if (this.exportingResult()) return;
    this.exportingResult.set(true);
    this.l3Service.exportResult(this.detailFilterParams()).pipe(
      takeUntil(this.destroy$),
      finalize(() => this.exportingResult.set(false)),
    ).subscribe({
      next: (blob) => {
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = `明细数据_${new Date().toISOString().slice(0, 10)}.xlsx`;
        a.click();
        URL.revokeObjectURL(url);
      },
      error: () => this.message.error('导出失败，请稍后重试'),
    });
  }

  // 移动端：badge popover 点开/关闭由 SharedModule 的 agnoMobilePopoverToggle 指令接管（开合互斥、点外部关闭）
  readonly isMobile = signal(false);
  // 当前打开的 badge：`${redmineId}:${phase}`（evidence 展开/收起 key 也基于它拼接）
  readonly activePhaseTipKey = signal<string | null>(null);
  private readonly onMqChange = (e: MediaQueryListEvent): void => this.isMobile.set(e.matches);
  private mobileMq?: MediaQueryList;


  // 环节 Agent 主导率对比：ECharts 柱状图，分母可在「上报单数 / 总单数」间切换
  readonly phaseBarDenom = signal<'reported' | 'total'>('reported');

  readonly phaseBarDenomNote = computed(() => this.phaseBarDenom() === 'reported'
    ? '分母=上报的单数（按照每个环节都涉及预估）'
    : '分母=Redmine带管线字段的总单数（按照每个环节都涉及预估）');

  readonly phaseBarDenomLabel = computed(() => this.phaseBarDenom() === 'reported' ? '上报单数' : '总单数');

  readonly phaseBarOptions = computed((): any => {
    const comparison = this.overviewData()?.phaseComparison;
    const useReported = this.phaseBarDenom() === 'reported';
    const denomLabel = this.phaseBarDenomLabel();
    const phases = PHASE_KEYS.map(key => {
      const entry = comparison?.[key] as L3PhaseComparisonEntry | undefined;
      const ratio = useReported ? (entry?.ratioReported ?? 0) : (entry?.ratioAll ?? 0);
      const total = useReported ? (entry?.totalReported ?? 0) : (entry?.totalAll ?? 0);
      return { label: PHASE_LABEL_MAP[key], led: entry?.led ?? 0, total, ratio };
    });
    return {
      grid: { top: 18, right: 8, bottom: 10, left: 8, containLabel: true },
      xAxis: {
        type: 'category',
        data: phases.map(p => p.label),
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { fontSize: 12, color: '#6b7280' },
      },
      yAxis: {
        type: 'value',
        min: 0,
        max: 100,
        axisLabel: { show: false },
        splitLine: { show: false },
      },
      series: [{
        type: 'bar',
        data: phases.map(p => p.total > 0 ? this.toPercent1(p.ratio) : 0),
        barMaxWidth: 72,
        showBackground: true,
        backgroundStyle: {
          color: 'rgba(180, 180, 180, 0.2)'
        },
        itemStyle: {
          borderRadius: [4, 4, 0, 0],
          color: {
            type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
            colorStops: [
              { offset: 0, color: '#7ba4f8' },
              { offset: 1, color: '#4a6fd0' },
            ],
          },
        },
        label: {
          show: true,
          position: 'top',
          formatter: (p: any) => {
            const entry = phases[p.dataIndex];
            return entry.total === 0 ? '—' : `${p.value}%(${entry.led}/${entry.total})`;
          },
          fontSize: 12,
          fontWeight: 600,
          color: '#374151',
        },
      }],
      tooltip: {
        trigger: 'axis',
        formatter: (params: any) => {
          const d = phases[params[0].dataIndex];
          return `${d.label}<br/>Agent 主导环节数 / ${denomLabel}：${d.led} / ${d.total}`;
        },
      },
    };
  });

  onPhaseBarDenomChange(denom: 'reported' | 'total'): void {
    this.phaseBarDenom.set(denom);
  }

  // 已激活的过滤条件 tag（全默认时为空数组，不渲染 tag-row）
  readonly activeFilterTags = computed<FilterTag[]>(() => {
    const tags: FilterTag[] = [];
    if (this.periodMode() === 'month') {
      const months = this.selectedMonth();
      months.forEach((month, i) => {
        const label = i === 0 ? `统计月份: ${formatMonthLabel(month)}` : formatMonthLabel(month);
        tags.push({ key: `month:${month}`, label, closable: months.length > 1 });
      });
    } else {
      const halfYear = this.selectedHalfYear();
      if (halfYear !== this.defaultHalfYear) {
        tags.push({ key: 'halfYear', label: `统计半年: ${this.halfYearLabel(halfYear)}`, closable: true });
      }
    }
    const pl = this.pipeline();
    if (pl) {
      const opt = this.pipelineSelectOptions().find(o => o.value === pl);
      tags.push({ key: 'pipeline', label: `管线: ${opt?.label ?? pl}`, closable: true });
    }
    const memberName = this.selectedMemberName();
    if (memberName) tags.push({ key: 'member', label: `关联人: ${memberName}`, closable: true });
    const ls = this.leadStatus();
    const versions = this.versionFilter();
    versions.forEach((version, i) => {
      const label = i === 0 ? `版本: ${version.groupName} · ${version.label}` : `${version.groupName} · ${version.label}`;
      tags.push({ key: `version:${versionKeyOf(version)}`, label, closable: true });
    });
    return tags;
  });

  ngOnInit(): void {
    this.mobileMq = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.isMobile.set(this.mobileMq.matches);
    this.mobileMq.addEventListener('change', this.onMqChange);

    this.isAdminRole.set(!!(this.userRole.isSysAdmin() || this.userRole.isDepartmentAdmin()));
    this.loadFilters();
    if (this.isAdminRole()) this.loadGroupFilterOptions(); // 管理员提前加载项目组，供表头及版本筛选使用

    this.loadDetailRows();
    this.loadOverview();
    this.loadCertifiedPipelines();

    // 管线异步同步完成（stats WS）：start() 幂等；订阅随组件销毁
    this.dashboardWsService.start();
    this.dashboardWsService.l3PipelinesSyncComplete$
      .pipe(takeUntil(this.destroy$))
      .subscribe(event => this.onPipelineSyncComplete(event));

    // userInfo 就绪/变化 → 同步 isAdminRole（驱动 filterParams 重算）；值未变时跳过，避免 BehaviorSubject 重放导致重复请求
    this.userRole.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe(() => {
      const isAdmin = !!(this.userRole.isSysAdmin() || this.userRole.isDepartmentAdmin());
      if (isAdmin === this.isAdminRole()) return;
      this.isAdminRole.set(isAdmin);
      this.versionActiveGroup.set(null);
      if (isAdmin) this.loadGroupFilterOptions();
      this.loadFilters();
      this.reloadDetail();
      this.loadCertifiedPipelines();
    });

    // 顶部部门级联变更 → 管线选项随部门变化；已选管线等新选项回来后再决定是否保留
    this.dashboardService.scopeChange$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.reloadAfterPipelineOptions();
    });

    // 项目组切换 → 同步 currentTeam（驱动 filterParams 重算）→ 重新拉取明细 + 概览 + 筛选项
    // 跳过 BehaviorSubject 初始 undefined + 订阅时的重放值
    this.userRole.selectTeamChange
      .pipe(filter(v => v !== undefined), skip(1), takeUntil(this.destroy$))
      .subscribe(team => {
        this.currentTeam.set(team ?? null);
        if (!this.isAdminRole()) this.versionActiveGroup.set(null);
        this.reloadAfterPipelineOptions();
      });
  }

  ngOnDestroy(): void {
    this.mobileMq?.removeEventListener('change', this.onMqChange);
    this.detailRequest?.unsubscribe();
    this.overviewRequest?.unsubscribe();
    this.filterRequest?.unsubscribe();
    this.certRequest?.unsubscribe();
    this.hiddenRequest?.unsubscribe();
    this.cleanupPipelineColResize();
    this.destroy$.next();
    this.destroy$.complete();
  }

  removeTag(key: string): void {
    if (key.startsWith('month:')) {
      if (this.selectedMonth().length <= 1) return;
      const month = key.slice('month:'.length);
      const next = this.selectedMonth().filter(m => m !== month);
      this.selectedMonth.set(next);
      this.monthDraft.set(next);
    }
    else if (key === 'halfYear') this.selectedHalfYear.set(this.defaultHalfYear);
    else if (key === 'pipeline') {
      this.pipeline.set(null);
      this.loadCertifiedPipelines();
    }
    else if (key === 'member') {
      this.selectedMemberName.set(null);
      this.selectedMemberEmail.set(null);
    }
    else if (key === 'lead') this.leadStatus.set(null);
    else if (key.startsWith('version:')) {
      this.removeVersionFilterItem(key.slice('version:'.length));
      return;
    }
    this.reloadDetail();
  }

  resetFilter(): void {
    const hadPipeline = !!this.pipeline();
    this.periodMode.set('month');
    this.selectedMonth.set([...this.defaultMonth]);
    this.monthDraft.set([...this.defaultMonth]);
    this.selectedHalfYear.set(this.defaultHalfYear);
    this.pipeline.set(null);
    this.pipelineNameFilter.set([]);
    this.groupNameFilter.set([]);
    this.ticketKeyword.set('');
    this.ticketKeywordDraft.set('');
    this.ticketKeywordFilterOpen.set(false);
    this.memberFilterSelection.set([]);
    this.memberFilterDraft.set([]);
    this.leadStatus.set(null);
    this.phaseFilter.set({ docAnalysis: [], caseGeneration: [], testExecution: [], resultJudgment: [] });
    this.l3JudgmentFilter.set(null);
    this.reasonConditionFilter.set(createEmptyReasonConditionFilter());
    this.versionFilter.set([]);
    this.versionFilterDraft.set([]);
    this.versionDropdownOpen.set(false);
    this.reloadDetail();
    if (hadPipeline) this.loadCertifiedPipelines();
  }

  onPipelineChange(value: string | null): void {
    this.pipeline.set(value);
    this.clearMember(); // 切换管线时清空关联人
    this.reloadDetail();
    this.loadCertifiedPipelines();
  }

  onPeriodModeChange(mode: PeriodMode): void {
    this.periodMode.set(mode);
    this.clearPeriodScopedFilters();
    this.reloadDetail();
  }

  /** 面板展开时的勾选/取消勾选、或未展开时直接点标签删除叉：均落到草稿。 */
  onMonthDraftChange(month: string[]): void {
    this.monthDraft.set(month);
    if (!this.monthSelectOpen()) {
      // 面板未展开（如直接点标签上的删除叉）没有"待确认"的中间态，直接提交
      this.commitMonthSelection(month);
    }
  }

  selectAllMonths(): void {
    this.monthDraft.set(this.monthOptions.map(m => m.value));
  }

  clearAllMonths(): void {
    this.monthDraft.set([]);
  }

  onMonthSelectOpenChange(open: boolean): void {
    this.monthSelectOpen.set(open);
    if (open) {
      this.monthDraft.set([...this.selectedMonth()]);
    }
  }

  confirmMonthSelection(): void {
    if (this.monthDraft().length === 0) {
      this.message.warning('请至少选择一个月份');
      return;
    }
    this.commitMonthSelection(this.monthDraft());
    this.monthSelectOpen.set(false);
  }

  private commitMonthSelection(month: string[]): void {
    this.selectedMonth.set(month);
    this.clearPeriodScopedFilters();
    this.reloadDetail();
  }

  onHalfYearChange(halfYear: string): void {
    this.selectedHalfYear.set(halfYear);
    this.clearPeriodScopedFilters();
    this.reloadDetail();
  }

  private clearPeriodScopedFilters(): void {
    // 版本按统计周期归属：切换周期后旧版本不再适用，清空已选（缓存按 groupName@period 自动隔离，无需手动清）
    this.versionFilter.set([]);
    this.versionFilterDraft.set([]);
    this.versionActiveGroup.set(null);
  }

  onTicketKeywordInput(value: string): void {
    this.ticketKeywordDraft.set(value);
  }

  onTicketKeywordFilterVisibleChange(visible: boolean): void {
    if (visible) this.ticketKeywordDraft.set(this.ticketKeyword());
    this.ticketKeywordFilterOpen.set(visible);
  }

  clearTicketKeywordFilter(): void {
    this.ticketKeywordDraft.set('');
    this.ticketKeyword.set('');
    this.ticketKeywordFilterOpen.set(false);
    this.reloadCurrentTicketRows();
  }

  confirmTicketKeywordFilter(): void {
    const keyword = this.ticketKeywordDraft().trim();
    this.ticketKeyword.set(keyword);
    this.ticketKeywordFilterOpen.set(false);
    this.reloadCurrentTicketRows();
  }

  onMemberSearchChange(keyword: string): void {
    this.memberSearchKeyword.set(keyword);
  }

  /** 点击搜索结果：落库为筛选值并重新拉取明细 + 概览 */
  selectMember(vm: MemberSearchVm): void {
    this.selectedMemberName.set(vm.name);
    this.selectedMemberEmail.set(vm.email);
    this.memberSearchKeyword.set('');
    this.reloadDetail();
  }

  /** 清空已选关联人（不触发请求，由调用方决定是否重载） */
  clearMember(): void {
    this.selectedMemberName.set(null);
    this.selectedMemberEmail.set(null);
    this.memberSearchKeyword.set('');
  }

  /** 点击已选 chip：清空并聚焦输入框，方便重新搜索 */
  onMemberChipClick(): void {
    const hadSelection = !!this.selectedMemberName();
    this.clearMember();
    this.focusMemberSearch();
    if (hadSelection) this.reloadDetail();
  }

  onMemberClearClick(): void {
    this.clearMember();
    this.focusMemberSearch();
    this.reloadDetail();
  }

  private focusMemberSearch(): void {
    setTimeout(() => this.memberSearchInputRef?.nativeElement.focus(), 0);
  }

  onLeadStatusChange(value: boolean | null): void {
    this.leadStatus.set(value);
    this.reloadDetail();
  }

  onDetailPageChange(page: number): void {
    this.detailPageIndex.set(page);
    this.loadDetailRows();
  }

  onDetailPageSizeChange(size: number): void {
    this.detailPageSize.set(size);
    this.onDetailPageChange(1);
  }

  /** 打开明细行右键菜单（ng-zorro 推荐用法：contextmenu 事件 + NzContextMenuService） */
  openDetailRowMenu(event: MouseEvent, row: DetailRow, menu: NzDropdownMenuComponent): void {
    event.preventDefault();
    this.contextMenuRow.set(row);
    this.contextMenu.create(event, menu);
  }

  onBlockRow(row: DetailRow | null): void {
    if (!row) return;
    this.contextMenu.close();
    this.openBlockConfirm([row]);
  }

  onBlockSelectedRows(): void {
    const selectedIds = this.selectedDetailRowIds();
    const rows = this.detailRows().filter(row => selectedIds.has(row.id));
    if (rows.length === 0) return;
    this.openBlockConfirm(rows);
  }

  onSyncRow(row: DetailRow | null): void {
    if (!row) return;
    this.contextMenu.close();
    this.syncRows([row]);
  }

  onSyncSelectedRows(): void {
    const selectedIds = this.selectedDetailRowIds();
    const rows = this.detailRows().filter(row => selectedIds.has(row.id));
    if (rows.length === 0) return;
    this.syncRows(rows);
  }

  onSyncIssueStatusRow(row: DetailRow | null): void {
    if (!row) return;
    this.contextMenu.close();
    this.syncIssueStatus([row]);
  }

  onSyncIssueStatusSelectedRows(): void {
    const selectedIds = this.selectedDetailRowIds();
    const rows = this.detailRows().filter(row => selectedIds.has(row.id));
    if (rows.length === 0) return;
    this.syncIssueStatus(rows);
  }

  readonly syncingIssueStatus = signal(false);

  /** 从需求管理系统回写单据状态 */
  private syncIssueStatus(rows: DetailRow[]): void {
    if (this.syncingIssueStatus()) return;
    const groupName = rows[0].groupName;
    const redmineIds = rows.map(row => row.redmineId);
    this.syncingIssueStatus.set(true);
    this.l3Service.syncIssueStatus(groupName, redmineIds)
      .pipe(finalize(() => this.syncingIssueStatus.set(false)), takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.selectedDetailRowIds.update(selectedIds => {
            const next = new Set(selectedIds);
            rows.forEach(row => next.delete(row.id));
            return next;
          });
          this.message.success('Redmine同步完成');
          this.reloadDetail();
        },
        error: (err) => this.message.error(this.resolveErrorMessage(err)),
      });
  }

  private syncRows(rows: DetailRow[]): void {
    const groupName = rows[0].groupName;
    const ids = rows.map(row => row.id);
    this.l3Service.syncRatio(ids, groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.selectedDetailRowIds.update(selectedIds => {
            const next = new Set(selectedIds);
            ids.forEach(id => next.delete(id));
            return next;
          });
          this.message.success(rows.length > 1 ? `已同步 ${rows.length} 条` : '已同步');
          this.loadDetailRows();
          this.loadOverview();
        },
        error: (err) => this.message.error(this.resolveErrorMessage(err)),
      });
  }

  /** 选择列：明细表 / 屏蔽表共用模板，按 scope 取各自的选中集合 */
  isRowSelected(scope: RowSelectScope, rowId: number): boolean {
    return this.selectionSignalOf(scope)().has(rowId);
  }

  toggleRowSelection(scope: RowSelectScope, row: DetailRow, checked: boolean): void {
    this.selectionSignalOf(scope).update(ids => {
      const next = new Set(ids);
      if (checked) next.add(row.id);
      else next.delete(row.id);
      return next;
    });
  }

  togglePageSelection(scope: RowSelectScope, checked: boolean): void {
    const rows = scope === 'hidden' ? this.hiddenRows() : this.detailRows();
    this.selectionSignalOf(scope).update(ids => {
      const next = new Set(ids);
      for (const row of rows) {
        if (checked) next.add(row.id);
        else next.delete(row.id);
      }
      return next;
    });
  }

  private selectionSignalOf(scope: RowSelectScope) {
    return scope === 'hidden' ? this.selectedHiddenRowIds : this.selectedDetailRowIds;
  }

  private openBlockConfirm(rows: DetailRow[]): void {
    this.blockConfirmRows.set(rows);
    this.blockConfirmRow.set(rows[0] ?? null);
    this.blockConfirmRef = this.modal.create({
      nzContent: this.blockConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  cancelBlockConfirm(): void {
    this.blockConfirmRef?.destroy();
    this.blockConfirmRef = undefined;
    this.blockConfirmRow.set(null);
    this.blockConfirmRows.set([]);
  }

  confirmBlockRow(): void {
    const rows = this.blockConfirmRows();
    if (rows.length === 0) return;
    const groupName = rows[0].groupName;
    const ids = rows.map(row => row.id);
    this.l3Service.setVisible(groupName, ids, false)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.selectedDetailRowIds.update(selectedIds => {
            const next = new Set(selectedIds);
            ids.forEach(id => next.delete(id));
            return next;
          });
          this.cancelBlockConfirm();
          this.message.success(rows.length > 1 ? `已屏蔽 ${rows.length} 条` : '已屏蔽');
          this.loadDetailRows();
          this.loadOverview();
          if (this.ticketTab() === 'hidden') this.loadHiddenRows();
        },
        error: (err) => this.message.error(this.resolveErrorMessage(err)),
      });
  }

  /** nz-table 排序：写回 signal，向后台发送 ordering 参数 */
  onDetailSortOrderChange(order: 'ascend' | 'descend' | null): void {
    this.detailSortDirection.set(order === 'ascend' ? 'asc' : order === 'descend' ? 'desc' : null);
    this.reloadCurrentTicketRows();
  }

  /**
   * nz-popover 可见性变化：经 nzPopoverTrigger="click" 驱动开合（CDK overlay 渲染，脱离表格滚动容器裁剪，
   * 点击面板外任意处自动关闭）。打开时从已应用值初始化待勾选草稿（无已应用值时回填顶部「管线」单选，做到两处联动）。
   */
  onPipelineFilterVisibleChange(visible: boolean): void {
    if (visible) {
      const applied = this.pipelineNameFilter();
      const top = this.pipeline();
      this.pipelineNameFilterDraft.set(applied.length > 0 ? [...applied] : (top ? [top] : []));
      this.pipelineFilterKeyword.set('');
    }
    this.pipelineFilterOpen.set(visible);
  }

  onPipelineFilterKeywordChange(value: string): void {
    this.pipelineFilterKeyword.set(value);
  }

  isPipelineFilterChecked(name: string): boolean {
    return this.pipelineNameFilterDraft().includes(name);
  }

  togglePipelineFilterOption(name: string): void {
    const draft = this.pipelineNameFilterDraft();
    this.pipelineNameFilterDraft.set(
      draft.includes(name) ? draft.filter(n => n !== name) : [...draft, name],
    );
  }

  /** 清空：清空顶部/表头管线筛选，关闭面板并重新拉取明细与概览 */
  clearPipelineFilterDraft(): void {
    const hadTopPipeline = !!this.pipeline();
    this.pipelineNameFilterDraft.set([]);
    this.pipelineNameFilter.set([]);
    this.pipeline.set(null);
    this.clearMember();
    this.pipelineFilterOpen.set(false);
    this.reloadCurrentTicketRows();
    if (hadTopPipeline) {
      this.loadOverview();
      this.loadCertifiedPipelines();
    }
  }

  /** 确定：写回已应用筛选值，关闭面板并重新拉取明细；若覆盖顶部单选，则清空顶部并刷新概览 */
  confirmPipelineFilter(): void {
    const hadTopPipeline = !!this.pipeline();
    this.pipelineNameFilter.set([...this.pipelineNameFilterDraft()]);
    if (this.pipelineNameFilterDraft().length > 0) {
      this.pipeline.set(null);
      this.clearMember();
    }
    this.pipelineFilterOpen.set(false);
    this.reloadCurrentTicketRows();
    if (hadTopPipeline && this.pipelineNameFilterDraft().length > 0) {
      this.loadOverview();
      this.loadCertifiedPipelines();
    }
  }

  // ============ 「项目组」表头筛选方法 ============

  onGroupFilterVisibleChange(visible: boolean): void {
    if (visible) {
      this.groupNameFilterDraft.set([...this.groupNameFilter()]);
      this.groupFilterKeyword.set('');
      this.loadGroupFilterOptions();
    }
    this.groupFilterOpen.set(visible);
  }

  private loadGroupFilterOptions(): void {
    if (!this.isAdminRole()) return;
    if (this.groupOptionsLoaded) {
      if (!this.versionActiveGroup()) this.initVersionActiveGroup();
      return;
    }
    this.groupOptionsLoaded = true;
    this.dashboardService.getDepartmentOptions(true).pipe(takeUntil(this.destroy$)).subscribe({
      next: (list: DeptOption[]) => {
        const groups = Array.from(
          new Set(list.flatMap(d => d.groups).filter(Boolean))
        ).sort((a, b) => a.localeCompare(b, 'zh-CN'));
        this.groupFilterAllOptions.set(groups);
        this.initVersionActiveGroup();
      },
      error: () => { this.groupOptionsLoaded = false; },
    });
  }

  onGroupFilterKeywordChange(value: string): void {
    this.groupFilterKeyword.set(value);
  }

  isGroupFilterChecked(name: string): boolean {
    return this.groupNameFilterDraft().includes(name);
  }

  toggleGroupFilterOption(name: string): void {
    const draft = this.groupNameFilterDraft();
    this.groupNameFilterDraft.set(
      draft.includes(name) ? draft.filter(n => n !== name) : [...draft, name],
    );
  }

  clearGroupFilterDraft(): void {
    this.groupNameFilterDraft.set([]);
    this.groupNameFilter.set([]);
    this.groupFilterOpen.set(false);
    this.reloadCurrentTicketRows();
  }

  confirmGroupFilter(): void {
    this.groupNameFilter.set([...this.groupNameFilterDraft()]);
    this.groupFilterOpen.set(false);
    this.reloadCurrentTicketRows();
  }

  onPhaseFilterVisibleChange(key: PhaseKey, visible: boolean): void {
    if (visible) {
      this.phaseFilterDraft.set([...this.phaseFilter()[key]]);
      this.phaseFilterOpenKey.set(key);
    } else {
      this.phaseFilterOpenKey.set(null);
    }
  }

  isPhaseFilterChecked(value: BadgeStatus): boolean {
    return this.phaseFilterDraft().includes(value);
  }

  togglePhaseFilterOption(value: BadgeStatus): void {
    const draft = this.phaseFilterDraft();
    this.phaseFilterDraft.set(
      draft.includes(value) ? draft.filter(v => v !== value) : [...draft, value],
    );
  }

  /** 清空：清空该列筛选并关闭面板，触发后台查询 */
  clearPhaseFilterDraft(): void {
    const key = this.phaseFilterOpenKey();
    if (!key) return;
    this.phaseFilter.update(f => ({ ...f, [key]: [] }));
    this.phaseFilterOpenKey.set(null);
    this.reloadCurrentTicketRows();
  }

  /** 确定：写回已勾选值并关闭面板，触发后台查询 */
  confirmPhaseFilter(): void {
    const key = this.phaseFilterOpenKey();
    if (!key) return;
    this.phaseFilter.update(f => ({ ...f, [key]: [...this.phaseFilterDraft()] }));
    this.phaseFilterOpenKey.set(null);
    this.reloadCurrentTicketRows();
  }

  onL3JudgmentFilterVisibleChange(visible: boolean): void {
    if (visible) {
      this.l3JudgmentFilterDraft.set(this.l3JudgmentFilter() !== null ? this.l3JudgmentFilter() : this.leadStatus());
      this.reasonConditionFilterDraft.set(this.cloneReasonConditionFilter(this.reasonConditionFilter()));
    }
    this.l3JudgmentFilterOpen.set(visible);
  }

  private cloneReasonConditionFilter(src: ReasonConditionFilter): ReasonConditionFilter {
    return {
      reasonCondition1: { ...src.reasonCondition1 },
      reasonCondition2: { ...src.reasonCondition2 },
      reasonCondition3: { ...src.reasonCondition3 },
    };
  }

  /** 勾选/取消勾选某条件的「达标 / 未达标」：两项可同时勾选（等同不限） */
  onReasonConditionDraftChange(key: ReasonConditionKey, field: keyof ReasonConditionChoice, checked: boolean): void {
    this.reasonConditionFilterDraft.update(d => ({ ...d, [key]: { ...d[key], [field]: checked } }));
  }

  clearL3JudgmentFilter(): void {
    const hadTopLeadStatus = this.leadStatus() !== null;
    this.l3JudgmentFilter.set(null);
    this.l3JudgmentFilterDraft.set(null);
    this.reasonConditionFilter.set(createEmptyReasonConditionFilter());
    this.reasonConditionFilterDraft.set(createEmptyReasonConditionFilter());
    this.leadStatus.set(null);
    this.l3JudgmentFilterOpen.set(false);
    this.reloadCurrentTicketRows();
    if (hadTopLeadStatus) {
      this.loadOverview();
    }
  }

  confirmL3JudgmentFilter(): void {
    const hadTopLeadStatus = this.leadStatus() !== null;
    this.l3JudgmentFilter.set(this.l3JudgmentFilterDraft());
    this.reasonConditionFilter.set(this.cloneReasonConditionFilter(this.reasonConditionFilterDraft()));
    if (this.l3JudgmentFilterDraft() !== null) {
      this.leadStatus.set(null);
    }
    this.l3JudgmentFilterOpen.set(false);
    this.reloadCurrentTicketRows();
    if (hadTopLeadStatus && this.l3JudgmentFilterDraft() !== null) {
      this.loadOverview();
    }
  }

  /** nz-popover 可见性变化：打开面板时用已应用筛选初始化草稿，并重置搜索关键词 */
  onMemberFilterVisibleChange(visible: boolean): void {
    if (visible) {
      const applied = this.memberFilterSelection();
      const topMember = this.selectedMemberEmail() ? { name: this.selectedMemberName()!, email: this.selectedMemberEmail()! } : null;
      this.memberFilterDraft.set(applied.length > 0 ? [...applied] : (topMember ? [topMember] : []));
      this.memberFilterSearchKeyword.set('');
    }
    this.memberFilterOpen.set(visible);
  }

  onMemberFilterSearchChange(keyword: string): void {
    this.memberFilterSearchKeyword.set(keyword);
  }

  /** 点击搜索结果：追加进草稿列表（按 email 去重），不立即请求后台 */
  selectMemberFilter(vm: MemberSearchVm): void {
    this.memberFilterDraft.update(list =>
      list.some(m => m.email === vm.email) ? list : [...list, { name: vm.name, email: vm.email }],
    );
    this.memberFilterSearchKeyword.set('');
    this.focusMemberFilterSearch();
  }

  /** 移除草稿关联人单项，不立即请求后台 */
  removeMemberFilterItem(name: string): void {
    this.memberFilterDraft.update(list => list.filter(m => m.name !== name));
  }

  /** 清空关联人筛选，关闭面板并请求后台 */
  clearMemberFilterDraft(): void {
    const hadTopMember = !!this.selectedMemberName();
    this.memberFilterDraft.set([]);
    this.memberFilterSelection.set([]);
    if (hadTopMember) {
      this.clearMember();
    } else {
      this.memberFilterSearchKeyword.set('');
    }
    this.memberFilterOpen.set(false);
    this.reloadCurrentTicketRows();
    if (hadTopMember) {
      this.loadOverview();
    }
  }

  /** 确认后应用关联人筛选，关闭面板并请求后台 */
  confirmMemberFilter(): void {
    this.memberFilterSelection.set([...this.memberFilterDraft()]);
    const hadTopMember = !!this.selectedMemberName();
    if (this.memberFilterDraft().length > 0) {
      this.clearMember();
    }
    this.memberFilterOpen.set(false);
    this.reloadCurrentTicketRows();
    if (hadTopMember && this.memberFilterDraft().length > 0) {
      this.loadOverview();
    }
  }

  private focusMemberFilterSearch(): void {
    setTimeout(() => this.memberFilterSearchInputRef?.nativeElement.focus(), 0);
  }

  /**
   * 部门 / 项目组变化后刷新。
   * 已选管线要等新选项返回再查询，避免用新部门没有的管线去请求。
   */
  private reloadAfterPipelineOptions(): void {
    const waiting = !!this.pipeline() || this.pipelineNameFilter().length > 0;
    if (!waiting) {
      this.reloadDetail();
      this.loadCertifiedPipelines();
      this.loadFilters();
      return;
    }
    this.detailRequest?.unsubscribe();
    this.overviewRequest?.unsubscribe();
    this.hiddenRequest?.unsubscribe();
    this.detailLoading.set(true);
    this.overviewLoading.set(true);
    this.hiddenLoading.set(true);
    this.loadFilters(true);
  }

  /** 按当前部门 / 项目组拉取管线选项，并丢掉新选项里已经不存在的管线选中值 */
  private loadFilters(reloadAfter = false): void {
    const isAdmin = this.isAdminRole();
    const dept = isAdmin ? this.dashboardService.scopeDepartment() : null;
    const grp = isAdmin ? this.dashboardService.scopeGroupName() : this.currentTeam();
    this.filterLoading.set(true);
    this.filterRequest?.unsubscribe();
    this.filterRequest = this.filterService.getFilters(dept, grp)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: data => {
          this.filterData.set(data);
          this.filterLoading.set(false);
          const pipelineChanged = this.dropUnavailablePipeline(data);
          // 已认证管线随 scope 变化重拉；管线被清掉时也需按最终管线值重新请求
          if (reloadAfter || pipelineChanged) {
            this.reloadDetail();
            this.loadCertifiedPipelines();
          }
        },
        error: () => {
          this.filterLoading.set(false);
          if (reloadAfter) {
            this.reloadDetail();
            this.loadCertifiedPipelines();
          }
        },
      });
  }

  /** 当前管线不在新选项中时清空。返回已生效筛选是否发生变化。 */
  private dropUnavailablePipeline(data: PipelineFilter | null): boolean {
    const names = new Set(flattenPipelineNames(data));
    let changed = false;

    const current = this.pipeline();
    if (current && !names.has(current)) {
      this.pipeline.set(null);
      changed = true;
    }

    const applied = this.pipelineNameFilter();
    if (applied.some(name => !names.has(name))) {
      this.pipelineNameFilter.set(applied.filter(name => names.has(name)));
      changed = true;
    }

    const draft = this.pipelineNameFilterDraft();
    if (draft.some(name => !names.has(name))) {
      this.pipelineNameFilterDraft.set(draft.filter(name => names.has(name)));
    }

    return changed;
  }

  private reloadDetail(): void {
    this.reloadCurrentTicketRows();
    this.loadOverview();
  }

  private reloadCurrentTicketRows(): void {
    if (this.ticketTab() === 'hidden') {
      this.onHiddenPageChange(1);
    } else {
      this.onDetailPageChange(1);
    }
  }

  private periodParams(): Record<string, string> {
    if (this.periodMode() === 'month') {
      return { period: this.selectedMonth().map(toPeriodValue).join(',') };
    }
    const option = this.halfYearOptions.find(item => item.value === this.selectedHalfYear()) ?? this.halfYearOptions[0];
    return option
      ? { period: `${toPeriodValue(option.startMonth)}-${toPeriodValue(option.endMonth)}` }
      : { period: this.selectedMonth().map(toPeriodValue).join(',') };
  }

  private versionPeriodParams(): string | Record<string, string> {
    return this.periodParams()['period'];
  }

  private periodCacheKey(): string {
    return this.periodParams()['period'];
  }

  private halfYearLabel(value: string): string {
    return this.halfYearOptions.find(item => item.value === value)?.label ?? value;
  }

  loadDetailRows(): void {
    this.detailRequest?.unsubscribe();
    this.detailLoading.set(true);
    this.detailError.set(false);
    const pageSize = this.detailPageSize();
    const pageIndex = this.detailPageIndex();
    const direction = this.detailSortDirection();
    const params: L3DashboardParams = {
      ...this.detailFilterParams(),
      limit: pageSize,
      offset: (pageIndex - 1) * pageSize,
    };
    if (direction) {
      params['ordering'] = direction === 'desc' ? '-last_updated_at' : 'last_updated_at';
    }
    this.detailRequest = this.l3Service.getDashboard(params)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          this.detailTotal.set(res.count);
          this.detailRows.set(res.results.map(item => this.mapDetailItem(item)));
          this.detailLoading.set(false);
        },
        error: () => {
          this.detailError.set(true);
          this.detailLoading.set(false);
        },
      });
  }

  /** 拉取概览数据（KPI 卡片 + 环节对比图 + 管线拆解表），参数与 getDashboard 一致但无分页 */
  loadOverview(): void {
    this.overviewRequest?.unsubscribe();
    this.overviewLoading.set(true);
    this.overviewError.set(false);
    this.overviewRequest = this.l3Service.getOverview(this.filterParams())
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: res => {
          this.overviewData.set(res);
          this.overviewLoading.set(false);
        },
        error: () => {
          this.overviewError.set(true);
          this.overviewLoading.set(false);
        },
      });
  }

  private mapDetailItem(item: L3DashboardItem): DetailRow {
    const users = item.relatedUser ?? [];
    const [owner, ...rest] = users;
    const collaboratorViews: PersonBrief[] = rest.map(u => {
      const displayName = this.relatedUserDisplayName(u);
      return {
        name: displayName,
        initial: displayName.charAt(0),
        avatarColor: this.avatarColor(displayName),
      };
    });
    const ownerName = this.relatedUserDisplayName(owner ?? { name: '', email: '' });
    return {
      ...item,
      ownerName,
      ownerDisplayName: ownerName,
      ownerInitial: ownerName.charAt(0),
      ownerColor: ownerName ? this.avatarColor(ownerName) : '#8b93a7',
      collaboratorViews,
      collaboratorNames: collaboratorViews.length > 0
        ? '协作人：' + collaboratorViews.map(c => c.name).join('、')
        : '',
      lastUpdated: this.formatInvocationAt(item.lastUpdatedAt),
    };
  }

  /** 相关人展示名：name 为空时回退 email；含 @ 视为邮箱，只取 @ 前缀 */
  private relatedUserDisplayName(user: L3DashboardRelatedUser): string {
    const raw = (user.name || '').trim() || (user.email || '').trim();
    const at = raw.indexOf('@');
    return at > 0 ? raw.slice(0, at) : raw;
  }

  /** 后端 level → 徽标档位，模板直接调用（O(1)） */
  badgeClass(level: string | undefined): BadgeStatus {
    if (level === 'led') return 'agent';
    if (level === 'involved') return 'human';
    return 'none';
  }

  /** 毫秒时长 → 「N分N秒」，popover 内按需调用（非热路径） */
  formatDuration(ms: number | null | undefined): string {
    if (!ms) return '—';
    const totalSec = Math.round(ms / 1000);
    const hour = Math.floor(totalSec / 3600);
    const min = Math.floor((totalSec % 3600) / 60);
    const sec = totalSec % 60;
    if (hour > 0) return `${hour}小时${min}分${sec}秒`;
    if (min > 0) return `${min}分${sec}秒`;
    return `${sec}秒`;
  }

  /** sessionId 首段（横线分隔）拼接展示，如 "sess-1sifdx" */
  sessionShortLabel(sessionId: string): string {
    return 'sess-' + sessionId.split('-')[0];
  }

  /** 新标签页打开会话页面（URL 携带 session/tab query，新页初始化时自行加载该会话） */
  openSession(sessionLink: string): void {
    window.open(sessionLink, '_blank', 'noopener');
  }

  /** ISO 时刻 → 「MM-DD HH:mm」 */
  formatInvocationAt(isoStr: string | null | undefined): string {
    if (!isoStr) return '—';
    const d = new Date(isoStr);
    if (isNaN(d.getTime())) return isoStr;
    const m = String(d.getMonth() + 1).padStart(2, '0');
    const day = String(d.getDate()).padStart(2, '0');
    const h = String(d.getHours()).padStart(2, '0');
    const min = String(d.getMinutes()).padStart(2, '0');
    return `${m}-${day} ${h}:${min}`;
  }

  /** ratio-bg 色调：≥0.7 蓝（high）/ <0.4 红（low）/ 其余橙（mid）— O(1)，模板可直接调用 */
  ratioTone(ratio: number): 'high' | 'mid' | 'low' {
    if (ratio >= 0.7) return 'high';
    if (ratio < 0.4) return 'low';
    return 'mid';
  }

  /** KPI 卡片百分比文案（保留两位小数）：null/undefined 显示破折号（区分 0% 与无数据） */
  private percentLabel(ratio: number | null | undefined): string {
    if (ratio === null || ratio === undefined) return '—';
    return `${(ratio * 100).toFixed(2)}%`;
  }

  /** led / total 通用比率：total=0 时 ratio=0、hasData=false，用于单元格 / 图表 / 排序统一口径 */
  private ratioOf(led: number, total: number): { ratio: number; hasData: boolean } {
    return { ratio: total === 0 ? 0 : led / total, hasData: total > 0 };
  }

  /** ratio → 保留 1 位小数的百分比数值（不带 % 符号），供徽标文案 / 图表统一复用 */
  private toPercent1(ratio: number): number {
    return Math.round(ratio * 1000) / 10;
  }

  /** 主导率单元格通用 hover 文案：有数据展示「前缀：分子 / 分母（说明）」，否则展示空态文案 */
  private ratioTooltip(hasData: boolean, prefix: string, numerator: number, denominator: number, emptyText: string): string {
    return hasData ? `${prefix}：${numerator} / ${denominator}（分子Agent主导数 / 分母已执行数）` : emptyText;
  }

  /** 排序取值；字符串列以 localeCompare 特殊处理，由 pipelineRows computed 调用 */
  private pipelineSortValue(item: L3PipelineBreakdownItem, field: PipelineSortField): { value: number; strValue?: string; hasData: boolean } {
    if (field === 'groupName') return { value: 0, strValue: item.groupName ?? '', hasData: true };
    if (field === 'pipelineName') return { value: 0, strValue: item.pipelineName ?? '', hasData: true };
    if (field === 'pipelineTotal') return { value: item.pipelineTotal, hasData: true };
    if (field === 'agentTotal') return { value: item.agentTotal, hasData: true };
    if (field === 'agentTotalRatio') return { value: item.agentTotalRatio ?? -1, hasData: item.agentTotalRatio !== null };
    if (field === 'l3Total') return { value: item.l3Total, hasData: true };
    return { value: item.l3TotalRatio ?? -1, hasData: item.l3TotalRatio !== null };
  }

  /** 占比列进度条视图模型（null ratio → 无数据显示 —） */
  pipelineRatioCellVm(ratio: number | null, numerator: number, denominator: number, label: string): RatioCellVm {
    const hasData = ratio !== null;
    const r = ratio ?? 0;
    return {
      ratio: r,
      label: hasData ? `${this.toPercent1(r)}%` : '—',
      tone: this.ratioTone(r),
      tooltip: hasData ? `${label}：${numerator} / ${denominator}` : '暂无数据',
    };
  }

  /** 点击列头切换排序（nz-table nzSortOrderChange）：写回 signal，排序逻辑仍由 pipelineRows computed 执行（AC-95） */
  onPipelineSortOrderChange(field: PipelineSortField, order: NzSortOrder): void {
    if (!order) {
      this.pipelineSortField.set(null);
      this.pipelineSortDirection.set(null);
      return;
    }
    this.pipelineSortField.set(field);
    this.pipelineSortDirection.set(order === 'ascend' ? 'asc' : 'desc');
  }

  setActiveTip(detail: L3StageResult | null, phaseName: string, status: BadgeStatus): void {
    this.activePhaseTipDetail.set(detail);
    this.activePhaseTipName.set(phaseName);
    this.activePhaseTipStatus.set(status);
    this.evidenceExpanded.set(new Set());
  }

  /** 移动端点开/关闭 phase 气泡（agnoMobilePopoverToggle 驱动）：打开时同步 key（evidence 展开态用）+ 气泡内容负载；关闭清 key。
   * 桌面 hover 展示走 (mouseenter) → setActiveTip，不经过这里。 */
  onPhaseTipOpen(open: boolean, key: string, detail: L3StageResult | null, phaseName: string, status: BadgeStatus): void {
    if (open) {
      this.activePhaseTipKey.set(key);
      this.setActiveTip(detail, phaseName, status);
    } else if (this.activePhaseTipKey() === key) {
      this.activePhaseTipKey.set(null);
    }
  }

  setActiveL3Reason(reason: L3Reason | null): void {
    this.activeL3Reason.set(reason);
  }

  private readonly stageOrder: readonly string[] = PHASE_KEYS;

  /** condition2.stages → 固定顺序展示项（后端字段名直转中文标签），popover 内按需调用 */
  stageEntries(stages: Record<string, string>): { key: string; label: string; value: string }[] {
    return this.stageOrder
      .filter(key => key in stages)
      .map(key => ({ key, label: PHASE_LABEL_MAP[key] ?? key, value: stages[key] }));
  }

  /** 移动端点开/关闭 L3 判定气泡（agnoMobilePopoverToggle 驱动）；桌面 hover 走 (mouseenter) → setActiveL3Reason */
  onL3ReasonTipOpen(open: boolean, key: string, reason: L3Reason | null): void {
    if (open) {
      this.activePhaseTipKey.set(key);
      this.setActiveL3Reason(reason);
    } else if (this.activePhaseTipKey() === key) {
      this.activePhaseTipKey.set(null);
    }
  }

  /** 后端错误信息提取：优先展示 detail/message/error 字段，其次展示 HTTP 状态 */
  private resolveErrorMessage(err: unknown): string {
    const e = err as { error?: unknown; message?: string; status?: number; statusText?: string };
    const body = e?.error;
    if (typeof body === 'string' && body.trim()) return body;
    if (body && typeof body === 'object') {
      const payload = body as Record<string, unknown>;
      for (const key of ['detail', 'message', 'error']) {
        const value = payload[key];
        if (typeof value === 'string' && value.trim()) return value;
      }
    }
    if (e?.message) return e.message;
    if (e?.status) return `请求失败（${e.status}${e.statusText ? ` ${e.statusText}` : ''}）`;
    return '请求失败，请稍后重试';
  }

  /** 搜索结果 → 视图模型（展示名/头像色等一次性算好） */
  private toMemberSearchVm(u: FilterUser): MemberSearchVm {
    const name = u.name;
    const meta = u.email ? `${u.name} · ${u.email}` : u.name;
    return { name, email: u.email ?? '', initial: name.charAt(0), color: this.avatarColor(name), meta };
  }

  private readonly AVATAR_PALETTE = [
    '#E0888F', '#5FC7D9', '#4EC98A', '#E0A63A',
    '#68C9B0', '#9D8CF8', '#F28B5A', '#5BA8E5',
  ];

  avatarColor(name: string): string {
    const code = name.charCodeAt(0) || 0;
    return this.AVATAR_PALETTE[code % this.AVATAR_PALETTE.length];
  }
}
