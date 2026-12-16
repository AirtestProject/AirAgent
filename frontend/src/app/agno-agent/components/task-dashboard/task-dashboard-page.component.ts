import { AfterViewInit, ChangeDetectorRef, ChangeDetectionStrategy, Component, ElementRef, inject, OnDestroy, OnInit, QueryList, TemplateRef, ViewChild, ViewChildren } from '@angular/core';
import { Router } from '@angular/router';
import { Subject, interval, forkJoin } from 'rxjs';
import { filter, takeUntil, finalize, take, timeout, debounceTime, distinctUntilChanged } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { UserRoleService } from '../../../services/core/userRole.service';
import { AgentChatStateService } from '../../../services/chat/agent-chat-state.service';
import { MultiAgentService, resolveSessionRunsErrorMessage } from '../../../services/chat/multiAgentService';
import { ResourcePreviewService } from '../../../services/preview/resource-preview.service';
import { SessionStreamStore } from '../../store/session-stream.store';
import { WorkflowStreamStore } from '../../store/workflow-stream.store';
import { HistorySessionDemoStore } from '../../store/history-session-demo.store';
import { AgentWsStreamService } from '../../../services/chat/agent-ws-stream.service';
import { ReplayImageCacheService } from '../../../services/chat/replay-image-cache.service';
import { WebSocketService } from '../../../services/core/web-socket.service';
import { workflowRunsToMessages } from '../../utils/session-workflow-runs-to-messages';
import { resolveSessionAsyncTasks } from '@domain/session-async-task';
import { applySessionPlatformStatus, scopeToSessionTab } from '@domain/session-meta/session-meta';
import { groupSessionAttachmentsByRunId } from '../../utils/session-attachment.util';
import { groupSessionSkillsByRunId, groupSessionWorkersByRunId, groupCreatedByUsernameByRunId } from '../../utils/session-function.util';
import { TaskDashboardService, TeamMember, AgentOption } from '../../../services/task-dashboard/task-dashboard.service';
import { KbReviewService, KbDashboardCard } from '../../../services/task-dashboard/kb-review.service';
import {
  TaskDashboardWsService,
  NewTaskStartedEvent,
  SessionUpdatedEvent,
  TaskRemovedEvent,
} from '../../../services/task-dashboard/task-dashboard-ws.service';
import {
  TaskSession,
  TaskSessionStats,
  TaskDashboardFilters,
  StatusGroup,
  StatusGroupPagination,
  TaskDashboardSnapshot,
  TaskStatus,
  AgentNodeStatus,
  PersonStat,
  STATUS_LABEL_MAP,
  KANBAN_STATUS_LABEL_MAP,
  STATUS_COLOR_MAP,
  STATUS_TAG_COLOR_MAP,
  TRIGGER_SOURCE_LABEL_MAP,
  TRIGGER_LABEL_MAP,
  normalizeStringArray,
} from '@domain/task-dashboard';
import { DeviceExecutionPlanModalComponent } from './device-execution-plan-modal/device-execution-plan-modal.component';
import { UserFeedbackModalComponent } from './user-feedback-modal.component';
import { CreateImGroupModalComponent } from '../../../modules/shared/components/create-im-group-modal/create-im-group-modal.component';
import { canOpenImClient, getImProductName, isResourcePageEnabled, openImClient } from '@config/app.config.helpers';

/** 顶部生效筛选标签 key（每个可单独移除） */
type DashboardFilterChipKey = 'status' | 'relatedPerson' | 'triggerSource' | 'trigger' | 'agent';
/** 顶部生效筛选标签 */
interface DashboardFilterChip {
  key: DashboardFilterChipKey;
  label: string;
}

@Component({
  selector: 'app-task-dashboard-page',
  templateUrl: './task-dashboard-page.component.html',
  styleUrls: ['./task-dashboard-page.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TaskDashboardPageComponent implements OnInit, OnDestroy, AfterViewInit {
  private destroy$ = new Subject<void>();

  /** 加载态（初始全量加载） */
  loading = false;

  /** 当前团队 */
  groupName = '';

  /** 每组分页大小（进行中 Tab 卡片） */
  readonly groupPageSize = 9;
  /** 已完成 Tab 表格分页大小 */
  readonly completedPageSize = 10;

  /** 筛选条件 */
  dateRange: Date[] = [];
  selectedUsername = '';
  selectedTriggerSource = '';
  /** 发起方式筛选（trigger） */
  selectedTrigger = '';
  /** 关联人筛选（related_person） */
  selectedRelatedPerson = '';
  /** 执行 Agent 筛选（后端 agent，值为数字员工 name） */
  selectedAgent = '';

  /** 搜索关键词（后端 search，输入防抖 300ms） */
  searchKeyword = '';
  private readonly searchInput$ = new Subject<string>();
  /** 仅看我的任务（related_me）；false = 全部任务 */
  relatedMe = true;
  /** 状态下拉细分筛选（'' = 全部状态，仅过滤当前 Tab 内可见分组） */
  selectedStatus: '' | TaskStatus = '';
  /** 状态下拉选项（随 Tab 预计算，避免模板热点方法） */
  statusOptions: { label: string; value: '' | TaskStatus }[] = [];

  /** 顶部生效筛选标签（状态/相关人员/所属管线/执行 Agent，可单独移除；预计算避免模板热点方法） */
  filterChips: DashboardFilterChip[] = [];

  /** 更多筛选浮层显隐 */
  morePanelVisible = false;
  /** 更多筛选浮层草稿值（点「应用」才提交，「取消」丢弃） */
  pendingTriggerSource = '';
  pendingTrigger = '';
  pendingAgent = '';

  /** 当前用户名 */
  currentUsername = '';
  /** 当前用户显示名（关联人「只看自己」用） */
  currentDisplayName = '';

  /** 项目组成员列表 */
  teamMembers: TeamMember[] = [];
  /** 排除当前用户后的成员列表（下拉里「只看自己」已单列） */
  otherTeamMembers: TeamMember[] = [];

  /** 项目组可用执行 Agent 列表（更多筛选下拉源） */
  agentOptions: AgentOption[] = [];

  /** 相关人编辑：当前正在编辑的 sessionId */
  editingRelatedPersonSessionId: string | null = null;
  relatedPersonEditDraft: string[] = [];
  relatedPersonUserOptions: string[] = [];
  relatedPersonOptionsLoading = false;
  relatedPersonEditSaving = false;
  relatedPersonSearchKeyword = '';
  private relatedPersonOptionsLoaded = false;

  /** 日期快捷选项 */
  dateRanges: Record<string, [Date, Date]> = {};

  /** 统计数据 */
  stats: TaskSessionStats = { running: 0, review: 0, completed: 0, timeout: 0, total: 0 };

  /** 按状态分组的任务列表（每组独立分页） */
  statusGroups: StatusGroup[] = [];

  /** 分组显示顺序与配置 */
  private readonly groupOrder: TaskStatus[] = ['review', 'running', 'timeout', 'completed'];
  private readonly groupConfig: Record<TaskStatus, { label: string; color: string; dotColor: string }> = {
    review: { label: '待处理', color: '#fd7a1d', dotColor: '#fd7a1d' },
    running: { label: '进行中', color: '#35a71e', dotColor: '#35a71e' },
    timeout: { label: '超时关闭', color: '#EFBF00', dotColor: '#EFBF00' },
    completed: { label: '已完成报告', color: '#52c41a', dotColor: '#52c41a' },
  };

  private readonly REVIEW_COLUMNS_STORAGE_KEY = 'taskDashboardReviewColumns';

  /** 待处理分组列数（1=单列，2=双列）；优先级：localStorage > 窗口宽度 */
  reviewColumns: 1 | 2 = window.innerWidth >= 2560 ? 2 : 1;

  /** 收起的分组 key 集合 */
  collapsedGroups = new Set<TaskStatus>();

  /** 顶部 Tab：进行中（待我处理 + 我发起/我关联）/ 已完成 */
  activeTab: 'inProgress' | 'completed' = 'inProgress';
  /** 顶层视图：处理视图 / 看板视图 */
  viewMode: 'process' | 'kanban' = 'process';
  /** 看板视图子视图：看板 / 列表 */
  kanbanSubView: 'board' | 'list' = 'board';
  /** 各 Tab 包含的状态分组 key */
  private readonly tabGroupKeys: Record<'inProgress' | 'completed', TaskStatus[]> = {
    inProgress: ['review', 'running', 'timeout'],
    completed: ['completed'],
  };
  /** 当前 Tab 下可见的分组（从 statusGroups 派生，切 Tab / 重载时刷新） */
  visibleGroups: StatusGroup[] = [];
  /** 已完成分组引用（表格视图绑定，避免模板重复 find） */
  completedGroup: StatusGroup | undefined;

  /** 看板视图四列顺序：进行中 / 待人工确认 / 超时关闭 / 已完成 */
  private readonly kanbanColumnOrder: TaskStatus[] = ['running', 'review', 'timeout', 'completed'];
  /** 看板列配置（标签 + 主色，取自设计稿） */
  private readonly kanbanColumnConfig: Record<TaskStatus, { label: string; color: string }> = {
    running: { label: '进行中', color: '#3B83F6' },
    review: { label: '待人工确认', color: '#FF6E20' },
    completed: { label: '已完成', color: '#38B865' },
    timeout: { label: '超时关闭', color: '#EFBF00' },
  };
  /** 看板列视图模型（从 statusGroups + 配置派生，预计算避免模板热点方法） */
  kanbanColumns: { key: TaskStatus; label: string; color: string; group: StatusGroup }[] = [];

  /** 运行中卡片「执行中」计时基准；每秒刷新，仅在「进行中」Tab 且存在运行任务时驱动 */
  nowTick = Date.now();

  /** 发起方式（所属管线）选项 */
  triggerSourceOptions = [
    { label: '全部', value: '' },
    { label: 'Redmine', value: 'redmine' },
    { label: 'CI/CD', value: 'ci/cd' },
  ];

  /** 发起方式选项 */
  triggerOptions = [
    { label: '全部', value: '' },
    { label: '管线触发', value: 'api' },
    { label: '定时任务', value: 'celery' },
    { label: '手动触发', value: 'manual' },
    { label: 'Webhook触发', value: 'webhook' },
  ];

  /** 常量映射暴露给模板 */
  readonly STATUS_LABEL = STATUS_LABEL_MAP;
  readonly STATUS_COLOR = STATUS_COLOR_MAP;
  readonly STATUS_TAG_COLOR = STATUS_TAG_COLOR_MAP;
  readonly TRIGGER_LABEL = TRIGGER_SOURCE_LABEL_MAP;
  readonly TRIGGER_WAY_LABEL = TRIGGER_LABEL_MAP;
  readonly KANBAN_STATUS_LABEL = KANBAN_STATUS_LABEL_MAP;
  readonly canOpenIm = canOpenImClient();
  readonly imName = getImProductName();

  private sessionStreamStore = inject(SessionStreamStore);
  private workflowStreamStore = inject(WorkflowStreamStore);
  private historySessionDemoStore = inject(HistorySessionDemoStore);
  private replayImageCache = inject(ReplayImageCacheService);

  /** 当前用户是否有删除协同会话权限（系统管理员 或 组管理员） */
  canDeleteTask = false;

  /** 知识库入库审核汇总卡片（GET /knowledge/dashboard-cards，置顶展示在待处理组） */
  kbReviewCards: KbDashboardCard[] = [];
  /** 审核卡片加载态 */
  kbReviewCardsLoading = false;
  /** 是否展示知识库入库审核卡片（随 resourcePages.kbpilot，外发放置恒为 false） */
  readonly canViewKbReviewCards = isResourcePageEnabled('kbpilot');

  /** 多选模式：哪个分组处于多选状态（null 表示无多选） */
  multiSelectGroupKey: TaskStatus | null = null;
  /** 多选选中的 session ID 集合 */
  multiSelectIds = new Set<string>();
  /** 最大批量删除数量 */
  private readonly BATCH_DELETE_LIMIT = 50;

  /** 确认弹框模板相关 */
  @ViewChild('deleteConfirmTpl', { static: true }) deleteConfirmTpl!: TemplateRef<any>;
  deleteConfirmTitle = '';
  deleteConfirmContent = '';
  deleteConfirmOkText = '删除';

  // 仅用于计算看板柱状图标签显示条件（取第一条元素测宽，其他行同样宽）
  @ViewChildren('rateBarMeasure', { read: ElementRef }) rateBarMeasureRefs!: QueryList<ElementRef<HTMLElement>>;
  @ViewChildren('reviewBarMeasure', { read: ElementRef }) reviewBarMeasureRefs!: QueryList<ElementRef<HTMLElement>>;

  private rateTrackWidthPx = 0;
  private reviewTrackWidthPx = 0;
  private rateResizeObserver?: ResizeObserver;
  private reviewResizeObserver?: ResizeObserver;

  constructor(
    private router: Router,
    private userRole: UserRoleService,
    private chatState: AgentChatStateService,
    private multiAgentService: MultiAgentService,
    private agentWsStreamService: AgentWsStreamService,
    private webSocketService: WebSocketService,
    private resourcePreviewService: ResourcePreviewService,
    private dashboardService: TaskDashboardService,
    private taskWsService: TaskDashboardWsService,
    private kbReviewService: KbReviewService,
    private modal: NzModalService,
    private message: NzMessageService,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    // 从 localStorage 恢复待处理分组列数（优先级最高）
    this.restoreReviewColumns();

    // 初始化日期快捷选项
    this.initDateRanges();
    // 初始化状态下拉选项（默认「进行中」Tab）
    this.updateStatusOptions();

    // 获取当前用户名
    this.currentUsername = this.userRole.userInfo?.username || '';

    this.groupName = this.userRole.getSelectTeam() || '';

    // 计算删除权限
    this.updateDeletePermission();

    // 尝试从缓存恢复筛选/视图；列表数据离开期间会漏 WS，切回后按原筛选重拉首页
    const cached = this.dashboardService.snapshot;
    if (cached && cached.groupName === this.groupName) {
      this.restoreFromSnapshot(cached);
      this.loadDashboard();
      this.loadKbReviewCards();
    } else {
      // 无缓存或 groupName 变了，走正常请求
      this.dateRange = [...this.dateRanges['近7天']];
      this.loadDashboard();
      this.loadKbReviewCards();
      this.loadTeamMembers();
    }

    // 加载执行 Agent 选项（更多筛选下拉源）
    this.loadGroupAgents();

    this.userRole.selectTeamChange
      .pipe(
        filter((name): name is string => !!name?.trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName) => {
        // BehaviorSubject 订阅会同步重放当前组；与 ngOnInit 已处理的相同则跳过，避免 stats/chat-session 等整页接口打两遍
        if (groupName === this.groupName) {
          return;
        }
        this.groupName = groupName;
        this.updateDeletePermission();
        this.dashboardService.clearSnapshot();
        this.resetAndLoad();
        this.loadTeamMembers();
        this.loadGroupAgents();
      });

    // 搜索框输入防抖（300ms）
    this.searchInput$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe(() => this.resetAndLoad());

    // 运行中卡片「执行中」计时器：每秒刷新一次（OnPush 下手动驱动），无运行任务时不触发变更检测
    interval(1000)
      .pipe(takeUntil(this.destroy$))
      .subscribe(() => {
        if (this.activeTab !== 'inProgress') return;
        const running = this.statusGroups.find((g) => g.key === 'running');
        if (!running || running.sessions.length === 0) return;
        this.nowTick = Date.now();
        this.cdr.markForCheck();
      });

    // 启动 WS 实时监听
    this.startWsListening();

    // 监听协同会话移除事件（sidebar 删除时同步移除任务卡片）
    this.chatState.taskSessionRemoved$.pipe(takeUntil(this.destroy$)).subscribe((sessionId) => this.onExternalSessionRemoved(sessionId));
  }

  ngAfterViewInit(): void {
    this.updateKanbanTrackWidths();

    const rateEl = this.rateBarMeasureRefs?.first?.nativeElement;
    if (rateEl) {
      this.rateResizeObserver = new ResizeObserver(() => {
        this.updateKanbanTrackWidths();
        this.cdr.markForCheck();
      });
      this.rateResizeObserver.observe(rateEl);
    }

    const reviewEl = this.reviewBarMeasureRefs?.first?.nativeElement;
    if (reviewEl) {
      this.reviewResizeObserver = new ResizeObserver(() => {
        this.updateKanbanTrackWidths();
        this.cdr.markForCheck();
      });
      this.reviewResizeObserver.observe(reviewEl);
    }
  }

  private updateKanbanTrackWidths(): void {
    const rateEl = this.rateBarMeasureRefs?.first?.nativeElement;
    this.rateTrackWidthPx = rateEl ? rateEl.clientWidth : 0;

    const reviewEl = this.reviewBarMeasureRefs?.first?.nativeElement;
    this.reviewTrackWidthPx = reviewEl ? reviewEl.clientWidth : 0;

    this.cdr.markForCheck();
  }

  ngOnDestroy(): void {
    this.rateResizeObserver?.disconnect();
    this.rateResizeObserver = undefined;
    this.reviewResizeObserver?.disconnect();
    this.reviewResizeObserver = undefined;

    // 保存快照供下次进入恢复
    this.saveSnapshot();
    // 离开任务页：取消任务推送订阅
    this.taskWsService.subscribeTasks('none');
    this.taskWsService.stop();
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 日期范围变更 */
  onDateRangeChange(dates: Date[]): void {
    this.dateRange = dates || [];
    this.resetAndLoad();
  }

  /** 发起人变更 */
  onUsernameChange(): void {
    this.resetAndLoad();
  }

  /** 发起方式变更 */
  onTriggerSourceChange(): void {
    this.resetAndLoad();
  }

  /** 关联人变更 */
  onRelatedPersonChange(): void {
    this.resetAndLoad();
  }

  /** 单个分组分页变更 */
  onGroupPageIndexChange(groupKey: TaskStatus, index: number): void {
    const group = this.statusGroups.find((g) => g.key === groupKey);
    if (!group) return;
    group.pagination.pageIndex = index;
    this.loadGroupData(groupKey);
  }

  /** 已完成表格每页条数变更 */
  onCompletedPageSizeChange(pageSize: number): void {
    const group = this.statusGroups.find((g) => g.key === 'completed');
    if (!group) return;
    group.pagination.pageIndex = 1;
    group.pagination.pageSize = pageSize;
    this.loadGroupData('completed');
  }

  /** 重置所有分组分页并重新加载 */
  private resetAndLoad(): void {
    this.loadDashboard();
    this.loadKbReviewCards();
  }

  /** 拉取知识库入库审核汇总卡片（GET /knowledge/dashboard-cards） */
  loadKbReviewCards(): void {
    if (!this.groupName || !this.canViewKbReviewCards) {
      this.kbReviewCards = [];
      this.kbReviewCardsLoading = false;
      this.cdr.markForCheck();
      return;
    }
    this.kbReviewCardsLoading = true;
    this.kbReviewService
      .getDashboardCards(this.groupName, this.relatedMe)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.kbReviewCardsLoading = false;
          this.cdr.markForCheck();
        }),
      )
      .subscribe({
        next: (resp) => {
          // 仅展示 status=REVIEW 的卡片（有待审核项）
          // this.kbReviewCards = (resp.cards ?? []).filter((c) => c.status === 'REVIEW');
          this.kbReviewCards = (resp.cards ?? []);
          console.log('this.kbReviewCards', this.kbReviewCards);
          this.cdr.markForCheck();
        },
        error: () => {
          this.kbReviewCards = [];
        },
      });
  }

  /** 进行中 Tab 计数（待我处理 + 我发起/我关联）。O(1) 读取，模板可直接绑定。 */
  get inProgressCount(): number {
    return this.stats.review + this.stats.running;
  }

  /** 已完成 Tab 计数。O(1) 读取，模板可直接绑定。 */
  get completedCount(): number {
    return this.stats.completed;
  }

  /** 切换顶层视图：处理视图 / 看板视图 */
  switchView(mode: 'process' | 'kanban'): void {
    if (this.viewMode === mode) return;
    this.viewMode = mode;
    this.cdr.markForCheck();
  }

  /** 切换看板视图子视图：看板 / 列表 */
  switchKanbanSubView(view: 'board' | 'list'): void {
    if (this.kanbanSubView === view) return;
    this.kanbanSubView = view;
    if (view === 'list') {
      this.listPagination.pageIndex = 1;
      this.loadListPage();
    }
    this.cdr.markForCheck();
  }

  /** 切换顶部 Tab */
  switchTab(tab: 'inProgress' | 'completed'): void {
    if (this.activeTab === tab) return;
    this.activeTab = tab;
    // 切 Tab 重置组内状态细分（不同 Tab 状态集合不同）
    this.selectedStatus = '';
    this.updateStatusOptions();
    this.refreshFilterChips();
    // 切 Tab 时退出可能残留的多选模式（多选绑定在具体分组上）
    if (this.multiSelectGroupKey) this.exitMultiSelect();
    this.refreshVisibleGroups();
    this.cdr.markForCheck();
  }

  /** 按当前 Tab 预计算状态下拉选项（全部状态 + 该 Tab 的状态分组），避免模板热点方法 */
  updateStatusOptions(): void {
    const opts: { label: string; value: '' | TaskStatus }[] = [{ label: '全部状态', value: '' }];
    for (const key of this.tabGroupKeys[this.activeTab]) {
      opts.push({ label: STATUS_LABEL_MAP[key], value: key });
    }
    this.statusOptions = opts;
  }

  /** 状态下拉变更：仅过滤已加载分组的可见性，无需重新请求 */
  onStatusChange(): void {
    this.refreshFilterChips();
    this.refreshVisibleGroups();
    this.cdr.markForCheck();
  }

  /** 依据当前 Tab + 状态细分从 statusGroups 派生可见分组 */
  private refreshVisibleGroups(): void {
    const tabKeys = this.tabGroupKeys[this.activeTab];
    const keys = this.selectedStatus ? tabKeys.filter((k) => k === this.selectedStatus) : tabKeys;
    this.visibleGroups = this.statusGroups.filter((g) => keys.includes(g.key));
    this.completedGroup = this.statusGroups.find((g) => g.key === 'completed');
    // 同步刷新看板列视图模型（看板始终展示三列，不受 Tab / 状态细分影响）
    this.kanbanColumns = this.kanbanColumnOrder.map((key) => {
      const group = this.statusGroups.find((g) => g.key === key) ?? {
        key,
        ...this.groupConfig[key],
        sessions: [],
        pagination: { pageIndex: 1, pageSize: this.groupPageSize, total: 0, loading: false, loadingMore: false },
      };
      return { key, label: this.kanbanColumnConfig[key].label, color: this.kanbanColumnConfig[key].color, group };
    });
  }

  /** 重建顶部生效筛选标签（状态/相关人员/所属管线/执行 Agent），预计算避免模板热点方法 */
  private refreshFilterChips(): void {
    const chips: DashboardFilterChip[] = [];
    if (this.selectedStatus) {
      chips.push({ key: 'status', label: `状态：${STATUS_LABEL_MAP[this.selectedStatus]}` });
    }
    if (this.selectedRelatedPerson) {
      chips.push({ key: 'relatedPerson', label: `相关人员：${this.selectedRelatedPerson}` });
    }
    if (this.selectedTrigger) {
      chips.push({
        key: 'trigger',
        label: `发起方式：${TRIGGER_LABEL_MAP[this.selectedTrigger] || this.selectedTrigger}`,
      });
    }
    if (this.selectedTriggerSource) {
      chips.push({
        key: 'triggerSource',
        label: `所属管线：${TRIGGER_SOURCE_LABEL_MAP[this.selectedTriggerSource] || this.selectedTriggerSource}`,
      });
    }
    if (this.selectedAgent) {
      const agent = this.agentOptions.find((a) => a.name === this.selectedAgent);
      chips.push({ key: 'agent', label: `执行 Agent：${agent?.displayName || this.selectedAgent}` });
    }
    this.filterChips = chips;
  }

  /** 移除单个筛选标签：状态仅本地过滤可见分组，其余为服务端筛选需重新加载 */
  removeFilterChip(key: DashboardFilterChipKey): void {
    if (key === 'status') {
      this.selectedStatus = '';
      this.onStatusChange();
      return;
    }
    if (key === 'relatedPerson') this.selectedRelatedPerson = '';
    else if (key === 'triggerSource') this.selectedTriggerSource = '';
    else if (key === 'trigger') this.selectedTrigger = '';
    else if (key === 'agent') this.selectedAgent = '';
    this.refreshFilterChips();
    this.resetAndLoad();
  }

  /** *ngFor trackBy：按筛选 key 复用标签节点 */
  trackByFilterChip(_index: number, chip: DashboardFilterChip): string {
    return chip.key;
  }

  /** 搜索框输入（防抖在 ngOnInit 订阅 searchInput$ 处理） */
  onSearchInput(value: string): void {
    this.searchKeyword = value;
    this.searchInput$.next(value);
  }

  /** 我的任务 / 全部任务 切换（related_me） */
  setRelatedMe(value: boolean): void {
    if (this.relatedMe === value) return;
    this.relatedMe = value;
    this.syncTaskSubscription();
    this.resetAndLoad();
  }

  /** 刷新当前筛选条件下的数据 */
  refresh(): void {
    this.resetAndLoad();
  }

  /** 是否存在「更多筛选」生效项（用于按钮高亮角标） */
  get hasMoreFilters(): boolean {
    return !!(this.selectedTriggerSource || this.selectedTrigger || this.selectedAgent);
  }

  /** 是否存在任意生效筛选（用于清空筛选按钮显隐） */
  get hasAnyFilter(): boolean {
    return !!(
      this.selectedStatus ||
      this.selectedUsername ||
      this.selectedTriggerSource ||
      this.selectedTrigger ||
      this.selectedRelatedPerson ||
      this.selectedAgent ||
      this.searchKeyword.trim()
    );
  }

  /** 清空所有筛选条件并重新加载 */
  clearAllFilters(): void {
    this.selectedStatus = '';
    this.selectedUsername = '';
    this.selectedTriggerSource = '';
    this.selectedTrigger = '';
    this.selectedRelatedPerson = '';
    this.selectedAgent = '';
    this.searchKeyword = '';
    this.resetMorePanel();
    this.refreshFilterChips();
    this.resetAndLoad();
  }

  /** 浮层显隐变化：打开时把当前生效值拷入草稿 */
  onMorePanelVisibleChange(visible: boolean): void {
    this.morePanelVisible = visible;
    if (visible) {
      this.pendingTriggerSource = this.selectedTriggerSource;
      this.pendingTrigger = this.selectedTrigger;
      this.pendingAgent = this.selectedAgent;
    }
  }

  /** 应用更多筛选：草稿提交并重新加载 */
  applyMoreFilters(): void {
    this.selectedTriggerSource = this.pendingTriggerSource;
    this.selectedTrigger = this.pendingTrigger;
    this.selectedAgent = this.pendingAgent;
    this.morePanelVisible = false;
    this.refreshFilterChips();
    this.resetAndLoad();
  }

  /** 取消更多筛选：丢弃草稿 */
  cancelMoreFilters(): void {
    this.morePanelVisible = false;
  }

  /** 清空更多筛选草稿值 */
  resetMorePanel(): void {
    this.pendingTriggerSource = '';
    this.pendingTrigger = '';
    this.pendingAgent = '';
  }

  /** 加载项目组可用执行 Agent 列表（更多筛选下拉源） */
  private loadGroupAgents(): void {
    if (!this.groupName) return;
    this.dashboardService
      .getGroupAgents(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (agents) => {
          this.agentOptions = agents;
          this.refreshFilterChips();
          this.cdr.markForCheck();
        },
        error: () => {
          this.agentOptions = [];
        },
      });
  }

  /** 保存当前状态快照到 service（离开页面时调用） */
  private saveSnapshot(): void {
    this.dashboardService.saveSnapshot({
      groupName: this.groupName,
      statusGroups: this.statusGroups,
      stats: this.stats,
      dateRange: this.dateRange,
      selectedUsername: this.selectedUsername,
      selectedTriggerSource: this.selectedTriggerSource,
      selectedTrigger: this.selectedTrigger,
      selectedRelatedPerson: this.selectedRelatedPerson,
      selectedAgent: this.selectedAgent,
      searchKeyword: this.searchKeyword,
      collapsedGroups: [...this.collapsedGroups],
      teamMembers: this.teamMembers,
      relatedMe: this.relatedMe,
      activeTab: this.activeTab,
      viewMode: this.viewMode,
      kanbanSubView: this.kanbanSubView,
    });
  }

  /** 从缓存快照恢复筛选与视图（列表由 loadDashboard 按第 1 页重拉） */
  private restoreFromSnapshot(snapshot: TaskDashboardSnapshot): void {
    this.dateRange = snapshot.dateRange;
    this.selectedUsername = snapshot.selectedUsername;
    this.selectedTriggerSource = snapshot.selectedTriggerSource;
    this.selectedTrigger = snapshot.selectedTrigger || '';
    this.selectedRelatedPerson = snapshot.selectedRelatedPerson || '';
    this.selectedAgent = snapshot.selectedAgent || '';
    this.searchKeyword = snapshot.searchKeyword || '';
    this.collapsedGroups = new Set(snapshot.collapsedGroups);
    this.teamMembers = snapshot.teamMembers;
    this.relatedMe = snapshot.relatedMe ?? true;
    this.activeTab = snapshot.activeTab ?? 'inProgress';
    this.viewMode = snapshot.viewMode ?? 'process';
    this.kanbanSubView = snapshot.kanbanSubView ?? 'board';
    this.applyTeamMembers(snapshot.teamMembers);
    this.updateStatusOptions();
    this.refreshFilterChips();
  }

  /** 构建筛选参数 */
  private buildFilters(): TaskDashboardFilters {
    const filters: TaskDashboardFilters = {};

    if (this.dateRange?.length === 2) {
      const [start, end] = this.dateRange;
      filters.updatedAfter = this.formatDateStart(start);
      filters.updatedBefore = this.formatDateEnd(end);
    }

    if (this.selectedUsername) {
      filters.username = this.selectedUsername;
    }

    if (this.selectedTriggerSource) {
      filters.triggerSource = this.selectedTriggerSource;
    }

    if (this.selectedTrigger) {
      filters.trigger = this.selectedTrigger;
    }

    if (this.selectedRelatedPerson) {
      filters.relatedPerson = this.selectedRelatedPerson;
    }

    if (this.selectedAgent) {
      filters.agent = this.selectedAgent;
    }

    if (this.searchKeyword.trim()) {
      filters.search = this.searchKeyword.trim();
    }

    if (this.relatedMe) {
      filters.relatedMe = 'true';
    }

    return filters;
  }

  /** 加载大盘数据：并行请求统计 + 每个分组首页 */
  loadDashboard(): void {
    if (!this.groupName) return;

    this.loading = true;
    this.cdr.markForCheck();

    const filters = this.buildFilters();

    // 初始化各分组结构
    this.statusGroups = this.groupOrder.map((key) => ({
      key,
      ...this.groupConfig[key],
      sessions: [],
      pagination: {
        pageIndex: 1,
        pageSize: key === 'completed' ? this.completedPageSize : this.groupPageSize,
        total: 0,
        loading: false,
        loadingMore: false,
      },
    }));
    this.refreshVisibleGroups();

    // 并行请求：统计 + 三个分组首页
    const requests: Record<string, any> = {
      stats: this.dashboardService.getTaskStats(this.groupName, filters),
    };
    for (const key of this.groupOrder) {
      requests[key] = this.dashboardService.loadGroupSessions(
        this.groupName,
        filters,
        key,
        key === 'completed' ? this.completedPageSize : this.groupPageSize,
        0
      );
    }

    forkJoin(requests)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.loading = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (result: any) => {
          this.stats = result.stats || { running: 0, review: 0, completed: 0, timeout: 0, total: 0 };
          for (const group of this.statusGroups) {
            const listRes = result[group.key];
            if (listRes) {
              group.sessions = listRes.results || [];
              group.pagination.total = listRes.count || 0;
            }
          }
          // 列表视图独立分页：filters 变化后重拉首页
          if (this.kanbanSubView === 'list') {
            this.listPagination.pageIndex = 1;
            this.loadListPage();
          }
        },
        error: () => {
          this.stats = { running: 0, review: 0, completed: 0, timeout: 0, total: 0 };
          this.statusGroups = this.groupOrder.map((key) => ({
            key,
            ...this.groupConfig[key],
            sessions: [],
            pagination: {
              pageIndex: 1,
              pageSize: key === 'completed' ? this.completedPageSize : this.groupPageSize,
              total: 0,
              loading: false,
              loadingMore: false,
            },
          }));
        },
      });
  }

  /** 加载单个分组数据（翻页时） */
  private loadGroupData(groupKey: TaskStatus, append = false): void {
    if (!this.groupName) return;

    const group = this.statusGroups.find((g) => g.key === groupKey);
    if (!group) return;

    const filters = this.buildFilters();
    const offset = (group.pagination.pageIndex - 1) * group.pagination.pageSize;

    if (append) {
      group.pagination.loadingMore = true;
    } else {
      group.pagination.loading = true;
    }
    this.cdr.markForCheck();

    this.dashboardService
      .loadGroupSessions(this.groupName, filters, groupKey, group.pagination.pageSize, offset)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          group.pagination.loading = false;
          group.pagination.loadingMore = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (listRes) => {
          if (append) {
            group.sessions = [...group.sessions, ...(listRes.results || [])];
          } else {
            group.sessions = listRes.results || [];
          }
          group.pagination.total = listRes.count || 0;
        },
        error: () => {
          if (!append) {
            group.sessions = [];
            group.pagination.total = 0;
          }
        },
      });
  }

  /** 看板列滚动触底加载更多 */
  onKanbanListScroll(groupKey: TaskStatus, event: Event): void {
    const el = event.target as HTMLElement;
    if (!el) return;
    // 距底部 < 60px 触发
    if (el.scrollHeight - el.scrollTop - el.clientHeight > 60) return;
    this.loadMoreGroup(groupKey);
  }

  /** 看板列是否还有更多数据 */
  hasMoreKanban(groupKey: TaskStatus): boolean {
    const group = this.statusGroups.find((g) => g.key === groupKey);
    if (!group) return false;
    return group.sessions.length < group.pagination.total;
  }

  /** 加载下一页并追加到现有会话列表 */
  loadMoreGroup(groupKey: TaskStatus): void {
    const group = this.statusGroups.find((g) => g.key === groupKey);
    if (!group) return;
    if (group.pagination.loading || group.pagination.loadingMore) return;
    if (group.sessions.length >= group.pagination.total) return;
    group.pagination.pageIndex += 1;
    this.loadGroupData(groupKey, true);
  }

  /** 格式化相对时间 */
  formatRelativeTime(dateStr: string): string {
    if (!dateStr) return '';
    const now = new Date();
    const date = new Date(dateStr);
    const diffMs = now.getTime() - date.getTime();
    const diffMin = Math.floor(diffMs / 60000);
    const diffHour = Math.floor(diffMs / 3600000);

    if (diffMin < 1) return '刚刚';
    if (diffMin < 60) return `${diffMin}分钟前`;
    if (diffHour < 24) return `${diffHour}小时前`;

    const month = date.getMonth() + 1;
    const day = date.getDate();
    const hour = String(date.getHours()).padStart(2, '0');
    const min = String(date.getMinutes()).padStart(2, '0');
    return `${month}月${day}日 ${hour}:${min}`;
  }

  /**
   * 运行中任务已执行时长（_now 由 nowTick 传入，仅用于触发 OnPush 重算）。
   * O(1) 计算，仅运行中卡片调用、每秒一次，模板可直接使用。
   */
  formatElapsed(startStr: string, _now: number): string {
    if (!startStr) return '00:00';
    const ms = Date.now() - new Date(startStr).getTime();
    if (ms <= 0) return '00:00';
    const totalSec = Math.floor(ms / 1000);
    const h = Math.floor(totalSec / 3600);
    const m = Math.floor((totalSec % 3600) / 60);
    const s = totalSec % 60;
    const pad = (n: number) => String(n).padStart(2, '0');
    return h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${pad(m)}:${pad(s)}`;
  }

  /** 已调用 Agent 数（流水线节点数）。O(1) 读取，模板可直接绑定。 */
  getCalledAgentCount(session: TaskSession): number {
    return session.lastActivity?.agents?.length || 0;
  }

  // ==================== 看板视图：统计卡辅助方法 ====================

  /** 人员头像首字（取姓名第一个字符） */
  getPersonInitial(name: string): string {
    if (!name) return '';
    return name.trim().charAt(0);
  }

  /** 看板统计人员列表（来自 stats.personStats） */
  get kanbanPersonStats(): PersonStat[] {
    return this.stats.personStats ?? [];
  }

  /** 待人工介入卡：按 review + timeout 总数从多到少排序 */
  get kanbanPersonStatsByReview(): PersonStat[] {
    return [...this.kanbanPersonStats].sort(
      (a, b) => (b.review || 0) + (b.timeout || 0) - ((a.review || 0) + (a.timeout || 0))
    );
  }

  /** 任务完成率卡：按总任务数（incomplete + completed + timeout）从多到少排序 */
  get kanbanPersonStatsByTotal(): PersonStat[] {
    return [...this.kanbanPersonStats].sort(
      (a, b) =>
        (b.incomplete || 0) + (b.completed || 0) + (b.timeout || 0) -
        ((a.incomplete || 0) + (a.completed || 0) + (a.timeout || 0))
    );
  }

  /** 待人工介入卡：人员（review + timeout）总数的最大值，用于堆叠条相对缩放 */
  get maxReviewCount(): number {
    const stats = this.kanbanPersonStats;
    if (stats.length === 0) return 1;
    return Math.max(1, ...stats.map((s) => (s.review || 0) + (s.timeout || 0)));
  }

  /** 待人工介入卡：待确认段（橙）百分比（相对最大值，从左铺） */
  getReviewBarPercent(person: PersonStat): number {
    return this.toPrecisePercent(person.review || 0, this.maxReviewCount);
  }

  /** 待人工介入卡：超时关闭段（黄）百分比（相对最大值，紧接待确认段右侧） */
  getReviewCardTimeoutPercent(person: PersonStat): number {
    return this.toPrecisePercent(person.timeout || 0, this.maxReviewCount);
  }

  /** 任务完成率卡：单人总任务数（incomplete + completed + timeout）的最大值，用于堆叠条相对缩放 */
  get maxPersonTotal(): number {
    const stats = this.kanbanPersonStats;
    if (stats.length === 0) return 1;
    return Math.max(1, ...stats.map((s) => (s.incomplete || 0) + (s.completed || 0) + (s.timeout || 0)));
  }

  private getRateBase(person: PersonStat): number {
    return Math.max(1, this.maxPersonTotal);
  }

  private toPrecisePercent(value: number, base: number): number {
    if (base <= 0 || value <= 0) return 0;
    return Math.max(0, Math.min(100, (value / base) * 100));
  }

  /** 任务完成率卡：未完成段（蓝）百分比（相对最大单人总数，第一条满血其余留白） */
  getIncompleteBarPercent(person: PersonStat): number {
    return this.toPrecisePercent(person.incomplete || 0, this.getRateBase(person));
  }

  /** 任务完成率卡：已完成段（绿）百分比（相对最大单人总数，第一条满血其余留白） */
  getCompletedBarPercent(person: PersonStat): number {
    return this.toPrecisePercent(person.completed || 0, this.getRateBase(person));
  }

  /** 任务完成率卡：超时关闭段（黄）起始位置百分比（紧接未完成 + 已完成段右侧） */
  getRateCardTimeoutLeftPercent(person: PersonStat): number {
    return this.getIncompleteBarPercent(person) + this.getCompletedBarPercent(person);
  }

  /** 任务完成率卡：超时关闭段（黄）百分比（相对最大单人总数） */
  getRateCardTimeoutPercent(person: PersonStat): number {
    return this.toPrecisePercent(person.timeout || 0, this.getRateBase(person));
  }

  private countTextMeasureCanvas: HTMLCanvasElement | null = null;
  private countTextWidthCache = new Map<string, number>();

  private getCountTextWidthPx(text: string): number {
    const cached = this.countTextWidthCache.get(text);
    if (cached != null) return cached;

    if (typeof document === 'undefined') return 0;

    if (!this.countTextMeasureCanvas) {
      this.countTextMeasureCanvas = document.createElement('canvas');
    }
    const ctx = this.countTextMeasureCanvas.getContext('2d');
    if (!ctx) return 0;

    // 与模板数字样式尽量保持一致：font-size 12px、font-weight 400
    // 使用常见中文字体优先，避免不同字体测量宽度偏差导致阈值过严。
    ctx.font = '400 12px "PingFang SC","Microsoft YaHei",sans-serif';
    const width = ctx.measureText(text).width;
    this.countTextWidthCache.set(text, width);
    return width;
  }

  /**
   * 按像素宽度判定：
   * 段宽(px) > 文本宽(px) + padding(12px) + 20px 时显示编号。
   */
  private shouldShowSegmentLabelByPixels(
    percent: number,
    count: number | undefined | null,
    trackWidthPx: number
  ): boolean {
    if (!count || count <= 0) return false;
    if (!Number.isFinite(trackWidthPx) || trackWidthPx <= 0) return false;
    if (!Number.isFinite(percent) || percent <= 0) return false;

    const segmentWidthPx = (percent / 100) * trackWidthPx;
    if (segmentWidthPx <= 0) return false;

    const textWidthPx = this.getCountTextWidthPx(String(count));
    // “标号字宽度”按数字文本本身计算（不把 padding 计入阈值），避免阈值过大导致全不显示
    return segmentWidthPx > textWidthPx + 20;
  }

  shouldShowRateCount(percent: number, count: number | undefined | null): boolean {
    if (this.rateTrackWidthPx <= 0) {
      const el = this.rateBarMeasureRefs?.first?.nativeElement;
      this.rateTrackWidthPx = el ? el.clientWidth : 0;
    }
    return this.shouldShowSegmentLabelByPixels(percent, count, this.rateTrackWidthPx);
  }

  shouldShowReviewCount(percent: number, count: number | undefined | null): boolean {
    if (this.reviewTrackWidthPx <= 0) {
      const el = this.reviewBarMeasureRefs?.first?.nativeElement;
      this.reviewTrackWidthPx = el ? el.clientWidth : 0;
    }
    return this.shouldShowSegmentLabelByPixels(percent, count, this.reviewTrackWidthPx);
  }

  /** 格式化完成率为百分比字符串（兼容 0–1 与 0–100 两种口径） */
  formatCompletionRate(rate: number): string {
    if (rate == null || isNaN(rate)) return '0%';
    const pct = rate <= 1 ? rate * 100 : rate;
    return `${Math.round(pct)}%`;
  }

  /** 获取触发来源标签 */
  getTriggerLabel(source: string): string {
    return TRIGGER_SOURCE_LABEL_MAP[source] || source || '手动';
  }

  /** 列表视图：当前页会话（由后端分页接口直接填充，按 updatedAt 倒序） */
  kanbanListSessions: TaskSession[] = [];

  /** 列表视图：独立分页状态（不传 status，拉全状态合并列表） */
  listPagination = { pageIndex: 1, pageSize: 10, total: 0, loading: false };

  /** 列表视图：加载当前页（不传 status，拉全状态合并列表） */
  private loadListPage(): void {
    if (!this.groupName) return;
    const { pageIndex, pageSize } = this.listPagination;
    const offset = (pageIndex - 1) * pageSize;
    const filters = this.buildFilters();
    this.listPagination.loading = true;
    this.cdr.markForCheck();
    this.dashboardService
      .getTaskSessions(this.groupName, filters, pageSize, offset)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.listPagination.loading = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (res) => {
          this.kanbanListSessions = res.results || [];
          this.listPagination.total = res.count || 0;
        },
        error: () => {
          this.kanbanListSessions = [];
          this.listPagination.total = 0;
        },
      });
  }

  /** 列表视图：页码变更 */
  onListPageIndexChange(index: number): void {
    this.listPagination.pageIndex = index;
    this.loadListPage();
  }

  /** 列表视图：每页条数变更（重置到第 1 页） */
  onListPageSizeChange(size: number): void {
    this.listPagination.pageSize = size;
    this.listPagination.pageIndex = 1;
    this.loadListPage();
  }

  /** 获取 Agent 节点状态对应的 CSS class */
  getAgentStatusClass(status: AgentNodeStatus): string {
    const classMap: Record<AgentNodeStatus, string> = {
      completed: 'agent-node--completed',
      running: 'agent-node--running',
      failed: 'agent-node--failed',
      pending: 'agent-node--pending',
      review: 'agent-node--review',
    };
    return classMap[status] || 'agent-node--pending';
  }

  /** 流水线容器：将鼠标垂直滚轮映射为横向滚动 */
  onPipelineWheel(event: WheelEvent): void {
    const target = event.currentTarget as HTMLElement;
    if (!target) return;

    // 仅在内容确实可横向滚动时拦截，避免影响外层纵向滚动
    const canScrollX = target.scrollWidth > target.clientWidth;
    if (!canScrollX) return;

    // 若用户本身就是横向滚动（触控板横扫 / Shift+滚轮），保持原生行为
    if (event.deltaX !== 0) return;

    if (event.deltaY === 0) return;

    event.preventDefault();
    target.scrollLeft += event.deltaY;
  }

  // ==================== 卡片点击防误触 ====================
  /** 卡片按下时的起点（用于区分 click 与 drag/select） */
  private cardPressState: {
    x: number;
    y: number;
    time: number;
    insideInteractive: boolean;
  } | null = null;

  /** 位移阈值（px）：超过视为拖动/选择 */
  private readonly CLICK_MOVE_THRESHOLD = 6;
  /** 耗时阈值（ms）：超过视为长按/拖动 */
  private readonly CLICK_TIME_THRESHOLD = 300;

  /**
   * 判定某元素是否位于"交互型子区域"内，这些区域按下 → 不触发跳转：
   * - 流水线（agent 节点，会横向滚动）
   * - 运行中 agent 列表（消息跑马灯，用户可能想细看）
   * - Tooltip 触发器（"+N个Agent工作中..."）
   * - 元信息与状态标签（用户常见选择复制）
   */
  private isInsideInteractiveZone(el: EventTarget | null, cardEl: HTMLElement): boolean {
    if (!(el instanceof Element)) return false;
    const interactiveSelectors = [
      '.task-card__pipeline',
      '.task-card__running-agent',
      '.task-card__running-agent-more',
      '.task-card__meta',
      '.task-card__status-tag',
      '.task-hitl',
    ].join(',');
    const hit = el.closest(interactiveSelectors);
    return !!hit && cardEl.contains(hit);
  }

  /** 记录按下起点与是否落在交互区 */
  onCardMouseDown(event: MouseEvent): void {
    // 仅左键纳入判定，右键 / 中键忽略
    if (event.button !== 0) {
      this.cardPressState = null;
      return;
    }
    const cardEl = event.currentTarget as HTMLElement;
    this.cardPressState = {
      x: event.clientX,
      y: event.clientY,
      time: Date.now(),
      insideInteractive: this.isInsideInteractiveZone(event.target, cardEl),
    };
  }

  /** 命中后决定是否真的跳转 */
  private shouldTriggerCardNavigation(event: MouseEvent): boolean {
    const press = this.cardPressState;
    this.cardPressState = null;
    if (!press) return true; // 键盘触发等无 mousedown 情况，保持默认跳转

    // 按下的是交互区 → 不跳转
    if (press.insideInteractive) return false;

    // 位移超阈值 → 拖动 / 文本选择
    const dx = Math.abs(event.clientX - press.x);
    const dy = Math.abs(event.clientY - press.y);
    if (dx > this.CLICK_MOVE_THRESHOLD || dy > this.CLICK_MOVE_THRESHOLD) return false;

    // 按压时长超阈值 → 长按
    if (Date.now() - press.time > this.CLICK_TIME_THRESHOLD) return false;

    return true;
  }

  /** 获取运行中 Agent 显示（最多2条） */
  getVisibleRunningAgents(session: TaskSession): { name: string; message: string }[] {
    const agents = session.lastActivity?.runningAgents || [];
    return agents.slice(0, 2);
  }

  /** 获取剩余运行中 Agent 数量 */
  getRemainingAgentCount(session: TaskSession): number {
    const agents = session.lastActivity?.runningAgents || [];
    return Math.max(0, agents.length - 2);
  }

  /** 获取剩余运行中 Agent 的 tooltip 文本 */
  getRemainingAgentsTooltip(session: TaskSession): string {
    const agents = session.lastActivity?.runningAgents || [];
    return agents
      .slice(2)
      .map((a) => `${a.name}：${a.message}`)
      .join('\n');
  }

  /**
   * 判断会话是否携带 HITL schema（决定 review 态走交互面板还是纯占位）。
   * 仅做 O(1) 长度读取，符合模板调用成本要求。
   */
  hasHitlSchema(session: TaskSession): boolean {
    const review = session?.lastActivity?.review;
    if (!review) return false;
    if (review.externalExecution) return true;
    const hasInput = Array.isArray(review.userInputSchema) && review.userInputSchema.length > 0;
    const hasFeedback = Array.isArray(review.userFeedbackSchema) && review.userFeedbackSchema.length > 0;
    const hasConfirmation = Array.isArray(review.userConfirmationRequests) && review.userConfirmationRequests.length > 0;
    const hasOutputReview = Array.isArray(review.userOutputReviewRequests) && review.userOutputReviewRequests.length > 0;
    return hasInput || hasFeedback || hasConfirmation || hasOutputReview;
  }

  /** 格式化日期为 ISO 字符串（一天开始） */
  private formatDateStart(date: Date): string {
    const d = new Date(date);
    d.setHours(0, 0, 0, 0);
    return d.toISOString();
  }

  /** 格式化日期为 ISO 字符串（一天结束） */
  private formatDateEnd(date: Date): string {
    const d = new Date(date);
    d.setHours(23, 59, 59, 999);
    return d.toISOString();
  }

  /** 初始化日期快捷选项 */
  private initDateRanges(): void {
    const today = new Date();
    const startOfToday = new Date(today.getFullYear(), today.getMonth(), today.getDate());
    const endOfToday = new Date(today.getFullYear(), today.getMonth(), today.getDate(), 23, 59, 59, 999);

    const days7Ago = new Date(startOfToday);
    days7Ago.setDate(days7Ago.getDate() - 6);

    const days30Ago = new Date(startOfToday);
    days30Ago.setDate(days30Ago.getDate() - 29);

    this.dateRanges = {
      今天: [startOfToday, endOfToday],
      近7天: [days7Ago, endOfToday],
      近30天: [days30Ago, endOfToday],
    };
  }

  /** 派生当前用户显示名与「排除自己」的成员列表 */
  private applyTeamMembers(members: TeamMember[]): void {
    this.currentDisplayName = members.find((m) => m.username === this.currentUsername)?.displayName || '';
    this.otherTeamMembers = members.filter((m) => m.username !== this.currentUsername);
  }

  /** 加载项目组成员 */
  private loadTeamMembers(): void {
    if (!this.groupName) return;

    this.relatedPersonOptionsLoaded = false;
    this.relatedPersonUserOptions = [];
    this.closeRelatedPersonEditor();

    this.dashboardService
      .getTeamMembers(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (members) => {
          this.teamMembers = members;
          this.applyTeamMembers(members);
          this.cdr.markForCheck();
        },
        error: () => {
          this.teamMembers = [];
        },
      });
  }

  formatRelatedPersonText(session: { relatedPerson?: string[] | null }): string {
    const names = this.getRelatedPersonNames(session);
    return names.length > 0 ? names.join('、') : '-';
  }

  getRelatedPersonNames(session: { relatedPerson?: string[] | null }): string[] {
    return normalizeStringArray(session.relatedPerson).filter(Boolean);
  }

  getRelatedPersonPreviewText(session: { relatedPerson?: string[] | null }): string {
    const names = this.getRelatedPersonNames(session);
    if (names.length === 0) {
      return '-';
    }
    return names.slice(0, 3).join('、');
  }

  hasMoreRelatedPersons(session: { relatedPerson?: string[] | null }): boolean {
    return this.getRelatedPersonNames(session).length > 3;
  }

  startEditRelatedPerson(session: TaskSession, event: MouseEvent): void {
    event.stopPropagation();
    event.preventDefault();

    if (this.editingRelatedPersonSessionId === session.sessionId) {
      return;
    }

    this.editingRelatedPersonSessionId = session.sessionId;
    this.relatedPersonSearchKeyword = '';
    this.ensureRelatedPersonOptions(() => {
      this.relatedPersonEditDraft = this.resolveInitialRelatedPersonSelection(session.relatedPerson, this.relatedPersonUserOptions);
      this.cdr.markForCheck();
    });
  }

  getFilteredRelatedPersonOptions(): string[] {
    const keyword = this.relatedPersonSearchKeyword.trim().toLowerCase();
    if (!keyword) {
      return this.relatedPersonUserOptions;
    }
    return this.relatedPersonUserOptions.filter((name) => name.toLowerCase().includes(keyword));
  }

  isRelatedPersonSelected(name: string): boolean {
    return this.relatedPersonEditDraft.includes(name);
  }

  toggleRelatedPersonOption(name: string, event: MouseEvent): void {
    event.stopPropagation();
    event.preventDefault();
    const next = new Set(this.relatedPersonEditDraft);
    if (next.has(name)) {
      next.delete(name);
    } else {
      next.add(name);
    }
    this.relatedPersonEditDraft = Array.from(next);
    this.cdr.markForCheck();
  }

  /** 从已选标签移除相关人 */
  removeRelatedPersonOption(name: string, event: MouseEvent): void {
    event.stopPropagation();
    event.preventDefault();
    this.relatedPersonEditDraft = this.relatedPersonEditDraft.filter((item) => item !== name);
    this.cdr.markForCheck();
  }

  cancelEditRelatedPerson(event: MouseEvent): void {
    event.stopPropagation();
    event.preventDefault();
    this.closeRelatedPersonEditor();
    this.cdr.markForCheck();
  }

  confirmEditRelatedPerson(session: TaskSession, event: MouseEvent): void {
    event.stopPropagation();
    event.preventDefault();
    this.saveRelatedPerson(session, () => this.closeRelatedPersonEditor());
  }

  private ensureRelatedPersonOptions(done?: () => void): void {
    if (this.relatedPersonOptionsLoaded) {
      done?.();
      return;
    }

    if (!this.groupName) {
      this.message.error('未选择项目组，无法加载相关人员');
      this.closeRelatedPersonEditor();
      return;
    }

    this.relatedPersonOptionsLoading = true;
    this.dashboardService
      .getGroupUserLastNameOptions(this.groupName)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.relatedPersonOptionsLoading = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (options) => {
          this.relatedPersonUserOptions = options;
          this.relatedPersonOptionsLoaded = true;
          done?.();
          this.cdr.markForCheck();
        },
        error: () => {
          this.message.error('加载相关人员选项失败');
          this.closeRelatedPersonEditor();
        },
      });
  }

  private saveRelatedPerson(session: TaskSession, onSuccess?: () => void): void {
    if (this.relatedPersonEditSaving) {
      return;
    }

    const relatedPerson = [...this.relatedPersonEditDraft];
    const notifier = normalizeStringArray(session.notifier);
    this.relatedPersonEditSaving = true;

    this.dashboardService
      .updateSessionInfo(session.sessionId, relatedPerson, notifier)
      .pipe(
        finalize(() => {
          this.relatedPersonEditSaving = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: () => {
          this.patchSessionRelatedPerson(session.sessionId, relatedPerson);
          this.message.success('相关人员已更新');
          onSuccess?.();
        },
        error: () => {
          this.message.error('相关人员更新失败');
        },
      });
  }

  private patchSessionRelatedPerson(sessionId: string, relatedPerson: string[]): void {
    for (const group of this.statusGroups) {
      const target = group.sessions.find((session) => session.sessionId === sessionId);
      if (target) {
        target.relatedPerson = [...relatedPerson];
        break;
      }
    }
  }

  private resolveInitialRelatedPersonSelection(relatedPerson: string[] | null | undefined, options: string[]): string[] {
    const current = normalizeStringArray(relatedPerson).filter(Boolean);
    if (options.length === 0) {
      return current;
    }
    const optionSet = new Set(options);
    return current.filter((name) => optionSet.has(name));
  }

  private closeRelatedPersonEditor(): void {
    this.editingRelatedPersonSessionId = null;
    this.relatedPersonEditDraft = [];
    this.relatedPersonSearchKeyword = '';
  }

  // ==================== WebSocket 实时更新 ====================

  /** 启动 WS 监听，并按当前「我的/全部」声明推送范围 */
  private startWsListening(): void {
    this.taskWsService.start();
    this.syncTaskSubscription();

    // 新任务创建 → 插入到列表头部
    this.taskWsService.newTask$.pipe(takeUntil(this.destroy$)).subscribe((event) => this.onNewTask(event));

    // 任务状态更新 → 就地更新对应卡片
    this.taskWsService.sessionUpdated$.pipe(takeUntil(this.destroy$)).subscribe((event) => this.onSessionUpdated(event));

    // 任务移除 → 从列表中删除对应卡片
    this.taskWsService.taskRemoved$.pipe(takeUntil(this.destroy$)).subscribe((event) => this.onTaskRemoved(event));
  }

  /** 按 relatedMe 向服务端同步 subscribe-tasks */
  private syncTaskSubscription(): void {
    this.taskWsService.subscribeTasks(this.relatedMe ? 'mine' : 'all');
  }

  /** 处理新任务事件 */
  private onNewTask(event: NewTaskStartedEvent): void {
    // 构造一个临时 TaskSession 插入到对应分组头部
    const newSession: TaskSession = {
      id: Date.now(), // 临时 ID，下次接口刷新会替换
      userDisplayName: event.userDisplayName,
      relatedPerson: event.relatedPerson ?? [],
      sessionId: event.sessionId,
      runId: null,
      firstMessage: event.title,
      title: event.title,
      agent: null,
      createdAt: event.createdAt,
      updatedAt: event.createdAt,
      deleted: false,
      taskType: '',
      sessionType: 'workflow',
      trigger: event.trigger,
      model: 'auto',
      scope: event.scope,
      status: event.status,
      lastActivity: event.lastActivity,
      triggerSource: event.triggerSource,
      endAt: null,
      user: 0,
      group: 0,
    };

    // 找到对应状态分组
    const group = this.statusGroups.find((g) => g.key === event.status);
    if (!group) return;

    // 检查是否已存在（防止重复）
    const exists = group.sessions.some((s) => s.sessionId === event.sessionId);
    if (!exists) {
      group.sessions = [newSession, ...group.sessions];
      group.pagination.total += 1;
      // 更新统计
      this.updateStatsForNewTask(event.status);
      this.cdr.markForCheck();
    }
  }

  /** 处理任务状态更新事件 */
  private onSessionUpdated(event: SessionUpdatedEvent): void {
    const oldStatus = event.status;

    // 在所有分组中查找该 session
    for (const group of this.statusGroups) {
      const index = group.sessions.findIndex((s) => s.sessionId === event.sessionId);
      if (index === -1) continue;

      const session = group.sessions[index];
      const previousStatus = session.status;
      const newStatus = event.status;

      // 不可变更新 session
      const updated: TaskSession = {
        ...session,
        status: newStatus,
        endAt: event.endAt || session.endAt,
        lastActivity: event.lastActivity || session.lastActivity,
      };

      if (previousStatus === newStatus) {
        // 状态未变，仅就地更新
        group.sessions = [...group.sessions.slice(0, index), updated, ...group.sessions.slice(index + 1)];
      } else {
        // 状态变更：从旧分组移除
        group.sessions = [...group.sessions.slice(0, index), ...group.sessions.slice(index + 1)];
        group.pagination.total = Math.max(0, group.pagination.total - 1);

        // 插入到新分组头部
        const newGroup = this.statusGroups.find((g) => g.key === newStatus);
        if (newGroup) {
          newGroup.sessions = [updated, ...newGroup.sessions];
          newGroup.pagination.total += 1;
        }

        // 更新统计
        this.updateStatsForStatusChange(previousStatus, newStatus);
      }

      this.cdr.markForCheck();
      return;
    }
  }

  /** 处理任务移除事件 */
  private onTaskRemoved(event: TaskRemovedEvent): void {
    for (const group of this.statusGroups) {
      const index = group.sessions.findIndex((s) => s.sessionId === event.sessionId);
      if (index === -1) continue;

      const removed = group.sessions[index];
      const oldStatus = removed.status;

      // 从分组中移除
      group.sessions = [...group.sessions.slice(0, index), ...group.sessions.slice(index + 1)];
      group.pagination.total = Math.max(0, group.pagination.total - 1);

      // 更新统计
      this.updateStatsForRemovedTask(oldStatus);

      // 当前页变空且非第一页 → 回退到上一页重新加载
      if (group.sessions.length === 0 && group.pagination.pageIndex > 1) {
        group.pagination.pageIndex -= 1;
        this.loadGroupData(group.key);
        return;
      }

      this.cdr.markForCheck();
      return;
    }
  }

  /** 新任务统计更新 */
  private updateStatsForNewTask(status: TaskStatus): void {
    this.stats = { ...this.stats, total: this.stats.total + 1 };
    if (status in this.stats) {
      this.stats = { ...this.stats, [status]: (this.stats as any)[status] + 1 };
    }
  }

  /** 状态变更统计更新 */
  private updateStatsForStatusChange(oldStatus: TaskStatus, newStatus: TaskStatus): void {
    const updated = { ...this.stats };
    if (oldStatus in updated) {
      (updated as any)[oldStatus] = Math.max(0, (updated as any)[oldStatus] - 1);
    }
    if (newStatus in updated) {
      (updated as any)[newStatus] = (updated as any)[newStatus] + 1;
    }
    this.stats = updated;
  }

  /** 移除任务统计更新 */
  private updateStatsForRemovedTask(status: TaskStatus): void {
    const updated = { ...this.stats, total: Math.max(0, this.stats.total - 1) };
    if (status in updated) {
      (updated as any)[status] = Math.max(0, (updated as any)[status] - 1);
    }
    this.stats = updated;
  }

  /** 复制 session ID 到剪贴板 */
  copySessionId(session: TaskSession, event: Event): void {
    event.stopPropagation();
    const id = session.sessionId;
    if (navigator.clipboard) {
      navigator.clipboard.writeText(id).then(
        () => {
          this.message.success('Session ID 已复制到剪贴板');
        },
        () => {
          this.message.error('复制失败，请检查浏览器权限');
        }
      );
    } else {
      const ta = document.createElement('textarea');
      ta.value = id;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      this.message.success(ok ? 'Session ID 已复制到剪贴板' : '复制失败，请手动复制');
    }
  }

  /** 卡片点击 → 加载会话详情并跳转 */
  /** 跳转到知识库入库审核详情页 */
  /** 跳转到知识库入库审核详情页（接受 TaskSession 或 KbDashboardCard） */
  gotoKbReviewDetail(card: { sessionId?: string } | undefined, event?: MouseEvent): void {
    event?.stopPropagation();
    const id = card?.sessionId ?? 'default';
    this.router.navigate(['/task-dashboard', 'kb-review', id]);
  }

  /** *ngFor trackBy：审核卡片按 sessionId 去重 */
  trackByKbCard(_: number, card: KbDashboardCard): string {
    return card.sessionId;
  }

  onCardClick(session: TaskSession, event?: MouseEvent): void {
    // 防误触：拖动、长按、文本选择、落在 pipeline / meta / running-agent 上的按压一律不跳转
    if (event && !this.shouldTriggerCardNavigation(event)) return;

    const sessionId = session.sessionId;
    const currentSessionId = this.chatState.getState().sessionId;

    // 关闭旧的资源预览面板
    if (currentSessionId && currentSessionId !== sessionId) {
      this.resourcePreviewService.closePreview();
    }

    const groupCode = this.userRole.getSelectTeam();
    this.chatState.setIsSessionHistoryLoading(true);

    forkJoin({
      res: this.multiAgentService.getSessionDetail(sessionId, groupCode),
      meta: this.multiAgentService.getSessionMeta(sessionId, groupCode),
    }).subscribe({
      next: ({ res, meta }) => {
        // 大盘同时含个人/协同会话：scope 优先来自 session-meta
        const tab = scopeToSessionTab(meta?.scope)
          ?? this.resolveTabFromRunsScope(res)
          ?? this.resolveTabFromSessionScope(session.scope);
        this.chatState.update({ activeTab: tab });

        this.workflowStreamStore.setActiveSession(sessionId);
        this.chatState.setSessionId(sessionId);
        // 标题栏整行依赖 sessionTitle。大盘跳转不会再走侧栏 selectSession，这里要自己带上。
        this.chatState.update({
          sessionAsyncTasks: meta ? meta.asyncJobs : resolveSessionAsyncTasks(res),
          sessionTitle: session.title || session.firstMessage || meta?.title || null,
          sessionTrigger: session.trigger || '',
          sessionTriggerSource: session.triggerSource || '',
          imGroup: meta ? meta.imGroup : (session.imGroup ?? null),
          redmineUrl: meta?.redmineUrl || session.redmineUrl || '',
          redmineIssueId: meta?.redmineIssueId || '',
        });
        const sessionGroup = meta?.groupName || this.extractGroupFromRuns(res);
        this.chatState.setActiveSessionGroup(sessionGroup || groupCode || null);
        this.sessionStreamStore.setHistoryRunningRun(sessionId, null);
        this.historySessionDemoStore.setSessionRunsFromResponse(sessionId, res);

        const workflowMessages = workflowRunsToMessages(res, sessionId, {
          imageCache: this.replayImageCache,
          onLatestRunningRun: (runningSessionId, runningRunId) => {
            this.sessionStreamStore.setHistoryRunningRun(runningSessionId, runningRunId);
            this.sessionStreamStore.bindRunSession(runningRunId, runningSessionId);
            this.waitForWsConnectThenReconnect(runningSessionId, runningRunId);
          },
          onReviewRun: (reviewSessionId, reviewRunId) => {
            this.waitForWsConnectThenReconnect(reviewSessionId, reviewRunId);
          },
        });

        // 卡片状态为 running 但接口返回的 runs 中无 running → 用最新 run 的 runId 发 reconnect
        if (session.status === 'running' && !workflowMessages.some((m) => m.workflowTimeline?.status === 'running')) {
          const rawRuns = Array.isArray(res) ? res : ((res as any)?.runs ?? (res as any)?.data?.runs ?? []);
          const latestRun = rawRuns[rawRuns.length - 1] as any;
          const reconnectRunId = session.runId ?? latestRun?.runId ?? latestRun?.run_id ?? null;
          if (reconnectRunId) {
            this.sessionStreamStore.setHistoryRunningRun(sessionId, reconnectRunId);
            this.sessionStreamStore.bindRunSession(reconnectRunId, sessionId);
            this.waitForWsConnectThenReconnect(sessionId, reconnectRunId);
          }
        }
        applySessionPlatformStatus(workflowMessages, meta?.platformStatus);

        this.sessionStreamStore.setSessionHistory(sessionId, workflowMessages);
        this.workflowStreamStore.setSessionWorkflowHistory(
          sessionId,
          workflowMessages
            .filter((m) => m.messageType === 'workflow' && !!m.workflowTimeline && m.workflowTimeline.status !== 'running')
            .map((m) => m.workflowTimeline!)
        );

        this.chatState.setIsSessionHistoryLoading(false);
        this.router.navigate(['/'], {
          queryParams: this.chatState.getQueryParams(),
        });

        // 附件异步回填
        this.multiAgentService.getSessionAttachments(sessionId, groupCode).subscribe({
          next: (items) => {
            const list = Array.isArray(items) ? items : [];
            this.sessionStreamStore.mergeHistoryAttachments(sessionId, groupSessionAttachmentsByRunId(list));
          },
          error: () => {},
        });

        // skill 列表异步回填
        this.multiAgentService.getSessionFunction(sessionId, groupCode).subscribe({
          next: (fnRes) => {
            this.sessionStreamStore.mergeHistoryRunSkills(sessionId, groupSessionSkillsByRunId(fnRes));
            this.sessionStreamStore.mergeHistoryRunWorkers(sessionId, groupSessionWorkersByRunId(fnRes));
            this.sessionStreamStore.mergeHistoryRunCreatedBy(sessionId, groupCreatedByUsernameByRunId(fnRes));
          },
          error: () => {},
        });
      },
      error: (err) => {
        this.chatState.setIsSessionHistoryLoading(false);
        this.message.error(resolveSessionRunsErrorMessage(err));
      },
    });
  }

  /** 等待 WS 连接成功后重连流 */
  private waitForWsConnectThenReconnect(sessionId: string, runId: string): void {
    if (this.webSocketService.isConnected('chat')) {
      this.agentWsStreamService.reconnectSessionStream(sessionId, runId);
      return;
    }

    interval(100)
      .pipe(
        filter(() => this.webSocketService.isConnected('chat')),
        take(1),
        timeout(10000),
        takeUntil(this.destroy$)
      )
      .subscribe({
        next: () => {
          this.agentWsStreamService.reconnectSessionStream(sessionId, runId);
        },
        error: () => {
          console.warn('[TaskDashboard] 等待 WS 连接超时，重连消息未发送');
        },
      });
  }

  /** 切换分组展开/收起 */
  toggleGroup(key: TaskStatus): void {
    if (this.collapsedGroups.has(key)) {
      this.collapsedGroups.delete(key);
    } else {
      this.collapsedGroups.add(key);
    }
    this.cdr.markForCheck();
  }

  /** trackBy 函数 */
  trackBySessionId(_: number, session: TaskSession): number {
    return session.id;
  }

  trackByGroupKey(_: number, group: StatusGroup): string {
    return group.key;
  }

  trackByAgentOrder(_: number, agent: { name: string; order: number }): number {
    return agent.order;
  }

  /** 看板统计人员列表 trackBy（按人员名） */
  trackByPersonStat(_: number, person: PersonStat): string {
    return person.person;
  }

  /** 看板列 trackBy（按状态 key） */
  trackByKanbanColumnKey(_: number, col: { key: TaskStatus }): string {
    return col.key;
  }

  // ==================== 删除协同会话 ====================

  /** 更新当前用户对协同会话的删除权限 */
  private updateDeletePermission(): void {
    const groupName = this.userRole.getSelectTeam() || '';
    this.canDeleteTask = this.userRole.isSysAdmin() || this.userRole.getGroupRole(groupName) === 'GA';
  }

  /**
   * 处理来自外部（如 sidebar sessions 列表）的协同会话移除通知。
   * 从本地卡片列表中移除对应 session 并更新统计。
   */
  private onExternalSessionRemoved(sessionId: string): void {
    for (const group of this.statusGroups) {
      const index = group.sessions.findIndex((s) => s.sessionId === sessionId);
      if (index === -1) continue;

      const removed = group.sessions[index];
      group.sessions = [...group.sessions.slice(0, index), ...group.sessions.slice(index + 1)];
      group.pagination.total = Math.max(0, group.pagination.total - 1);
      this.updateStatsForRemovedTask(removed.status);
      this.cdr.markForCheck();
      return;
    }
  }

  /** 超时关闭会话操作 loading 状态（sessionId → true） */
  timeoutActionLoading: Record<string, boolean> = {};

  /** 超时关闭卡片：继续流程 / 终止流程 */
  onTimeoutAction(session: TaskSession, action: 'resume' | 'terminate', event?: Event): void {
    event?.stopPropagation();
    if (action === 'terminate') {
      this.deleteConfirmTitle = '确认终止流程';
      this.deleteConfirmContent = `终止后该会话 "${session.title || session.firstMessage || '-'}" 将不再继续执行，且不能撤销。`;
      this.deleteConfirmOkText = '终止';
      this.cdr.detectChanges();
      this.modal
        .create<unknown, 'confirm' | 'cancel' | undefined>({
          nzContent: this.deleteConfirmTpl,
          nzFooter: null,
          nzClosable: true,
          nzCentered: true,
          nzMaskClosable: false,
          nzWidth: 449,
          nzClassName: 'agno-confirm-modal',
        })
        .afterClose.pipe(take(1))
        .subscribe((result) => {
          if (result !== 'confirm') return;
          this.doTimeoutAction(session, action);
        });
      return;
    }
    this.doTimeoutAction(session, action);
  }

  private doTimeoutAction(session: TaskSession, action: 'resume' | 'terminate'): void {
    this.timeoutActionLoading = { ...this.timeoutActionLoading, [session.sessionId]: true };
    this.cdr.markForCheck();
    this.dashboardService.timeoutAction(session.sessionId, action).subscribe({
      next: () => {
        this.timeoutActionLoading = { ...this.timeoutActionLoading, [session.sessionId]: false };
        this.message.success(action === 'resume' ? '已继续流程' : '已终止流程');
        this.loadGroupData(session.status);
        this.cdr.markForCheck();
      },
      error: (err) => {
        this.timeoutActionLoading = { ...this.timeoutActionLoading, [session.sessionId]: false };
        const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
        this.message.error(`${action === 'resume' ? '继续' : '终止'}流程失败: ${errorMsg}`);
        this.cdr.markForCheck();
      },
    });
  }

  /** 删除任务卡片对应的协同会话 */
  deleteTask(session: TaskSession, event?: Event): void {
    event?.stopPropagation();
    const sessionTitle = session.title || session.firstMessage || '-';

    this.deleteConfirmTitle = '确认删除会话';
    this.deleteConfirmContent = `该操作将永久删除协同会话 "${sessionTitle}"，且不能撤销。`;
    this.deleteConfirmOkText = '删除';
    this.cdr.detectChanges();

    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.deleteConfirmTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      })
      .afterClose.pipe(take(1))
      .subscribe((result) => {
        if (result !== 'confirm') return;

        const groupCode = this.userRole.getSelectTeam() ?? '';
        this.multiAgentService.deleteSession(session.sessionId, groupCode).subscribe({
          next: () => {
            this.sessionStreamStore.clearSession(session.sessionId);
            this.workflowStreamStore.clearSession(session.sessionId);
            this.message.success('会话已删除');
            // 通知其他组件（如 sidebar sessions 列表）同步移除
            this.chatState.emitTaskSessionRemoved(session.sessionId);
            // 重新请求当前分组数据
            this.loadGroupData(session.status);
            // 更新统计
            this.updateStatsForRemovedTask(session.status);
            this.cdr.markForCheck();
          },
          error: (err) => {
            const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
            this.message.error(`删除失败: ${errorMsg}`);
          },
        });
      });
  }

  // ==================== 批量删除 ====================

  /** 进入指定分组的多选模式 */
  enterMultiSelect(groupKey: TaskStatus, event: Event): void {
    event.stopPropagation();
    this.multiSelectGroupKey = groupKey;
    this.multiSelectIds = new Set<string>();
    this.cdr.markForCheck();
  }

  /** 退出多选模式 */
  exitMultiSelect(event?: Event): void {
    if (event) event.stopPropagation();
    this.multiSelectGroupKey = null;
    this.multiSelectIds = new Set<string>();
    this.cdr.markForCheck();
  }

  /** 切换单个卡片的选中状态 */
  toggleCardSelect(session: TaskSession, event: Event): void {
    event.stopPropagation();
    if (this.multiSelectIds.has(session.sessionId)) {
      this.multiSelectIds.delete(session.sessionId);
    } else {
      this.multiSelectIds.add(session.sessionId);
    }
    this.cdr.markForCheck();
  }

  /** 全选当前分组当前页 */
  selectAllInGroup(event: Event): void {
    event.stopPropagation();
    if (!this.multiSelectGroupKey) return;
    const group = this.statusGroups.find((g) => g.key === this.multiSelectGroupKey);
    if (!group) return;
    for (const session of group.sessions) {
      this.multiSelectIds.add(session.sessionId);
    }
    this.cdr.markForCheck();
  }

  /** 取消全选当前分组 */
  deselectAllInGroup(event: Event): void {
    event.stopPropagation();
    this.multiSelectIds = new Set<string>();
    this.cdr.markForCheck();
  }

  /** 全选/取消全选切换 */
  toggleSelectAll(event: Event): void {
    if (this.isAllSelectedInGroup()) {
      this.deselectAllInGroup(event);
    } else {
      this.selectAllInGroup(event);
    }
  }

  /** 判断当前分组是否全选 */
  isAllSelectedInGroup(): boolean {
    if (!this.multiSelectGroupKey) return false;
    const group = this.statusGroups.find((g) => g.key === this.multiSelectGroupKey);
    if (!group || group.sessions.length === 0) return false;
    return group.sessions.every((s) => this.multiSelectIds.has(s.sessionId));
  }

  /** 复制单个会话链接到剪贴板 */
  shareTask(session: TaskSession, event: Event): void {
    event.stopPropagation();
    const groupCode = this.userRole.getSelectTeam() ?? '';
    const params = new URLSearchParams({ session: session.sessionId });
    if (this.resolveTabFromSessionScope(session.scope) === 'task') {
      params.set('tab', 'task');
    }
    if (groupCode) params.set('team', groupCode);
    const url = `${window.location.origin}/?${params.toString()}`;

    if (navigator.clipboard) {
      navigator.clipboard.writeText(url).then(
        () => {
          this.message.success('会话链接已复制到剪贴板');
        },
        () => {
          this.message.error('复制失败，请检查浏览器权限');
        }
      );
    } else {
      const ta = document.createElement('textarea');
      ta.value = url;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      this.message.success(ok ? '会话链接已复制到剪贴板' : '复制失败，请手动复制');
    }
  }

  /** 批量分享选中卡片：将每个会话的跳转链接拼接后复制到剪贴板 */
  batchShareSelected(event: Event): void {
    event.stopPropagation();
    const selectedIds = Array.from(this.multiSelectIds);
    if (selectedIds.length === 0) return;

    const groupCode = this.userRole.getSelectTeam() ?? '';
    const origin = window.location.origin;
    const scopeById = new Map<string, string>();
    for (const group of this.statusGroups) {
      for (const s of group.sessions) {
        scopeById.set(s.sessionId, s.scope);
      }
    }
    const links = selectedIds.map((sessionId) => {
      const params = new URLSearchParams({ session: sessionId });
      if (this.resolveTabFromSessionScope(scopeById.get(sessionId)) === 'task') {
        params.set('tab', 'task');
      }
      if (groupCode) params.set('team', groupCode);
      return `${origin}/?${params.toString()}`;
    });
    const text = links.join('\n');

    if (navigator.clipboard) {
      navigator.clipboard.writeText(text).then(
        () => {
          this.message.success(`已复制 ${selectedIds.length} 个会话链接到剪贴板`);
        },
        () => {
          this.message.error('复制失败，请检查浏览器权限');
        }
      );
    } else {
      // 降级：非 HTTPS 或旧浏览器
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      if (ok) {
        this.message.success(`已复制 ${selectedIds.length} 个会话链接到剪贴板`);
      } else {
        this.message.error('复制失败，请手动复制');
      }
    }
  }

  /** 批量删除选中的卡片 */
  batchDeleteSelected(event: Event): void {
    event.stopPropagation();
    const selectedIds = Array.from(this.multiSelectIds);
    if (selectedIds.length === 0) return;

    if (selectedIds.length > this.BATCH_DELETE_LIMIT) {
      this.message.warning(`一次最多删除 ${this.BATCH_DELETE_LIMIT} 个会话，当前选中 ${selectedIds.length} 个，请取消部分选中后重试。`);
      return;
    }

    this.deleteConfirmTitle = '确认批量删除';
    this.deleteConfirmContent = `该操作将永久删除 ${selectedIds.length} 个会话，且不能撤销。`;
    this.deleteConfirmOkText = `删除（${selectedIds.length}个）`;
    this.cdr.detectChanges();

    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.deleteConfirmTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      })
      .afterClose.pipe(take(1))
      .subscribe((result) => {
        if (result !== 'confirm') return;

        const groupCode = this.userRole.getSelectTeam() ?? '';
        const groupKey = this.multiSelectGroupKey;
        this.multiAgentService.batchDeleteSessions(selectedIds, groupCode).subscribe({
          next: () => {
            for (const id of selectedIds) {
              this.sessionStreamStore.clearSession(id);
              this.workflowStreamStore.clearSession(id);
              this.chatState.emitTaskSessionRemoved(id);
            }
            this.message.success(`已删除 ${selectedIds.length} 个会话`);
            // 退出多选模式
            this.exitMultiSelect();
            // 重新加载对应分组数据
            if (groupKey) {
              this.loadGroupData(groupKey);
              // 更新统计：批量减少
              for (let i = 0; i < selectedIds.length; i++) {
                this.updateStatsForRemovedTask(groupKey);
              }
            }
            this.cdr.markForCheck();
          },
          error: (err) => {
            const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
            this.message.error(`批量删除失败: ${errorMsg}`);
          },
        });
      });
  }

  /**
   * 判断会话是否涉及 TestAgent（agents / runningAgents 任一 name 含 `-testagent-`，大小写不敏感）。
   * 命中后卡片 meta 区展示"查看设备执行计划"按钮入口。
   * 模板调用频次说明：每张卡片渲染一次，每次至多遍历 (agents + runningAgents) ≈ 10 个轻量字符串，
   */
  hasTestAgent(session: TaskSession): boolean {
    const activity = session?.lastActivity;
    if (!activity) return false;
    const KEYWORD = '-testagent-';
    const hit = (name: string | undefined | null): boolean => !!name && name.toLowerCase().includes(KEYWORD);
    return (activity.agents || []).some((a) => hit(a?.name)) || (activity.runningAgents || []).some((a) => hit(a?.name));
  }

  /**
   * 打开"设备执行计划"弹窗，sessionId 取自当前任务卡片。
   * 仅当 `hasTestAgent(session)` 命中时按钮才会展示。
   */
  openDevicePlanForSession(session: TaskSession, event: Event): void {
    event.stopPropagation();
    if (!session?.sessionId) return;
    this.modal.create({
      nzContent: DeviceExecutionPlanModalComponent,
      nzData: {
        sessionId: session.sessionId,
      },
      nzWidth: 1200,
      nzCentered: true,
      nzKeyboard: false,
      nzMaskClosable: false,
      nzClosable: false,
      nzFooter: null,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'device-execution-plan-modal',
    });
  }

  /** 打开"问题反馈列表"弹窗（GET /agent/user-feedback，按当前组筛选） */
  openUserFeedbackList(): void {
    this.modal.create({
      nzContent: UserFeedbackModalComponent,
      nzData: {
        groupName: this.groupName,
      },
      nzWidth: 1000,
      nzCentered: true,
      nzMaskClosable: true,
      nzClosable: false,
      nzFooter: null,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'user-feedback-modal-wrap',
    });
  }

  /** 打开"创建Im群"弹窗（弹窗内部统一按 Im-group → redmine-ticket → group_user 解析成员） */
  openImGroup(session: TaskSession, event: Event): void {
    event.stopPropagation();
    if (!session?.sessionId) return;
    this.modal.create({
      nzContent: CreateImGroupModalComponent,
      nzData: {
        sessionId: session.sessionId,
        onImGroupResolved: (pg: { imGroupId: string; groupName: string; status: string }) => {
          this.updateSessionImGroup(session.sessionId, pg);
        },
      },
      nzTitle: `创建${this.imName}澄清群`,
      nzWidth: 480,
      nzCentered: true,
      nzMaskClosable: false,
      nzClosable: true,
      nzKeyboard: false,
      nzFooter: null,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'create-im-group-modal',
    });
  }

  /** 跳转到已关联的 Im 群 */
  openExistingImGroup(session: TaskSession, event: Event): void {
    event.stopPropagation();
    const pg = session?.imGroup;
    if (!pg?.imGroupId) return;
    openImClient(pg.imGroupId);
  }

  /** 跳转关联的需求管理系统工单（redmine_url 非空时显示） */
  openRedmine(session: TaskSession, event: Event): void {
    event.stopPropagation();
    const url = session?.redmineUrl?.trim();
    if (!url) return;
    window.open(url, '_blank', 'noopener');
  }

  /** 不可变更新某个 session 的 ImGroup，触发 OnPush 变更检测 */
  private updateSessionImGroup(sessionId: string, pg: { imGroupId: string; groupName: string; status: string }): void {
    for (const group of this.statusGroups) {
      const idx = group.sessions.findIndex((s) => s.sessionId === sessionId);
      if (idx >= 0) {
        const updated = { ...group.sessions[idx], imGroup: pg };
        group.sessions = [...group.sessions.slice(0, idx), updated, ...group.sessions.slice(idx + 1)];
        this.cdr.markForCheck();
        return;
      }
    }
  }

  /** HITL 面板创建群成功后通知父组件更新 */
  onHitlImGroupResolved(event: { sessionId: string; imGroup: { imGroupId: string; groupName: string; status: string } }): void {
    this.updateSessionImGroup(event.sessionId, event.imGroup);
  }

  /**
   * 从 runs 数据中提取 session 所属的 group。
   * 通过解析 runs[0].userId（格式：groupname_username）获取。
   */
  private extractGroupFromRuns(runsData: unknown): string | null {
    const runs = this.normalizeRuns(runsData);
    if (runs.length === 0) {
      return null;
    }

    const rawUserId: string = (runs[0]?.['userId'] as string) ?? '';
    if (!rawUserId) {
      return null;
    }

    // userId 格式为 groupname_username
    // 除 _demo 外，groupname 中不含 '_'，可用第一个 '_' 分割；_demo 需特殊处理
    if (rawUserId.startsWith('_demo_')) {
      return '_demo';
    }

    const firstIdx = rawUserId.indexOf('_');
    if (firstIdx <= 0) {
      return null;
    }

    return rawUserId.substring(0, firstIdx);
  }

  /** 根据 runs 首条 scope 判定侧栏 tab：private→个人，project→协同 */
  private resolveTabFromRunsScope(runsData: unknown): 'recent' | 'task' | undefined {
    const runs = this.normalizeRuns(runsData);
    if (runs.length === 0) return undefined;
    const scope = String(runs[0]?.['scope'] ?? '')
      .trim()
      .toLowerCase();
    if (scope === 'private') return 'recent';
    if (scope === 'project') return 'task';
    return undefined;
  }

  /** 个人会话（scope=private）：卡片标题左侧展示锁标 */
  isPrivateSession(session: { scope?: string } | null | undefined): boolean {
    return String(session?.scope ?? '')
      .trim()
      .toLowerCase() === 'private';
  }

  /** 根据会话 scope 判定侧栏 tab；无法识别时默认协同（兼容旧数据） */
  private resolveTabFromSessionScope(scope: unknown): 'recent' | 'task' {
    const normalized = String(scope ?? '')
      .trim()
      .toLowerCase();
    if (normalized === 'private') return 'recent';
    if (normalized === 'project') return 'task';
    return 'task';
  }

  private normalizeRuns(runsData: unknown): Array<Record<string, unknown>> {
    if (Array.isArray(runsData)) {
      return runsData as Array<Record<string, unknown>>;
    }
    if (runsData && typeof runsData === 'object') {
      const wrapped = runsData as Record<string, unknown>;
      const nested = wrapped['runs'] ?? (wrapped['data'] as Record<string, unknown> | undefined)?.['runs'];
      if (Array.isArray(nested)) {
        return nested as Array<Record<string, unknown>>;
      }
    }
    return [];
  }

  /** 从 localStorage 恢复待处理分组列数（优先级最高） */
  private restoreReviewColumns(): void {
    try {
      const stored = localStorage.getItem(this.REVIEW_COLUMNS_STORAGE_KEY);
      if (stored === '1' || stored === '2') {
        this.reviewColumns = Number(stored) as 1 | 2;
      }
    } catch {
      // localStorage 不可用时静默回退
    }
  }

  /** 切换待处理分组列数（1↔2）并持久化 */
  toggleReviewColumns(event: MouseEvent): void {
    event.stopPropagation();
    this.reviewColumns = this.reviewColumns === 1 ? 2 : 1;
    try {
      localStorage.setItem(this.REVIEW_COLUMNS_STORAGE_KEY, String(this.reviewColumns));
    } catch {
      // localStorage 不可用时静默忽略
    }
  }
}
