import {
  Component,
  OnInit,
  OnDestroy,
  AfterViewInit,
  ChangeDetectorRef,
  ViewChild,
  ElementRef,
  HostListener,
  TemplateRef,
} from '@angular/core';
import { DomSanitizer, SafeUrl } from '@angular/platform-browser';
import { Router, ActivatedRoute } from '@angular/router';
import { Subject, of, Subscription } from 'rxjs';
import { takeUntil, take, debounceTime, distinctUntilChanged, filter, finalize, map, switchMap, catchError, timeout } from 'rxjs/operators';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { EVAL_MODULE_ENABLED, EVAL_RULE_SKILL } from '@domain/mount';

import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { UserRoleService } from '../../../services/core/userRole.service';
import { DigitalWorkerService } from '../../../services/digital-worker/digital-worker.service';
import { DigitalWorkerStateService, toSummonedWorker } from '../../../services/digital-worker/digital-worker-state.service';
import { AgentChatInputRefService } from '../../../services/chat/agent-chat-input-ref.service';
import { AgentChatStateService } from '../../../services/chat/agent-chat-state.service';
import { AgentWsStreamService } from '../../../services/chat/agent-ws-stream.service';
import { WebSocketService } from '../../../services/core/web-socket.service';
import { DigitalWorkerWsStreamService } from '../../../services/digital-worker/digital-worker-ws-stream.service';
import { UtilsService } from '../../../services/core/utils.service';
import { InputSchemaFormStateService } from '../../../services/chat/input-schema-form-state.service';
import { BindImBotModalComponent } from './bind-im-bot-modal/bind-im-bot-modal.component';
import { ImBotBindInfoModalComponent } from './im-bot-bind-info-modal/im-bot-bind-info-modal.component';
import { ImWorkerService } from '../../../services/digital-worker/im-worker.service';
import { canOpenImClient, getImProductName } from '@config/app.config.helpers';
import {
  DwCategory,
  DwAgentMember,
  DigitalWorker,
  DwEvalConfig,
  DwScoreTrend,
  DwScoreTrendItem,
  GroupUser,
  DwVisibility,
  DW_VISIBILITY_OPTIONS,
  ScopeGroupOption,
  ScopeUserOption,
  DwBoundRobot,
  DwBindImState,
  DigitalWorkerListSnapshot,
  ImRobotDetail,
  resolveImBindStatus,
  hydrateBoundRobot,
  resolveBoundRobotKey,
  boundRobotToDetail,
  JwksKey,
} from '@domain/digital-worker';

const PAGE_SIZE = 16;

@Component({
  selector: 'app-digital-worker-page',
  templateUrl: './digital-worker-page.component.html',
  styleUrls: ['./digital-worker-page.component.less'],
})
export class DigitalWorkerPageComponent implements OnInit, AfterViewInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private searchSubject$ = new Subject<string>();
  private mobileMediaQuery: MediaQueryList | undefined;
  private mobileMediaListener: ((e: MediaQueryListEvent) => void) | undefined;
  isMobile = false;
  /** 是否展示「绑定Im机器人」按钮（随 urls.im.openClient 配置） */
  readonly canBindImBot = canOpenImClient();
  readonly imName = getImProductName();
  hoveredWorker: DigitalWorker | null = null;
  /** 趋势图 ECharts 配置（hover 加载后更新） */
  weeklyScoreTrendOptions: Record<string, unknown> | null = null;
  weeklyScoreTrendLoading = false;
  weeklyScoreTrendError = false;
  /** 趋势统计范围文字（如 "08-27 ~ 09-06"） */
  weeklyScoreDateRange = '';

  categories: DwCategory[] = [];
  workers: DigitalWorker[] = [];
  totalCount = 0;
  currentPage = 1;
  pageSize = PAGE_SIZE;
  loading = false;

  /** AI 评测：保存后发 WS、等 RunStarted 期间的全页 loading */
  aiEvalSessionCreating = false;
  private aiEvalPendingToken: string | null = null;
  private aiEvalPendingSub: Subscription | null = null;

  /** 最近使用的数字员工列表（最多 10 个） */
  recentWorkers: DigitalWorker[] = [];
  recentLoading = false;
  recentCollapsed = false;

  /** 所有分类的 workerCount 之和，用于「全部」tab 角标 */
  get totalWorkerCount(): number {
    return this.categories.reduce((sum, cat) => sum + (cat.workerCount ?? 0), 0);
  }

  /** 当前选中的分类 tab；null 表示「全部」 */
  activeCategoryName: string | null = null;

  /** 搜索关键字 */
  searchText = '';
  appliedSearchText = '';

  /** 搜索下拉相关 */
  searchResults: DigitalWorker[] = [];
  showSearchDropdown = false;
  searchLoading = false;
  private searchBlurTimer: ReturnType<typeof setTimeout> | null = null;

  /** 深链待打开的 Agent slug（来自 ?dwAgent=），loadWorkers 后匹配并自动 openDetail */
  private pendingOpenAgentSlug: string | null = null;

  /** 分类管理弹窗 */
  categoryModalVisible = false;
  categoryModalLoading = false;
  /** 弹窗内「新增/编辑」内联表单是否展开（与弹窗可见性分离） */
  categoryFormVisible = false;

  /** 数字员工管理弹窗 */
  workerModalVisible = false;
  workerFormMode: 'create' | 'edit' = 'create';
  /** 传给 WorkerFormModalComponent 的初始数据（create 时 null，edit 时填充） */
  workerModalInitialData: {
    id: number;
    name: string;
    displayName: string;
    description: string;
    avatar: string;
    category: number | null;
    groupName: string;
    agentType: 'default' | 'skills';
    agentUrl: string;
    skills: string[];
    cli: 'claudecode' | '';
    gitRepo: string;
    samplePrompt: string;
    manual: string;
    visibility: DwVisibility;
    createdBy: number | null;
    authEnabled: boolean;
    signingKeyId: number | null;
    signingKeyName: string | null;
    _authManageable?: boolean;
  } | null = null;

  /** JWT 密钥列表（当前用户可用，编辑弹窗打开时加载） - 已移至 WorkerFormModalComponent */
  @ViewChild('detailManualText')
  set detailManualTextRef(ref: ElementRef<HTMLParagraphElement> | undefined) {
    this.detailManualEl = ref?.nativeElement ?? null;
    if (this.detailManualEl) {
      this.scheduleMeasureDetailManualOverflow();
    }
  }

  visibilityOptions = DW_VISIBILITY_OPTIONS;
  readonly evalModuleEnabled = EVAL_MODULE_ENABLED;

  /** 本周评测得分折线图配置（weeklyScorePopoverTpl 使用） */
  weeklyScoreChartOptions: object = {};

  /** 获取可见范围的文案（详情弹窗使用） */
  getVisibilityLabel(value: DwVisibility): string {
    const normalizedValue = value === 'project' ? 'private' : value;
    const opt = this.visibilityOptions.find((o) => o.value === normalizedValue);
    return opt ? opt.label : normalizedValue;
  }

  /** 新增/编辑分类表单 */
  categoryFormMode: 'create' | 'edit' = 'create';
  categoryFormData = { id: 0, name: '', isActive: true };
  categoryFormSaving = false;

  /** 详情抽屉 */
  detailVisible = false;
  detailWorker: DigitalWorker | null = null;
  /** 详情说明书是否已全部展开 */
  detailManualExpanded = false;
  /** 说明书超过 6 行时才显示展开按钮 */
  detailManualOverflow = false;
  private detailManualEl: HTMLElement | null = null;
  private detailManualMeasureTimer: ReturnType<typeof setTimeout> | null = null;

  /** 我的收藏筛选 */
  showFavoritesOnly = false;

  /** 在线可召唤筛选 */
  showCallableOnly = false;

  /** 仅本组筛选 */
  showInGroupOnly = false;

  /** 我创建的筛选 */
  showMineOnly = false;

  /** 官方筛选 */
  showOfficialOnly = false;

  /** 排序方式：默认 / 最热 / 最新 */
  ordering: 'default' | 'hottest' | 'newest' = 'default';

  /** 是否为系统管理员 */
  isAdmin = false;
  /** 系统管理员或当前组项目管理员可指定创建者 */
  canAssignCreator = false;
  groupName = '_demo';

  /** 创建者下拉选项（全量，前端过滤） */
  creatorOptions: GroupUser[] = [];
  creatorOptionsLoading = false;
  /** 已请求/在途的 group-user 对应项目组，同组去重避免进页连打多次 */
  private creatorOptionsLoadedForGroup: string | null = null;

  /** 当前用户 username（用于「我创建的」筛选 + canEditWorker 判断） */
  currentUsername = '';

  // ─── 多维筛选面板 ─────────────────────────────
  /** 筛选面板是否可见 */
  filterPanelVisible = false;

  /** 卡片视图模式：small=小卡片（横向）/ large=大卡片（竖向） */
  cardViewMode: 'small' | 'large' = (localStorage.getItem('dw-card-view-mode') as 'small' | 'large') || 'small';

  /** 顶层 Tab：worker=数字员工 / group=数字员工组 */
  workerTab: 'worker' | 'group' = 'worker';

  saveCardViewMode(mode: 'small' | 'large'): void {
    localStorage.setItem('dw-card-view-mode', mode);
  }

  @ViewChild('tabsContainerEl') tabsContainerEl!: ElementRef<HTMLDivElement>;
  /** 截断后可见的分类 */
  visibleCategories: DwCategory[] = [];
  /** 溢出分类（下拉展示） */
  overflowCategories: DwCategory[] = [];
  private tabsResizeObserver: ResizeObserver | null = null;

  @ViewChild('recentScrollEl') recentScrollEl!: ElementRef<HTMLDivElement>;
  recentDragging = false;
  private recentDragState: { startX: number; scrollLeft: number } | null = null;

  @ViewChild('workersBodyEl') workersBodyEl!: ElementRef<HTMLDivElement>;

  /** 已选择的项目组名称列表 */
  filterGroups: string[] = [];
  filterGroupSearch = '';
  filterGroupOptions: ScopeGroupOption[] = [];
  filterGroupSearchLoading = false;
  showFilterGroupDropdown = false;
  filterGroupActiveIndex = -1;
  private filterGroupSearch$ = new Subject<string>();
  private filterGroupBlurTimer: ReturnType<typeof setTimeout> | null = null;

  /** 在线状态筛选：null=全部 true=在线 false=离线 */
  filterOnlineStatus: boolean | null = null;

  /** 权限状态筛选：null=全部 true=可用 false=不可用 */
  filterCallableStatus: boolean | null = null;

  /** 已选择的发布者用户名列表 */
  filterPublishers: string[] = [];
  filterPublisherSearch = '';
  filterPublisherOptions: ScopeUserOption[] = [];
  filterPublisherSearchLoading = false;
  showFilterPublisherDropdown = false;
  filterPublisherActiveIndex = -1;
  private filterPublisherSearch$ = new Subject<string>();
  private filterPublisherBlurTimer: ReturnType<typeof setTimeout> | null = null;

  /** 发布者显示名缓存 username → displayName */
  filterPublisherDisplayMap: Record<string, string> = {};

  /** 当前已召唤的专家 id 集合 */
  summonedIds = new Set<number>();

  /** 正在拉取详情以决定绑定弹窗的 worker id */
  bindImLoadingIds: Record<number, boolean> = {};

  /** 正在刷新 agent_detail 的 worker id */
  refreshDetailLoadingIds: Record<number, boolean> = {};

  private canEditWorker(worker: DigitalWorker): boolean {
    if (worker.isEditable === true) return true;
    if (this.isAdmin) return true;
    return !!this.currentUsername && worker.createdByUsername === this.currentUsername;
  }

  private normalizeWorker(worker: DigitalWorker): DigitalWorker {
    // 预计算 agent_url 类型，避免模板热点正则
    const url = worker.agentUrl || '';
    const workerType: 'workflow' | 'team' | null = /\/workflows\//.test(url) ? 'workflow' : /\/teams\//.test(url) ? 'team' : null;

    // 预计算成员展示列表和颜色 Map，避免模板热点 hash 计算
    const members = worker.agentDetail?.members ?? [];

    // 给所有成员注入 _initial（详情页完整列表也能直接用）
    const allMembersWithInitial = members.map((m) => ({
      ...m,
      _initial: this.getMemberInitial(m.name),
    }));

    // 卡片展示：最多 MEMBER_AVATAR_MAX 个
    const memberList = allMembersWithInitial.slice(0, this.MEMBER_AVATAR_MAX);
    const memberExtra = Math.max(0, members.length - this.MEMBER_AVATAR_MAX);

    // 颜色 Map：覆盖所有成员
    const memberColors: Record<string, string> = {};
    allMembersWithInitial.forEach((m) => {
      if (!(m.name in memberColors)) {
        memberColors[m.name] = this.getMemberAvatarColor(m.name);
      }
    });

    // 将带 _initial 的完整列表回写到 agentDetail，供详情页使用
    const agentDetail = members.length > 0 ? { ...(worker.agentDetail ?? {}), members: allMembersWithInitial } : worker.agentDetail;

    const boundRobot = hydrateBoundRobot(worker);
    const bindIm = this.resolveBindImView({ ...worker, boundRobot });

    return {
      ...worker,
      manual: (worker.manual || '').trim(),
      boundRobot,
      agentDetail,
      // 严格取后端原始 isEditable，用于鉴权设置的独立权限判断（不含 admin/创建人兜底）
      _authManageable: worker.isEditable === true,
      isEditable: this.canEditWorker(worker),
      _workerType: workerType,
      _memberList: memberList,
      _memberExtra: memberExtra,
      _memberColors: memberColors,
      _bindImState: bindIm.state,
      _bindImLabel: bindIm.label,
      _bindImTooltip: bindIm.tooltip,
    };
  }

  /** 由 /agent/digital-worker.status 预计算卡片按钮文案 */
  private resolveBindImView(worker: DigitalWorker): {
    state: DwBindImState;
    label: string;
    tooltip: string;
  } {
    const status = resolveImBindStatus(worker);
    const name = worker.boundRobot?.robotNickname?.trim();
    if (status === 'success') {
      return { state: 'bound', label: '已绑定', tooltip: name ? `已绑定 ${name}` : '已绑定' };
    }
    if (status === 'binding') {
      return { state: 'reviewing', label: '审核中', tooltip: name ? `${name} 审核中` : '审核中' };
    }
    if (status === 'failed') {
      const reason = worker.boundRobot?.failReason?.trim() || worker.failReason?.trim();
      return { state: 'failed', label: '绑定失败', tooltip: reason || '绑定失败' };
    }
    return { state: 'unbound', label: '去绑定', tooltip: `绑定 ${this.imName} 机器人` };
  }

  private normalizeWorkers(workers: DigitalWorker[]): DigitalWorker[] {
    return (workers || []).map((worker) => this.normalizeWorker(worker));
  }

  /**
   * 递归解析 workflow steps 树，提取所有含 agent/team/workflow 字段的步骤成员。
   * 数据结构：step.agent|team|workflow（直接挂在 step 上，无 item 层）；
   *           step.steps 用于嵌套（Parallel/Steps 等类型）。
   * 遍历过程中只要遇到 agent/team/workflow 字段就记录，并继续递归子 steps。
   */
  private parseStepsMembers(steps: any[]): DwAgentMember[] {
    const members: DwAgentMember[] = [];
    const seenNames = new Set<string>();

    const traverse = (stepList: any[]) => {
      if (!Array.isArray(stepList)) return;
      for (const step of stepList) {
        if (!step) continue;

        // 提取成员：agent / team / workflow 三种字段直接挂在 step 上
        const memberObj = step.agent ?? step.team ?? step.workflow;
        if (memberObj && memberObj.name && !seenNames.has(memberObj.name)) {
          seenNames.add(memberObj.name);
          members.push({
            id: String(memberObj.db_id ?? memberObj.id ?? memberObj.name),
            name: memberObj.name,
          });
        }

        // 递归深入子 steps（Parallel / Steps 等嵌套类型）
        if (Array.isArray(step.steps)) {
          traverse(step.steps);
        }
      }
    };

    traverse(steps);
    return members;
  }

  /**
   * 异步解析 workflow 类型员工的 steps 成员。
   * 对目标列表中尚无 members 的 workflow 员工，在下一个宏任务中解析并回写。
   * @param workerList 当前列表（引用）
   * @param onUpdate  解析完成后的回调（传入替换后的新数组）
   */
  private resolveWorkflowMembers(workerList: DigitalWorker[], onUpdate: (updated: DigitalWorker[]) => void): void {
    const targets = workerList.filter(
      (w) =>
        w._workerType === 'workflow' &&
        !w.agentDetail?.members?.length &&
        Array.isArray((w.agentDetail as any)?.steps) &&
        ((w.agentDetail as any).steps as any[]).length > 0
    );
    if (!targets.length) return;

    // setTimeout(0) 让当前帧先渲染，避免阻塞 UI
    setTimeout(() => {
      let changed = false;
      const updated = [...workerList];

      for (const worker of targets) {
        const steps = (worker.agentDetail as any).steps as any[];
        const parsedMembers = this.parseStepsMembers(steps);
        if (!parsedMembers.length) continue;

        const idx = updated.findIndex((w) => w.id === worker.id);
        if (idx === -1) continue;

        // 将解析出的 members 注入 agentDetail，再重新 normalize
        const patched: DigitalWorker = {
          ...worker,
          agentDetail: { ...worker.agentDetail, members: parsedMembers },
        };
        updated[idx] = this.normalizeWorker(patched);
        changed = true;
      }

      if (changed) {
        onUpdate(updated);
      }
    }, 0);
  }

  constructor(
    private dwService: DigitalWorkerService,
    private cdr: ChangeDetectorRef,
    private sanitizer: DomSanitizer,
    private message: NzMessageService,
    private modal: NzModalService,
    public userRole: UserRoleService,
    private router: Router,
    private route: ActivatedRoute,
    private dwState: DigitalWorkerStateService,
    private inputRef: AgentChatInputRefService,
    private chatState: AgentChatStateService,
    private agentWsStream: AgentWsStreamService,
    private webSocketService: WebSocketService,
    private dwWsStream: DigitalWorkerWsStreamService,
    private utilsService: UtilsService,
    private schemaFormState: InputSchemaFormStateService,
    private imWorker: ImWorkerService,
  ) { }

  /** 默认头像图片总数 */
  private readonly DEFAULT_HEADER_ICON_COUNT = 20;

  /** 处理头像 URL，支持 base64 和普通 URL */
  getAvatarSrc(avatar: string): SafeUrl {
    if (avatar?.startsWith('data:')) {
      return this.sanitizer.bypassSecurityTrustUrl(avatar);
    }
    return avatar;
  }

  /** avatar 为空时，根据 worker id 确定性选取一张默认头像 */
  getDefaultAvatar(workerId: number): string {
    const index = (workerId % this.DEFAULT_HEADER_ICON_COUNT) + 1;
    return `assets/defaultHeaderIcons/${index}.png`;
  }

  ngOnInit(): void {
    // 初始化管理员状态和 groupName（成员列表由下方 selectTeamChange / userInfoChange 统一拉取，避免进页连打 3 次）
    this.isAdmin = this.userRole.isSysAdmin();
    this.groupName = this.userRole.getSelectTeam() || '_demo';
    this.initMobileDetection();

    // 深链：从数据看板跳转过来时 ?dwAgent=<slug>&dwName=<displayName>，填入搜索框并在首屏 loadWorkers 后自动打开详情
    const qp = this.route.snapshot.queryParams;
    this.workerTab = qp['tab'] === 'group' ? 'group' : 'worker';
    const dwAgent = qp['dwAgent'];
    if (dwAgent) {
      this.pendingOpenAgentSlug = dwAgent;
      const fillName = qp['dwName'] || dwAgent;
      this.searchText = fillName;
      this.appliedSearchText = fillName;
      this.currentPage = 1;
    } else {
      // 无深链时：同项目组恢复离开前的筛选/分页（列表数据仍走 init 重拉）
      const cached = this.dwService.listSnapshot;
      if (cached && cached.groupName === this.groupName) {
        this.restoreFromListSnapshot(cached);
      }
    }

    // 初始化当前用户名
    const initInfo = this.userRole.userInfo;
    if (initInfo?.username) {
      this.currentUsername = initInfo.username;
    }
    // 若 userInfo 尚未加载，等待变化
    this.userRole.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe((info) => {
      if (info?.username && !this.currentUsername) {
        this.currentUsername = info.username;
      }
      this.syncCreatorAssignPermission();
    });

    // 团队变更时刷新数据 + 管理员状态（BehaviorSubject 首帧同组不重置筛选）
    this.userRole.selectTeamChange
      .pipe(
        filter((name) => name !== undefined && name !== null),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName) => {
        const nextGroup = groupName || '_demo';
        const groupChanged = nextGroup !== this.groupName;
        this.groupName = nextGroup;
        this.isAdmin = this.userRole.isSysAdmin();
        if (groupChanged) {
          this.creatorOptionsLoadedForGroup = null;
          this.dwService.clearListSnapshot();
          this.resetListFiltersToDefault();
        }
        this.syncCreatorAssignPermission();
        this.init();
      });

    // 监听已召唤状态变化
    this.dwState.summonedIds$.pipe(takeUntil(this.destroy$)).subscribe((ids) => {
      this.summonedIds = ids;
      this.cdr.markForCheck();
    });

    // WebSocket 在线状态 / 收藏数实时监听（service 已全局自动启动）
    this.dwWsStream.onlineChange$.pipe(takeUntil(this.destroy$)).subscribe((items) => {
      let changed = false;
      for (const item of items) {
        const worker = this.workers.find((w) => w.id === item.id);
        if (worker && worker.isOnline !== item.isOnline) {
          worker.isOnline = item.isOnline;
          changed = true;
        }
        // 同步更新最近使用列表的在线状态
        const recentWorker = this.recentWorkers.find((w) => w.id === item.id);
        if (recentWorker && recentWorker.isOnline !== item.isOnline) {
          recentWorker.isOnline = item.isOnline;
          changed = true;
        }
      }
      if (changed) {
        this.cdr.markForCheck();
      }
    });

    this.dwWsStream.favoriteChange$.pipe(takeUntil(this.destroy$)).subscribe((items) => {
      let changed = false;
      for (const item of items) {
        const worker = this.workers.find((w) => w.id === item.id);
        if (worker && worker.favoriteCount !== item.favoriteCount) {
          worker.favoriteCount = item.favoriteCount;
          changed = true;
        }
      }
      if (changed) {
        this.cdr.markForCheck();
      }
    });

    // 搜索防抖
    this.searchSubject$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe((keyword) => {
      this.searchText = keyword;
      const trimmedKeyword = keyword.trim();

      if (!trimmedKeyword) {
        this.searchResults = [];
        this.searchLoading = false;
        this.showSearchDropdown = false;
        this.cdr.markForCheck();
        return;
      }

      this.searchLoading = true;
      this.showSearchDropdown = true;
      this.dwService
        .getWorkersWithSchema({
          search: trimmedKeyword,
          limit: 200,
          offset: 0,
          groupName: this.groupName,
        })
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: (res) => {
            this.searchResults = res.results || [];
            this.searchLoading = false;
            this.showSearchDropdown = true;
            this.cdr.markForCheck();
          },
          error: () => {
            this.searchResults = [];
            this.searchLoading = false;
            this.showSearchDropdown = true;
            this.cdr.markForCheck();
          },
        });
    });

    // 多维筛选：项目组搜索防抖
    this.filterGroupSearch$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe((kw) => {
      const text = kw.trim();
      if (!text) {
        this.filterGroupOptions = [];
        this.filterGroupSearchLoading = false;
        this.showFilterGroupDropdown = false;
        this.cdr.markForCheck();
        return;
      }
      this.filterGroupSearchLoading = true;
      this.showFilterGroupDropdown = true;
      this.dwService
        .searchGroups(text)
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: (res) => {
            this.filterGroupOptions = (res || []).filter((g) => !this.filterGroups.includes(g.name));
            this.filterGroupSearchLoading = false;
            this.filterGroupActiveIndex = -1;
            this.cdr.markForCheck();
          },
          error: () => {
            this.filterGroupOptions = [];
            this.filterGroupSearchLoading = false;
            this.cdr.markForCheck();
          },
        });
    });

    // 多维筛选：发布者搜索防抖
    this.filterPublisherSearch$.pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$)).subscribe((kw) => {
      const text = kw.trim();
      if (!text) {
        this.filterPublisherOptions = [];
        this.filterPublisherSearchLoading = false;
        this.showFilterPublisherDropdown = false;
        this.cdr.markForCheck();
        return;
      }
      this.filterPublisherSearchLoading = true;
      this.showFilterPublisherDropdown = true;
      this.dwService
        .searchUsers(text)
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: (res) => {
            this.filterPublisherOptions = (res || []).filter((u) => !this.filterPublishers.includes(u.username));
            this.filterPublisherSearchLoading = false;
            this.filterPublisherActiveIndex = -1;
            this.cdr.markForCheck();
          },
          error: () => {
            this.filterPublisherOptions = [];
            this.filterPublisherSearchLoading = false;
            this.cdr.markForCheck();
          },
        });
    });
  }

  init() {
    this.loadCategories();
    this.loadWorkers();
    this.loadRecentWorkers();
  }

  /** 加载最近使用的数字员工 */
  loadRecentWorkers(): void {
    this.recentLoading = true;
    this.dwService
      .getRecentWorkersWithSchema(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (workers) => {
          this.recentWorkers = this.normalizeWorkers(workers);
          this.recentLoading = false;
          this.cdr.markForCheck();
          // 异步解析 workflow steps 成员
          this.resolveWorkflowMembers(this.recentWorkers, (updated) => {
            this.recentWorkers = updated;
            this.cdr.markForCheck();
          });
        },
        error: () => {
          this.recentWorkers = [];
          this.recentLoading = false;
          this.cdr.markForCheck();
        },
      });
  }

  ngOnDestroy(): void {
    this.saveListSnapshot();
    this.cancelAiEvalPending();
    this.clearDetailManualMeasure();
    this.destroy$.next();
    this.destroy$.complete();
    if (this.searchBlurTimer) {
      clearTimeout(this.searchBlurTimer);
      this.searchBlurTimer = null;
    }
    if (this.filterGroupBlurTimer) {
      clearTimeout(this.filterGroupBlurTimer);
      this.filterGroupBlurTimer = null;
    }
    if (this.filterPublisherBlurTimer) {
      clearTimeout(this.filterPublisherBlurTimer);
      this.filterPublisherBlurTimer = null;
    }
    this.tabsResizeObserver?.disconnect();
    if (this.mobileMediaQuery && this.mobileMediaListener) {
      if (typeof this.mobileMediaQuery.removeEventListener === 'function') {
        this.mobileMediaQuery.removeEventListener('change', this.mobileMediaListener);
      } else {
        this.mobileMediaQuery.removeListener(this.mobileMediaListener);
      }
    }
  }

  /** 离开页面时写入筛选/分页快照 */
  private saveListSnapshot(): void {
    this.dwService.saveListSnapshot({
      groupName: this.groupName,
      activeCategoryName: this.activeCategoryName,
      searchText: this.searchText,
      appliedSearchText: this.appliedSearchText,
      showFavoritesOnly: this.showFavoritesOnly,
      showCallableOnly: this.showCallableOnly,
      showInGroupOnly: this.showInGroupOnly,
      showMineOnly: this.showMineOnly,
      showOfficialOnly: this.showOfficialOnly,
      ordering: this.ordering,
      filterGroups: [...this.filterGroups],
      filterPublishers: [...this.filterPublishers],
      filterPublisherDisplayMap: { ...this.filterPublisherDisplayMap },
      filterOnlineStatus: this.filterOnlineStatus,
      filterCallableStatus: this.filterCallableStatus,
      currentPage: this.currentPage,
      recentCollapsed: this.recentCollapsed,
    });
  }

  /** 从快照恢复筛选与分页（不含列表数据） */
  private restoreFromListSnapshot(snapshot: DigitalWorkerListSnapshot): void {
    this.activeCategoryName = snapshot.activeCategoryName;
    this.searchText = snapshot.searchText || '';
    this.appliedSearchText = snapshot.appliedSearchText || '';
    this.showFavoritesOnly = !!snapshot.showFavoritesOnly;
    this.showCallableOnly = !!snapshot.showCallableOnly;
    this.showInGroupOnly = !!snapshot.showInGroupOnly;
    this.showMineOnly = !!snapshot.showMineOnly;
    this.showOfficialOnly = !!snapshot.showOfficialOnly;
    this.ordering = snapshot.ordering || 'default';
    this.filterGroups = [...(snapshot.filterGroups || [])];
    this.filterPublishers = [...(snapshot.filterPublishers || [])];
    this.filterPublisherDisplayMap = { ...(snapshot.filterPublisherDisplayMap || {}) };
    this.filterOnlineStatus = snapshot.filterOnlineStatus ?? null;
    this.filterCallableStatus = snapshot.filterCallableStatus ?? null;
    this.currentPage = snapshot.currentPage > 0 ? snapshot.currentPage : 1;
    this.recentCollapsed = !!snapshot.recentCollapsed;
  }

  /** 切项目组时清空列表筛选，回到默认首页 */
  private resetListFiltersToDefault(): void {
    this.activeCategoryName = null;
    this.searchText = '';
    this.appliedSearchText = '';
    this.showFavoritesOnly = false;
    this.showCallableOnly = false;
    this.showInGroupOnly = false;
    this.showMineOnly = false;
    this.showOfficialOnly = false;
    this.ordering = 'default';
    this.filterGroups = [];
    this.filterPublishers = [];
    this.filterPublisherDisplayMap = {};
    this.filterOnlineStatus = null;
    this.filterCallableStatus = null;
    this.currentPage = 1;
    this.recentCollapsed = false;
    this.filterPanelVisible = false;
  }

  private initMobileDetection(): void {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return;
    this.mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.isMobile = this.mobileMediaQuery.matches;
    this.mobileMediaListener = (e: MediaQueryListEvent) => {
      this.isMobile = e.matches;
      this.cdr.markForCheck();
    };
    if (typeof this.mobileMediaQuery.addEventListener === 'function') {
      this.mobileMediaQuery.addEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.addListener(this.mobileMediaListener);
    }
  }

  ngAfterViewInit(): void {
    this.checkTabsOverflow();
    this.tabsResizeObserver = new ResizeObserver(() => {
      this.checkTabsOverflow();
      this.cdr.markForCheck();
    });
    if (this.tabsContainerEl?.nativeElement) {
      this.tabsResizeObserver.observe(this.tabsContainerEl.nativeElement);
    }

    if (this.workersBodyEl?.nativeElement) {
      const width = this.workersBodyEl.nativeElement.getBoundingClientRect().width;
      this.updatePageSizeFromWidth(width);
    }
  }

  checkTabsOverflow(): void {
    // 不再动态截断，始终可见全部分类tab
    this.visibleCategories = [...this.categories];
    this.overflowCategories = [...this.categories];
    this.cdr.markForCheck();
  }

  /** 从下拉选择分类，点击后滚动到对应 tab */
  onCategoryFromMenu(categoryName: string): void {
    const tabEl = this.findTabByName(categoryName);
    if (tabEl) {
      tabEl.scrollIntoView({ behavior: 'smooth', block: 'nearest', inline: 'center' });
    }
    this.onCategoryChange(categoryName);
  }

  /** 按分类名查找 tab 按钮 DOM */
  private findTabByName(name: string | null): HTMLElement | null {
    if (!this.tabsContainerEl?.nativeElement) return null;
    const tabs = this.tabsContainerEl.nativeElement.querySelectorAll<HTMLElement>('.dw-page__tab');
    if (!name) return tabs[0] ?? null;
    for (let i = 0; i < tabs.length; i++) {
      if (tabs[i].textContent?.includes(name)) return tabs[i];
    }
    return null;
  }

  /** 最近使用拖拽开始 */
  onRecentDragStart(e: MouseEvent): void {
    const el = this.recentScrollEl?.nativeElement;
    if (!el) return;
    // 只记录起始状态，不立即设 recentDragging，避免 pointer-events:none 吃掉 click
    this.recentDragState = { startX: e.clientX, scrollLeft: el.scrollLeft };
  }

  @HostListener('document:mousemove', ['$event'])
  onDocMouseMove(e: MouseEvent): void {
    if (!this.recentDragState) return;
    const dx = e.clientX - this.recentDragState.startX;
    // 移动超过 4px 才判定为拖拽，此时再禁用 pointer-events
    if (!this.recentDragging && Math.abs(dx) > 4) {
      this.recentDragging = true;
      this.cdr.markForCheck();
    }
    if (!this.recentDragging) return;
    e.preventDefault();
    const el = this.recentScrollEl?.nativeElement;
    if (!el) return;
    el.scrollLeft = this.recentDragState.scrollLeft - dx;
  }

  @HostListener('document:mouseup')
  onDocMouseUp(): void {
    if (!this.recentDragState) return;
    this.recentDragging = false;
    this.recentDragState = null;
    this.cdr.markForCheck();
  }

  /** 本周评测分 popover 可见性变化（桌面 hover / 移动端 agnoMobilePopoverToggle 点开都会走到这里）：打开时加载趋势 */
  onWeeklyScorePopoverVisible(visible: boolean, worker: DigitalWorker): void {
    if (visible) {
      this.hoveredWorker = worker;
      this.loadWeeklyScoreTrend(worker);
    }
  }

  private loadWeeklyScoreTrend(worker: DigitalWorker): void {
    this.weeklyScoreTrendLoading = true;
    this.weeklyScoreTrendError = false;
    this.weeklyScoreTrendOptions = null;
    this.weeklyScoreDateRange = '';
    this.cdr.markForCheck();

    this.dwService.getWorkerScoreTrend(worker.id, this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (trend: DwScoreTrend) => {
          this.weeklyScoreTrendOptions = this.buildTrendChartOptions(trend.sequence);
          this.weeklyScoreDateRange = this.formatDateRange(trend.dateRange.start, trend.dateRange.end);
          this.weeklyScoreTrendLoading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.weeklyScoreTrendError = true;
          this.weeklyScoreTrendLoading = false;
          this.cdr.markForCheck();
        },
      });
  }

  private buildTrendChartOptions(sequence: DwScoreTrendItem[]): Record<string, unknown> {
    const xData = sequence.map(s => {
      const d = new Date(s.weekEnd);
      return `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
    });
    const yData = sequence.map(s => s.score);
    const markPoints = sequence
      .filter(s => s.standardAdjusted && s.score != null)
      .map(s => {
        const d = new Date(s.weekEnd);
        const xVal = `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
        return { name: '标准调整', coord: [xVal, s.score], symbol: 'pin', symbolSize: 16, itemStyle: { color: '#faad14' } };
      });

    return {
      grid: { top: 8, right: 8, bottom: 20, left: 36, containLabel: false },
      xAxis: {
        type: 'category',
        data: xData,
        axisLine: { lineStyle: { color: 'rgba(0,0,0,0.10)' } },
        axisTick: { show: false },
        axisLabel: { fontSize: 10, color: 'rgba(0,0,0,0.65)', interval: 4 },
      },
      yAxis: {
        type: 'value',
        min: 0,
        max: 100,
        splitLine: { lineStyle: { color: 'rgba(0,0,0,0.08)' } },
        axisLabel: { fontSize: 10, color: 'rgba(0,0,0,0.65)' },
      },
      series: [
        {
          type: 'line',
          data: yData,
          smooth: true,
          connectNulls: false,
          symbol: 'circle',
          symbolSize: 5,
          lineStyle: { color: '#759ff7', width: 2 },
          itemStyle: { color: '#759ff7' },
          areaStyle: {
            color: {
              type: 'linear', x: 0, y: 0, x2: 0, y2: 1,
              colorStops: [
                { offset: 0, color: 'rgba(117,159,247,0.25)' },
                { offset: 1, color: 'rgba(117,159,247,0.02)' },
              ],
            },
          },
          markPoint: markPoints.length ? { data: markPoints } : undefined,
        },
      ],
      tooltip: {
        trigger: 'axis',
        textStyle: { fontSize: 11 },
        formatter: (params: any[]) => {
          const p = params[0];
          const item = sequence[p?.dataIndex];
          const adj = item?.standardAdjusted ? ' <span style="color:#faad14">⚑ 标准调整</span>' : '';
          if (p?.value == null) return `${p?.axisValue}<br/>暂无数据${adj}`;
          return `${p.axisValue}<br/>得分：<b>${p.value}</b>${adj}`;
        },
      },
    };
  }

  private formatDateRange(start: string, end: string): string {
    const fmt = (iso: string) => {
      const d = new Date(iso);
      return `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')} ${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
    };
    return `${fmt(start)} ~ ${fmt(end)}`;
  }

  /** 初始化时根据容器宽度计算 pageSize = cols × 4 行 */
  private updatePageSizeFromWidth(containerWidth: number): void {
    const CARD_MIN = 300;
    const GAP = 12;
    const PADDING = 32;
    const gridWidth = Math.max(0, containerWidth - PADDING);
    const cols = Math.max(1, Math.floor((gridWidth + GAP) / (CARD_MIN + GAP)));
    const newPageSize = cols * 4;
    if (newPageSize !== this.pageSize) {
      this.pageSize = newPageSize;
    }
  }

  loadCategories(): void {
    this.dwService
      .getCategories()
      .pipe(takeUntil(this.destroy$))
      .subscribe((cats) => {
        this.categories = cats;
        this.cdr.markForCheck();
        setTimeout(() => this.checkTabsOverflow(), 0);
      });
  }

  loadWorkers(): void {
    const offset = (this.currentPage - 1) * this.pageSize;
    const params: Record<string, any> = {
      groupName: this.groupName,
      limit: this.pageSize,
      offset,
    };
    if (this.activeCategoryName) {
      params.category = this.activeCategoryName;
    }
    if (this.appliedSearchText.trim()) {
      params.search = this.appliedSearchText.trim();
    }
    if (this.showFavoritesOnly) {
      params.is_favorited = true;
    }
    if (this.showCallableOnly) {
      params.is_callable = true;
    }
    if (this.showInGroupOnly) {
      params.in_group = this.groupName;
    }
    if (this.ordering !== 'default') {
      params.ordering = this.ordering;
    }
    // 多维筛选：项目组（逗号分隔）
    if (this.filterGroups.length > 0) {
      params.filter_group_names = this.filterGroups.join(',');
    }
    // 多维筛选：发布者用户名（逗号分隔）——「我创建的」会把当前用户并入此筛选
    const mineUsers = this.showMineOnly && this.currentUsername ? [this.currentUsername] : [];
    const mergedPublishers = mineUsers.length > 0 ? Array.from(new Set([...mineUsers, ...this.filterPublishers])) : this.filterPublishers;
    if (mergedPublishers.length > 0) {
      params.filter_users = mergedPublishers.join(',');
    }
    // 官方筛选
    if (this.showOfficialOnly) {
      params.is_official = true;
    }
    // 多维筛选：在线状态
    if (this.filterOnlineStatus !== null) {
      params.is_online = this.filterOnlineStatus;
    }
    // 多维筛选：权限状态（多维面板，与顶部 showCallableOnly 独立）
    if (this.filterCallableStatus !== null) {
      params.is_available = this.filterCallableStatus;
    }
    this.dwService
      .getWorkersWithSchema(params)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.workers = this.normalizeWorkers(res.results);
          this.totalCount = res.count;
          this.cdr.markForCheck();
          // 异步解析 workflow steps 成员（不阻塞当前帧渲染）
          this.resolveWorkflowMembers(this.workers, (updated) => {
            this.workers = updated;
            this.cdr.markForCheck();
          });
          // 深链：匹配目标 Agent 并自动打开详情（仅一次）
          if (this.pendingOpenAgentSlug) {
            const slug = this.pendingOpenAgentSlug;
            const target = this.workers.find((w) => w.name === slug) || this.workers.find((w) => w.displayName === this.appliedSearchText);
            if (target) {
              this.pendingOpenAgentSlug = null;
              this.openDetail(target);
            }
          }
        },
        error: () => {
          this.message.error('获取数字员工列表失败，请稍后重试');
          this.cdr.markForCheck();
        },
      });
  }

  toggleFavoritesOnly(): void {
    this.showFavoritesOnly = !this.showFavoritesOnly;
    this.currentPage = 1;
    this.loadWorkers();
  }

  toggleCallableOnly(): void {
    this.showCallableOnly = !this.showCallableOnly;
    this.currentPage = 1;
    this.loadWorkers();
  }

  toggleInGroupOnly(): void {
    this.showInGroupOnly = !this.showInGroupOnly;
    this.currentPage = 1;
    this.loadWorkers();
  }

  toggleMineOnly(): void {
    if (!this.currentUsername) return;
    this.showMineOnly = !this.showMineOnly;
    this.currentPage = 1;
    this.loadWorkers();
  }

  toggleOfficialOnly(): void {
    this.showOfficialOnly = !this.showOfficialOnly;
    this.currentPage = 1;
    this.loadWorkers();
  }

  setOrdering(order: 'default' | 'hottest' | 'newest'): void {
    if (this.ordering === order) return;
    this.ordering = order;
    this.currentPage = 1;
    this.loadWorkers();
  }

  onCategoryChange(categoryName: string | null): void {
    this.activeCategoryName = categoryName;
    this.currentPage = 1;
    this.hideSearchDropdown();
    this.loadWorkers();
  }

  onSearchInput(value: string): void {
    this.searchText = value;
    this.searchSubject$.next(value);
  }

  onSearchEnter(): void {
    this.applySearch(this.searchText);
  }

  onSearchResultSelect(worker: DigitalWorker): void {
    this.applySearch(worker.displayName || worker.name);
  }

  onSearchFocus(): void {
    if (this.searchBlurTimer) {
      clearTimeout(this.searchBlurTimer);
      this.searchBlurTimer = null;
    }

    if (this.searchText.trim()) {
      this.showSearchDropdown = true;
      return;
    }

    if (this.appliedSearchText) {
      this.searchText = this.appliedSearchText;
      this.searchSubject$.next(this.appliedSearchText);
    }
  }

  onSearchBlur(): void {
    this.searchBlurTimer = setTimeout(() => {
      this.showSearchDropdown = false;
      this.searchBlurTimer = null;
      this.cdr.markForCheck();
    }, 200);
  }

  onSearchClear(): void {
    this.searchText = '';
    this.appliedSearchText = '';
    this.searchResults = [];
    this.searchLoading = false;
    this.showSearchDropdown = false;
    this.currentPage = 1;
    this.loadWorkers();
  }

  applySearch(keyword: string): void {
    const trimmedKeyword = keyword.trim();
    this.searchText = trimmedKeyword;
    this.appliedSearchText = trimmedKeyword;
    this.currentPage = 1;
    this.searchResults = [];
    this.showSearchDropdown = false;
    this.loadWorkers();
  }

  hideSearchDropdown(): void {
    if (this.searchBlurTimer) {
      clearTimeout(this.searchBlurTimer);
      this.searchBlurTimer = null;
    }
    this.showSearchDropdown = false;
    this.cdr.markForCheck();
  }

  onPageChange(page: number): void {
    this.currentPage = page;
    this.loadWorkers();
  }

  toggleFavorite(worker: DigitalWorker, event: Event): void {
    event.stopPropagation();
    this.dwService
      .toggleFavorite(worker.id)
      .pipe(takeUntil(this.destroy$))
      .subscribe((res) => {
        worker.isFavorited = res.isFavorited;
        worker.favoriteCount = res.favoriteCount;
        this.cdr.markForCheck();
      });
  }

  /** 判断某个 worker 是否已被召唤 */
  isWorkerSummoned(worker: DigitalWorker): boolean {
    return this.summonedIds.has(worker.id);
  }

  /** 召唤：跳转对话页 + 填充 @Tag；提示词走输入框上方建议浮层，不自动填入 */
  onSummon(worker: DigitalWorker): void {
    // schema 类型员工：跳转对话页后激活表单模式
    const inputSchema = worker.agentDetail?.inputSchema;
    if (inputSchema && typeof inputSchema === 'object' && Object.keys(inputSchema).length > 0) {
      this.router.navigate(['/']).then(() => {
        requestAnimationFrame(() => {
          this.schemaFormState.activate(
            { id: worker.id, name: worker.name, displayName: worker.displayName, avatar: worker.avatar || '' },
            inputSchema
          );
        });
      });
      return;
    }

    // 普通员工
    const summonedWorker = toSummonedWorker(worker);

    // 先跳转到对话页面，等导航和组件渲染完成后再写入状态和文本
    this.router.navigate(['/']).then(() => {
      requestAnimationFrame(() => {
        // 注册到已召唤状态（需在 inputMessage 设置之前，渲染 chip 时才能识别）
        this.dwState.summon(summonedWorker);

        // 状态驱动：直接从 dwState 构建所有 @Tag 前缀，不再从文本解析
        const allSummoned = this.dwState.snapshot;
        const prefix = allSummoned.map((w) => `@${w.displayName} `).join('');
        this.inputRef.inputMessage = prefix;
      });
    });
  }

  /** 继续对话：跳转到对话页，确保输入框中有已召唤 worker 的 @Tag（不带提示词） */
  onContinueChat(worker: DigitalWorker): void {
    this.router.navigate(['/']).then(() => {
      requestAnimationFrame(() => {
        // 状态驱动：直接从 dwState 构建 @Tag 前缀
        const summoned = this.dwState.snapshot;
        if (summoned.length === 0) return;
        const prefix = summoned.map((w) => `@${w.displayName} `).join('');
        const current = this.inputRef.inputMessage || '';
        this.inputRef.inputMessage = prefix + current;
      });
    });
  }

  /** 打开详情抽屉 */
  openDetail(worker: DigitalWorker): void {
    this.detailManualExpanded = false;
    this.detailManualOverflow = false;
    this.detailWorker = worker;
    this.detailVisible = true;
  }

  toggleDetailManualExpanded(): void {
    this.detailManualExpanded = !this.detailManualExpanded;
  }

  private scheduleMeasureDetailManualOverflow(): void {
    this.clearDetailManualMeasure();
    // 弹窗入场动画期间宽度会变，影响换行行数，延迟再量一次
    this.detailManualMeasureTimer = setTimeout(() => {
      this.detailManualMeasureTimer = null;
      this.measureDetailManualOverflow();
    }, 280);
    requestAnimationFrame(() => this.measureDetailManualOverflow());
  }

  private measureDetailManualOverflow(): void {
    if (this.detailManualExpanded) return;
    const el = this.detailManualEl;
    if (!el) {
      this.detailManualOverflow = false;
      this.cdr.markForCheck();
      return;
    }
    this.detailManualOverflow = el.scrollHeight > el.clientHeight + 1;
    this.cdr.markForCheck();
  }

  private clearDetailManualMeasure(): void {
    if (this.detailManualMeasureTimer) {
      clearTimeout(this.detailManualMeasureTimer);
      this.detailManualMeasureTimer = null;
    }
  }

  /** 打开绑定 Im 机器人：先拉员工详情，unbound 出扫码，其余出绑定信息（failed 可再转扫码） */
  openBindImBot(worker: DigitalWorker, event: Event): void {
    event.stopPropagation();
    if (this.bindImLoadingIds[worker.id]) return;

    this.bindImLoadingIds = { ...this.bindImLoadingIds, [worker.id]: true };
    this.cdr.markForCheck();

    this.dwService
      .getWorkerDetail(worker.id, { groupName: this.groupName })
      .pipe(
        switchMap((detail) => {
          const bound = hydrateBoundRobot(detail);
          const bindStatus = resolveImBindStatus({ ...detail, boundRobot: bound });
          this.patchWorkerBoundRobot(worker.id, bound, bindStatus);
          if (bindStatus === 'unbound' || !bound) {
            return of({ mode: 'qr' as const });
          }
          const hintStatus =
            bindStatus === 'success' ? 'PUBLISHED' : bindStatus === 'failed' ? 'FAILED' : 'ONLINE';
          const fallback = boundRobotToDetail(bound, hintStatus);
          const failReason = bound.failReason || '';
          const robotKey = resolveBoundRobotKey(bound);
          if (!robotKey) {
            return of({
              mode: 'info' as const,
              robot: fallback,
              hintStatus,
              workerId: worker.id,
              failReason,
            });
          }
          return this.imWorker.getRobot(robotKey).pipe(
            map((robot) => ({
              mode: 'info' as const,
              robot,
              hintStatus,
              workerId: worker.id,
              failReason,
            })),
            catchError(() =>
              of({
                mode: 'info' as const,
                robot: fallback,
                hintStatus,
                workerId: worker.id,
                failReason,
              })
            )
          );
        }),
        takeUntil(this.destroy$),
        finalize(() => {
          const next = { ...this.bindImLoadingIds };
          delete next[worker.id];
          this.bindImLoadingIds = next;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (result) => {
          if (result.mode === 'qr') {
            this.openBindImQrModal(worker.id);
            return;
          }
          this.openBindImInfoModal(result.robot, result.hintStatus, result.workerId, result.failReason);
        },
        error: (err) => {
          this.message.error(ImWorkerService.extractErrorMessage(err) || '获取绑定信息失败，请稍后重试');
        },
      });
  }

  /** 把详情里的 bound_robot / status 写回列表卡片，同步按钮文案 */
  private patchWorkerBoundRobot(
    workerId: number,
    boundRobot: DwBoundRobot | null,
    status?: string
  ): void {
    const patchList = (list: DigitalWorker[]): DigitalWorker[] => {
      const idx = list.findIndex((w) => w.id === workerId);
      if (idx < 0) return list;
      const next = [...list];
      next[idx] = this.normalizeWorker({
        ...next[idx],
        boundRobot,
        status: status ?? (boundRobot ? next[idx].status : 'unbound'),
      });
      return next;
    };
    this.workers = patchList(this.workers);
    this.recentWorkers = patchList(this.recentWorkers);
    if (this.detailWorker?.id === workerId) {
      this.detailWorker = this.normalizeWorker({
        ...this.detailWorker,
        boundRobot,
        status: status ?? (boundRobot ? this.detailWorker.status : 'unbound'),
      });
    }
    this.cdr.markForCheck();
  }

  private openBindImQrModal(workerId: number): void {
    const ref = this.modal.create({
      nzContent: BindImBotModalComponent,
      nzData: { workerId, groupName: this.groupName },
      nzTitle: null,
      nzFooter: null,
      nzClosable: false,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 680,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'bind-im-bot-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
      if (!result?.scanned) return;
      this.patchWorkerBoundRobot(workerId, result.boundRobot ?? null, result.status || 'binding');
    });
  }

  private openBindImInfoModal(
    robot: ImRobotDetail,
    hintStatus: string,
    workerId: number,
    failReason?: string
  ): void {
    const ref = this.modal.create({
      nzContent: ImBotBindInfoModalComponent,
      nzData: { robot, hintStatus, failReason },
      nzTitle: null,
      nzFooter: null,
      nzClosable: false,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 560,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'bind-im-bot-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
      if (result?.unbound) {
        this.patchWorkerBoundRobot(workerId, null, 'unbound');
        return;
      }
      if (result?.rescan) {
        this.openBindImQrModal(workerId);
      }
    });
  }

  /** 关闭详情抽屉 */
  closeDetail(): void {
    this.detailVisible = false;
    this.detailManualExpanded = false;
    this.detailManualOverflow = false;
    this.clearDetailManualMeasure();
  }

  /** 复制数字员工 Name 到剪贴板 */
  async copyWorkerName(name: string): Promise<void> {
    const ok = await this.utilsService.copyText(name);
    if (ok) {
      this.message.success('已复制到剪贴板');
    }
  }

  /** 刷新卡片对应数字员工的 agent_detail */
  refreshWorkerDetail(worker: DigitalWorker, event: Event): void {
    event.stopPropagation();
    if (this.refreshDetailLoadingIds[worker.id]) return;
    if (!this.groupName) {
      this.message.error('缺少项目组信息，无法刷新');
      return;
    }

    this.refreshDetailLoadingIds = { ...this.refreshDetailLoadingIds, [worker.id]: true };
    this.cdr.markForCheck();

    this.dwService
      .getAgentDetail(worker.id, this.groupName)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          const next = { ...this.refreshDetailLoadingIds };
          delete next[worker.id];
          this.refreshDetailLoadingIds = next;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (agentDetail) => {
          this.patchWorkerAgentDetail(worker.id, agentDetail);
          this.message.success('刷新成功');
        },
        error: () => {
          this.message.error('刷新失败，请稍后重试');
        },
      });
  }

  /** 把刷新到的 agentDetail 写回列表 / 最近使用 / 详情弹窗 */
  private patchWorkerAgentDetail(
    workerId: number,
    agentDetail: NonNullable<DigitalWorker['agentDetail']>
  ): void {
    const patchList = (list: DigitalWorker[]): DigitalWorker[] => {
      const idx = list.findIndex((w) => w.id === workerId);
      if (idx < 0) return list;
      const next = [...list];
      next[idx] = this.normalizeWorker({
        ...next[idx],
        agentDetail: { ...(next[idx].agentDetail ?? {}), ...agentDetail },
      });
      return next;
    };

    this.workers = patchList(this.workers);
    this.recentWorkers = patchList(this.recentWorkers);
    if (this.detailWorker?.id === workerId) {
      this.detailWorker =
        this.workers.find((w) => w.id === workerId) ??
        this.recentWorkers.find((w) => w.id === workerId) ??
        this.normalizeWorker({
          ...this.detailWorker,
          agentDetail: { ...(this.detailWorker.agentDetail ?? {}), ...agentDetail },
        });
    }

    this.resolveWorkflowMembers(this.workers, (updated) => {
      this.workers = updated;
      if (this.detailWorker?.id === workerId) {
        this.detailWorker = updated.find((w) => w.id === workerId) ?? this.detailWorker;
      }
      this.cdr.markForCheck();
    });
    this.resolveWorkflowMembers(this.recentWorkers, (updated) => {
      this.recentWorkers = updated;
      this.cdr.markForCheck();
    });
    this.cdr.markForCheck();
  }

  /** 复制专家分享链接，其他用户打开后会直接尝试召唤该专家 */
  async copyWorkerShareLink(worker: DigitalWorker, event?: Event): Promise<void> {
    event?.stopPropagation();
    const url = new URL(window.location.origin);
    url.searchParams.set('dw', String(worker.id));

    const ok = await this.utilsService.copyText(url.toString());
    if (ok) {
      this.message.success('分享链接已复制');
    } else {
      this.message.error('复制失败，请稍后重试');
    }
  }

  /** 复制源码地址到剪切板 */
  async copyGitRepo(worker: DigitalWorker, event: Event): Promise<void> {
    event.stopPropagation();
    const repo = worker.gitRepo || '';
    if (!repo) return;
    const ok = await this.utilsService.copyText(repo);
    if (ok) {
      this.message.success('源码地址已复制');
    } else {
      this.message.error('复制失败，请稍后重试');
    }
  }


  /* ══════════════════════════════
     多维筛选面板
     ══════════════════════════════ */

  toggleFilterPanel(): void {
    this.filterPanelVisible = !this.filterPanelVisible;
  }

  closeFilterPanel(): void {
    this.filterPanelVisible = false;
    this.showFilterGroupDropdown = false;
    this.showFilterPublisherDropdown = false;
    this.cdr.markForCheck();
  }

  /** 「应用筛选」按钮：关闭面板 + 触发列表刷新 */
  applyFilter(): void {
    this.filterPanelVisible = false;
    this.showFilterGroupDropdown = false;
    this.showFilterPublisherDropdown = false;
    this.currentPage = 1;
    this.loadWorkers();
  }

  clearAllFilters(): void {
    this.filterGroups = [];
    this.filterPublishers = [];
    this.filterPublisherDisplayMap = {};
    this.filterGroupSearch = '';
    this.filterPublisherSearch = '';
    this.filterOnlineStatus = null;
    this.filterCallableStatus = null;
    this.currentPage = 1;
    this.loadWorkers();
  }

  /** 项目组筛选 —— 输入变化 */
  onFilterGroupInput(value: string): void {
    this.filterGroupSearch = value;
    this.filterGroupSearch$.next(value);
  }

  onFilterGroupFocus(): void {
    if (this.filterGroupBlurTimer) {
      clearTimeout(this.filterGroupBlurTimer);
      this.filterGroupBlurTimer = null;
    }
    if (this.filterGroupSearch.trim()) {
      this.showFilterGroupDropdown = true;
    }
    this.cdr.markForCheck();
  }

  onFilterGroupBlur(): void {
    this.filterGroupBlurTimer = setTimeout(() => {
      this.showFilterGroupDropdown = false;
      this.filterGroupBlurTimer = null;
      this.cdr.markForCheck();
    }, 200);
  }

  onFilterGroupKeydown(event: KeyboardEvent): void {
    const opts = this.filterGroupOptions;
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      if (!this.showFilterGroupDropdown || !opts.length) return;
      this.filterGroupActiveIndex = (this.filterGroupActiveIndex + 1) % opts.length;
      this.cdr.markForCheck();
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      if (!this.showFilterGroupDropdown || !opts.length) return;
      this.filterGroupActiveIndex = (this.filterGroupActiveIndex - 1 + opts.length) % opts.length;
      this.cdr.markForCheck();
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (this.showFilterGroupDropdown && this.filterGroupActiveIndex >= 0 && opts[this.filterGroupActiveIndex]) {
        this.addFilterGroup(opts[this.filterGroupActiveIndex]);
      }
    } else if (event.key === 'Escape') {
      this.showFilterGroupDropdown = false;
      this.filterGroupActiveIndex = -1;
      this.cdr.markForCheck();
    }
  }

  selectFilterGroup(group: ScopeGroupOption): void {
    this.addFilterGroup(group);
  }

  private addFilterGroup(group: ScopeGroupOption): void {
    if (!group.name || this.filterGroups.includes(group.name)) return;
    this.filterGroups = [...this.filterGroups, group.name];
    this.filterGroupSearch = '';
    this.filterGroupOptions = [];
    this.showFilterGroupDropdown = false;
    this.filterGroupActiveIndex = -1;
    this.cdr.markForCheck();
  }

  removeFilterGroup(name: string): void {
    this.filterGroups = this.filterGroups.filter((g) => g !== name);
    this.cdr.markForCheck();
  }

  /** 发布者筛选 —— 输入变化 */
  onFilterPublisherInput(value: string): void {
    this.filterPublisherSearch = value;
    this.filterPublisherSearch$.next(value);
  }

  onFilterPublisherFocus(): void {
    if (this.filterPublisherBlurTimer) {
      clearTimeout(this.filterPublisherBlurTimer);
      this.filterPublisherBlurTimer = null;
    }
    if (this.filterPublisherSearch.trim()) {
      this.showFilterPublisherDropdown = true;
    }
    this.cdr.markForCheck();
  }

  onFilterPublisherBlur(): void {
    this.filterPublisherBlurTimer = setTimeout(() => {
      this.showFilterPublisherDropdown = false;
      this.filterPublisherBlurTimer = null;
      this.cdr.markForCheck();
    }, 200);
  }

  onFilterPublisherKeydown(event: KeyboardEvent): void {
    const opts = this.filterPublisherOptions;
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      if (!this.showFilterPublisherDropdown || !opts.length) return;
      this.filterPublisherActiveIndex = (this.filterPublisherActiveIndex + 1) % opts.length;
      this.cdr.markForCheck();
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      if (!this.showFilterPublisherDropdown || !opts.length) return;
      this.filterPublisherActiveIndex = (this.filterPublisherActiveIndex - 1 + opts.length) % opts.length;
      this.cdr.markForCheck();
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (this.showFilterPublisherDropdown && this.filterPublisherActiveIndex >= 0 && opts[this.filterPublisherActiveIndex]) {
        this.addFilterPublisher(opts[this.filterPublisherActiveIndex]);
      }
    } else if (event.key === 'Escape') {
      this.showFilterPublisherDropdown = false;
      this.filterPublisherActiveIndex = -1;
      this.cdr.markForCheck();
    }
  }

  selectFilterPublisher(user: ScopeUserOption): void {
    this.addFilterPublisher(user);
  }

  private addFilterPublisher(user: ScopeUserOption): void {
    if (!user.username || this.filterPublishers.includes(user.username)) return;
    this.filterPublisherDisplayMap[user.username] = user.lastName || user.firstName || user.username;
    this.filterPublishers = [...this.filterPublishers, user.username];
    this.filterPublisherSearch = '';
    this.filterPublisherOptions = [];
    this.showFilterPublisherDropdown = false;
    this.filterPublisherActiveIndex = -1;
    this.cdr.markForCheck();
  }

  removeFilterPublisher(username: string): void {
    this.filterPublishers = this.filterPublishers.filter((u) => u !== username);
    this.cdr.markForCheck();
  }

  /** 面板外点击关闭 */
  onFilterPanelOutsideClick(event: MouseEvent): void {
    const target = event.target as HTMLElement;
    // 点在面板内或筛选按钮上时不关闭
    if (target.closest('.dw-filter-panel') || target.closest('.dw-page__adv-filter-btn')) return;
    this.filterPanelVisible = false;
    this.cdr.markForCheck();
  }

  /**
   * 根据字符串哈希出一个柔和的 HSL 背景色（用于子 agent 头像）
   * 轻量 O(n)，模板调用频率受控（仅渲染时执行一次），符合规范
   */
  getMemberAvatarColor(name: string): string {
    let hash = 0;
    for (let i = 0; i < name.length; i++) {
      hash = name.charCodeAt(i) + ((hash << 5) - hash);
    }
    const hue = Math.abs(hash) % 360;
    return `hsl(${hue}, 55%, 62%)`;
  }

  /** 根据 agentUrl 判断数字员工类型 */
  getWorkerType(worker: DigitalWorker): 'workflow' | 'team' | null {
    const url = worker.agentUrl || '';
    if (/\/workflows\//.test(url)) return 'workflow';
    if (/\/teams\//.test(url)) return 'team';
    return null;
  }

  /** 取成员名称首字母（大写），非 ASCII 取第一个字符 */
  getMemberInitial(name: string): string {
    if (!name) return '?';
    const first = name.trim().charAt(0);
    return /[a-zA-Z]/.test(first) ? first.toUpperCase() : first;
  }

  /** 获取卡片展示的成员列表，最多展示 MAX 个，超出则显示 +N */
  readonly MEMBER_AVATAR_MAX = 4;
  getMemberDisplayList(worker: DigitalWorker): { list: DwAgentMember[]; extra: number } {
    const members = worker.agentDetail?.members ?? [];
    if (members.length <= this.MEMBER_AVATAR_MAX) {
      return { list: members, extra: 0 };
    }
    return { list: members.slice(0, this.MEMBER_AVATAR_MAX), extra: members.length - this.MEMBER_AVATAR_MAX };
  }

  /* ══════════════════════════════
     分类管理
     ══════════════════════════════ */

  openCategoryModal(): void {
    this.categoryModalVisible = true;
    this.closeCategoryForm();
  }

  closeCategoryModal(): void {
    this.categoryModalVisible = false;
    this.closeCategoryForm();
  }

  /** 打开新增分类表单 */
  openCreateCategoryForm(): void {
    this.categoryFormMode = 'create';
    this.categoryFormData = { id: 0, name: '', isActive: true };
    this.categoryFormVisible = true;
  }

  /** 打开编辑分类表单 */
  openEditCategoryForm(cat: DwCategory): void {
    this.categoryFormMode = 'edit';
    this.categoryFormData = {
      id: cat.id,
      name: cat.name,
      isActive: cat.isActive,
    };
    this.categoryFormVisible = true;
  }

  closeCategoryForm(): void {
    this.categoryFormVisible = false;
    this.categoryFormSaving = false;
  }

  /** 保存分类（新增或编辑） */
  saveCategory(): void {
    const { name, isActive } = this.categoryFormData;
    if (!name.trim()) {
      this.message.warning('分类名称不能为空');
      return;
    }

    this.categoryFormSaving = true;
    const payload = { name: name.trim(), isActive };

    const req$ =
      this.categoryFormMode === 'create'
        ? this.dwService.createCategory(payload)
        : this.dwService.updateCategory(this.categoryFormData.id, payload);

    req$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.message.success(this.categoryFormMode === 'create' ? '分类创建成功' : '分类更新成功');
        this.categoryFormSaving = false;
        this.closeCategoryForm();
        this.loadCategories();
        this.cdr.markForCheck();
      },
      error: () => {
        this.message.error('操作失败，请重试');
        this.categoryFormSaving = false;
        this.cdr.markForCheck();
      },
    });
  }

  /* ══════════════════════════════
     数字员工 CRUD
     ══════════════════════════════ */

  openCreateWorkerModal(): void {
    this.workerFormMode = 'create';
    this.workerModalInitialData = null;
    this.workerModalVisible = true;
  }

  openEditWorkerModal(worker: DigitalWorker): void {
    this.workerFormMode = 'edit';
    this.workerModalInitialData = {
      id: worker.id,
      name: worker.name,
      displayName: worker.displayName,
      description: worker.description || '',
      avatar: worker.avatar || '',
      category: worker.category,
      groupName: worker.groupName || this.userRole.getSelectTeam() || '_demo',
      agentType: worker.workerType === 'skills' ? 'skills' : 'default',
      agentUrl: worker.agentUrl || '',
      skills: (worker.skills ?? []).map((s) => s.skillId).filter(Boolean),
      cli: (worker.cli as 'claudecode' | '') || 'claudecode',
      gitRepo: worker.gitRepo || '',
      samplePrompt: worker.samplePrompt || '',
      manual: worker.manual || '',
      visibility: worker.visibility === 'private' || worker.visibility === 'project' ? 'private' : 'global',
      createdBy: worker.createdBy ?? null,
      authEnabled: worker.authEnabled === true,
      signingKeyId: worker.signingKey ?? null,
      signingKeyName: worker.signingKeyName ?? null,
      _authManageable: worker._authManageable === true,
    };
    this.workerModalVisible = true;
  }

  /** 子组件保存成功后回调，刷新列表 */
  onWorkerSaved(): void {
    this.loadWorkers();
    this.loadCategories();
  }

  /**
   * AI 对话生成评测模板：保存已成功、弹窗已关。
   * 在本页发 start-workflow，等 RunStarted 拿到 session 后再跳转聊天页。
   */
  onAiEvalRequested(workerName: string): void {
    if (!this.evalModuleEnabled) return;
    const name = (workerName || '').trim();
    if (!name) {
      this.message.warning('数字员工 name 为空，无法生成评测规则');
      return;
    }
    if (this.aiEvalSessionCreating) return;

    if (!this.webSocketService.isConnected('chat')) {
      this.message.error('聊天连接未就绪，请稍后重试');
      return;
    }

    const taskDescription = `为数字员工${name}生成评测规则`;
    const displayText = `/${EVAL_RULE_SKILL.skillName} ${taskDescription}`;
    const token = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

    this.cancelAiEvalPending();
    this.aiEvalPendingToken = token;
    this.aiEvalSessionCreating = true;
    this.cdr.markForCheck();

    this.dwState.clear();
    this.inputRef.inputMessage = '';
    // setSessionId(null) 会清空 selectedSkillIds，必须先清 session 再设 skill
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.chatState.update({ activeTab: 'recent' });
    this.chatState.setSelectedSkillIds([EVAL_RULE_SKILL.skillId]);

    this.aiEvalPendingSub = this.agentWsStream.runStarted$
      .pipe(
        filter(() => this.aiEvalPendingToken === token),
        filter((e) => !!e?.sessionId),
        take(1),
        timeout(15000),
        takeUntil(this.destroy$)
      )
      .subscribe({
        next: (e) => {
          this.clearAiEvalLoading();
          this.router.navigate(['/'], {
            queryParams: { session: e.sessionId },
          });
        },
        error: () => {
          this.clearAiEvalLoading();
          this.message.error('创建评测会话超时，请稍后重试');
        },
      });

    this.agentWsStream
      .sendMessage(taskDescription, [], [], displayText)
      .then(() => {
        this.chatState.setSelectedSkillIds([]);
      })
      .catch(() => {
        this.clearAiEvalLoading();
        this.message.error('发送评测请求失败，请稍后重试');
      });
  }

  /** 离开本页或新一轮发起前：取消 pending，超时后也不再跳转 */
  private cancelAiEvalPending(): void {
    this.aiEvalPendingToken = null;
    this.aiEvalPendingSub?.unsubscribe();
    this.aiEvalPendingSub = null;
    if (this.aiEvalSessionCreating) {
      this.aiEvalSessionCreating = false;
      this.cdr.markForCheck();
    }
  }

  private clearAiEvalLoading(): void {
    this.aiEvalPendingToken = null;
    this.aiEvalPendingSub?.unsubscribe();
    this.aiEvalPendingSub = null;
    this.aiEvalSessionCreating = false;
    this.cdr.markForCheck();
  }

  /** 系统管理员或当前组项目管理员（GA）可指定创建者 */
  private syncCreatorAssignPermission(): void {
    this.canAssignCreator =
      this.userRole.isSysAdmin() || this.userRole.getGroupRole(this.groupName) === 'GA';
    if (this.canAssignCreator) {
      this.loadCreatorOptions();
    } else {
      this.creatorOptions = [];
      this.creatorOptionsLoadedForGroup = null;
      this.creatorOptionsLoading = false;
    }
  }

  /** 加载项目成员列表（供「创建者」字段传给子组件使用）；同组去重 */
  loadCreatorOptions(): void {
    const gn = this.groupName;
    if (!gn) return;
    if (this.creatorOptionsLoadedForGroup === gn) return;

    this.creatorOptionsLoadedForGroup = gn;
    this.creatorOptionsLoading = true;
    this.dwService
      .getGroupUsers(gn)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (users) => {
          this.creatorOptions = users || [];
          this.creatorOptionsLoading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.creatorOptions = [];
          this.creatorOptionsLoadedForGroup = null;
          this.creatorOptionsLoading = false;
          this.cdr.markForCheck();
        },
      });
  }

  // ─── trackBy helpers ──────────────────────────────
  trackByWorkerId(_: number, worker: DigitalWorker): number { return worker.id; }
  trackByCategoryId(_: number, cat: DwCategory): number { return cat.id; }
  trackByDetailSkillId(_: number, s: { skillId: string }): string { return s.skillId; }

  // ─── 删除操作 ──────────────────────────────
  deleteWorker(worker: DigitalWorker, event: Event): void {
    event.stopPropagation();
    const name = worker.displayName || worker.name || '该数字员工';
    this.openConfirmModal({
      title: '确认删除？',
      content: `确定删除数字员工「${name}」吗？此操作不可撤销。`,
      okText: '删除',
      danger: true,
    }).then((ok) => {
      if (!ok) return;
      this.dwService.deleteWorker(worker.id, this.groupName).pipe(takeUntil(this.destroy$)).subscribe({
        next: () => {
          this.message.success('删除成功');
          this.loadWorkers();
          this.loadCategories();
        },
        error: () => this.message.error('删除失败，请稍后重试'),
      });
    });
  }

  deleteCategory(cat: DwCategory): void {
    this.openConfirmModal({
      title: '确认删除？',
      content: `确定删除分类「${cat.name}」吗？此操作不可撤销。`,
      okText: '删除',
      danger: true,
    }).then((ok) => {
      if (!ok) return;
      this.dwService.deleteCategory(cat.id).pipe(takeUntil(this.destroy$)).subscribe({
        next: () => {
          this.message.success('删除成功');
          this.loadCategories();
        },
        error: () => this.message.error('删除失败，请稍后重试'),
      });
    });
  }

  /** 打开统一确认弹框，返回是否确认 */
  private openConfirmModal(options: {
    title: string;
    content: string;
    okText?: string;
    danger?: boolean;
  }): Promise<boolean> {
    this.confirmModalTitle = options.title;
    this.confirmModalContent = options.content;
    this.confirmModalOkText = options.okText || '确认';
    this.confirmModalDanger = options.danger ?? false;

    return new Promise((resolve) => {
      this.modal
        .create({
          nzContent: this.confirmModalTpl,
          nzFooter: null,
          nzClosable: true,
          nzCentered: true,
          nzMaskClosable: false,
          nzWidth: 449,
          nzClassName: 'agno-confirm-modal',
        })
        .afterClose.pipe(take(1))
        .subscribe((result) => resolve(result === 'confirm'));
    });
  }

  // ─── 鉴权示例（详情弹窗用） ────────────────────────
  @ViewChild('authExampleTpl') authExampleTpl!: TemplateRef<unknown>;
  @ViewChild('confirmModalTpl', { static: true }) confirmModalTpl!: TemplateRef<unknown>;

  confirmModalTitle = '';
  confirmModalContent = '';
  confirmModalOkText = '确认';
  confirmModalDanger = false;
  private authExampleModalRef: NzModalRef | null = null;
  authExampleCopied = false;
  private authExampleCopiedTimer: ReturnType<typeof setTimeout> | null = null;
  readonly authExampleCode = `from agno.os.config import AuthorizationConfig

# 从环境变量读取 RS256 公钥（PEM 格式），用于验签平台签发的 JWT
# .env 中换行符存为字面量 \\\\n，这里还原为真换行
_vk = os.getenv("JWT_VERIFICATION_KEY", "")
_vk = _vk.replace("\\\\n", "\\n").strip()

# 也支持通过 JWKS 文件提供公钥（与 verification_keys 二选一即可）
_jwks_file = os.getenv("JWT_JWKS_FILE", "")

# 创建 AgentOS，开启 JWT 鉴权
# authorization=True 会自动挂载 JWTMiddleware，无有效 token → 401
# AuthorizationConfig 指定验签公钥和算法
agent_os = AgentOS(
    agents=agents,
    tracing=True,
    authorization=True,
    authorization_config=AuthorizationConfig(
        verification_keys=[_vk] if _vk else None,  # PEM 公钥列表
        jwks_file=_jwks_file or None,               # JWKS 文件路径
        algorithm="RS256",                          # 签名算法
    )
)`;

  async copyAuthPublicKey(publicKey: string | null | undefined): Promise<void> {
    if (!publicKey) return;
    const ok = await this.utilsService.copyText(publicKey);
    if (ok) {
      this.message.success('公钥已复制到剪贴板');
    } else {
      this.message.error('复制失败，请稍后重试');
    }
  }

  downloadAuthJwks(jwks: { keys: JwksKey[] } | null | undefined, workerName?: string): void {
    if (!jwks) return;
    const content = JSON.stringify(jwks, null, 2);
    const blob = new Blob([content], { type: 'application/json' });
    const fileName = `${workerName || 'digital-worker'}-jwks.json`;
    const objectUrl = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = objectUrl;
    anchor.download = fileName;
    document.body.appendChild(anchor);
    anchor.click();
    document.body.removeChild(anchor);
    URL.revokeObjectURL(objectUrl);
  }

  openAuthExampleModal(tpl: TemplateRef<unknown>): void {
    this.authExampleModalRef = this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: true,
      nzWidth: 560,
      nzClassName: 'dw-auth-example-modal',
    });
  }

  async copyAuthExample(): Promise<void> {
    const ok = await this.utilsService.copyText(this.authExampleCode);
    if (ok) {
      this.authExampleCopied = true;
      this.authExampleCopiedTimer = setTimeout(() => {
        this.authExampleCopied = false;
        this.cdr.markForCheck();
      }, 2000);
    }
  }
}
