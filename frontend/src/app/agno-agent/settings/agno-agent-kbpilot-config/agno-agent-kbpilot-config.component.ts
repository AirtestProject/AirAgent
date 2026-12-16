import { AfterViewInit, Component, ElementRef, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { Subject } from 'rxjs';
import { finalize, map, distinctUntilChanged, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import {
  GitPushInfo,
  KbConfig,
  KbDirectory,
  KbDirectoryAdmin,
  KbpilotConfigService,
  UpdateKbConfigPayload,
  UpsertKbDirectoryPayload,
} from '../../../services/settings/kbpilot-config.service';
import { S3BrowserDirTreeItem, S3BrowserService } from '../../../services/core/s3-browser.service';
import { UserSearchItem } from '../../../services/core/user.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { EXTERNAL_URLS, getImProductName, getKbpilotGitSshExample } from '@config/app.config.helpers';

type LoadState = 'idle' | 'loading' | 'success' | 'error';
type ConnectionStatus = 'idle' | 'loading' | 'connected' | 'disconnected' | 'error';
type SourceConnectionStatus = 'idle' | 'connected';

interface RepoForm {
  gitPushRepo: string;
  gitPushBranch: string;
  rootSubPath: string;
}

interface SourceForm {
  bmSyncEnabled: boolean;
  bmDocsetId: string;
  bmEnv: string;
  imSource: boolean;
  kmSource: boolean;
}

interface GitSourceForm {
  gitSourceEnabled: boolean;
  gitRepoUrl: string;
  gitRepoBranch: string;
}

interface ChatInsightForm {
  chatInsightEnabled: boolean;
}

interface BmEnvOption {
  value: string;
  label: string;
}

interface RootSubPathOption {
  /** 完整路径（带末尾 /），写入 rootSubPath */
  value: string;
  /** 显示名（不带 /） */
  label: string;
}

/**
 * 知识库根目录的特殊值，表示 "整个 S3 命名空间作为根"。
 *
 * 命中此值时，目录管理员表不再聚焦于某个具体目录，而是把所有顶级目录平铺为
 * 可独立展开的根行 — 每个顶级目录都能被指定管理员、并按需 drill in 子目录。
 *
 * 后端契约：作为字面字符串 "root/" 写入 / 读取 `rootSubPath` 字段。
 */
const ROOT_MODE_VALUE = 'root/';

interface ReviewForm {
  reviewEnabled: boolean;
}

interface PersonalReviewForm {
  personalReviewEnabled: boolean;
  dailyNotifyTime: string;
}

interface SyncForm {
  syncExecTime: string;
}

interface NotifyImForm {
  notifyImEnabled: boolean;
  notifyImGroupId: string;
}

interface UpdateModeForm {
  updateModeAuto: boolean;
  updateModeManual: boolean;
  /** 自动模式调度周期（前端本地状态，后端字段待确认 — 设计说保存后会创建定时任务） */
  autoCronPeriod: string;
  /** 自动模式调度时间 'HH:mm' */
  autoCronTime: string;
}

interface CronOption {
  value: string;
  label: string;
}

/** 目录管理员表的一行视图（预计算，避免模板内热点方法） */
interface DirAdminRow {
  /** 完整 s3Path（带末尾 / ）*/
  s3Path: string;
  /** 显示名（取最后一段路径，去掉末尾 /） */
  displayName: string;
  /** 当前管理员（克隆，可本地操作不污染原数组） */
  admins: KbDirectoryAdmin[];
  /** 行级保存中（X 删除时短暂置 true，提供视觉反馈） */
  saving: boolean;
  /** 行级最近一次错误（保存失败时内联展示） */
  error: string;
}

/**
 * 目录树节点（前端缓存模型）。
 *
 * 策略：
 * - 根节点（rootSubPath）首屏拉一次；用户点节点 toggle 时按需 lazy load children
 * - 一旦加载过 children 就挂在节点上 — 再次 toggle 只切 `expanded`，不重打 API
 * - 模板渲染：`flattenVisibleDirNodes()` 递归走 `expanded` 路径产出扁平 visible list
 *   （用 dirRows 字段持有，*ngFor track by s3Path 保身份稳定）
 *
 * 继承 DirAdminRow 字段 (`s3Path/displayName/admins/saving/error`)，让既有的
 * admin 编辑/删除流程（写 row.admins / row.saving / row.error）零改动复用。
 */
interface DirTreeNode extends DirAdminRow {
  /** 嵌套深度（0 = 根；用于模板缩进 padding-left） */
  depth: number;
  /** 是否展开（控制 children 是否进入 visible 扁平列表） */
  expanded: boolean;
  /** 子节点；null = 未加载过；[] = 加载过但确实无子目录 */
  children: DirTreeNode[] | null;
  childrenLoading: boolean;
  /** 子节点最近一次加载错误（仅本节点行展示） */
  childrenError: string;
  /**
   * 虚拟节点（不渲染为行）。仅在 "root" 模式下创建一个 depth=-1 的 virtual 根，
   * 让其 children（顶级目录）作为表格首层独立可展开的根行。
   */
  virtual?: boolean;
  /**
   * 是否为前端合成的默认目录行（rootSubPath 为空时自动生成的 {groupName}组qa知识库）。
   * 用于模板中显示说明 tooltip。
   */
  isDefault?: boolean;
}

/** Im 通知群的一行视图（预计算 label 占位，避免模板内热点方法调用） */
interface ImGroupRow {
  /** 后端存的群 ID */
  id: string;
  /** 显示文案：当前 = id（待后端给名称解析接口后用真实群名替代） */
  label: string;
}

/**
 * KBPilot 配置页主组件。
 */
@Component({
  selector: 'app-agno-agent-kbpilot-config',
  templateUrl: './agno-agent-kbpilot-config.component.html',
  styleUrls: ['./agno-agent-kbpilot-config.component.less'],
})
export class AgnoAgentKbpilotConfigComponent implements OnInit, AfterViewInit, OnDestroy {
  readonly kmGuideUrl = EXTERNAL_URLS.km.kbpilotGuide;
  readonly bmDocsetUrl = EXTERNAL_URLS.bm.docsetIdc;
  readonly skillsMyKbSyncUrl = EXTERNAL_URLS.skills.myKbSync;
  /** Git 仓库地址示例（来自配置；开源配置为公共示例，不含内网地址） */
  readonly gitSshPlaceholder = getKbpilotGitSshExample();
  /** 只读展示区的示例占位（带「如：」前缀，预计算避免模板内拼接） */
  readonly gitSshPlaceholderExample = this.gitSshPlaceholder ? `如：${this.gitSshPlaceholder}` : '';
  readonly imName = getImProductName();
  groupName = '';
  loadState: LoadState = 'idle';
  loadError = '';
  config: KbConfig | null = null;

  /** 仓库表单本地草稿（与 config 解耦，方便 dirty 比较 / 局部保存） */
  repoForm: RepoForm = { gitPushRepo: '', gitPushBranch: 'main', rootSubPath: '' };
  /** 仓库连接状态（预计算，避免模板内热点方法调用） */
  repoConnectionStatus: ConnectionStatus = 'idle';
  repoConnectionLabel = '未连接';
  repoDirty = false;

  /** gitPushInfo 中 type=generate 的条目（预计算，防模板热点） */
  gitPushInfoGenerate: GitPushInfo | null = null;
  /** gitPushInfo 中 type=execute 的条目（预计算，防模板热点） */
  gitPushInfoExecute: GitPushInfo | null = null;

  /** 信源配置（知识库）本地草稿 */
  sourceForm: SourceForm = {
    bmSyncEnabled: false,
    bmDocsetId: '',
    bmEnv: '',
    imSource: false,
    kmSource: false,
  };
  /** 信源连接状态：开启 → connected（pill 显示），关闭 → idle（pill 隐藏） */
  sourceConnectionStatus: SourceConnectionStatus = 'idle';
  sourceDirty = false;
  readonly bmEnvOptions: BmEnvOption[] = [
    { value: 'idc', label: 'idc' },
    { value: 'office', label: 'office' },
  ];

  gitSourceForm: GitSourceForm = {
    gitSourceEnabled: false,
    gitRepoUrl: '',
    gitRepoBranch: 'main',
  };
  gitSourceDirty = false;

  /** agent 会话信源（chat-insights skill） */
  chatInsightForm: ChatInsightForm = { chatInsightEnabled: false };
  chatInsightDirty = false;

  reviewForm: ReviewForm = { reviewEnabled: false };
  reviewDirty = false;

  personalReviewForm: PersonalReviewForm = { personalReviewEnabled: false, dailyNotifyTime: '10:00' };
  personalReviewDirty = false;
  personalReviewNotifyTimeObj: Date | null = null;

  syncForm: SyncForm = { syncExecTime: '05:00' };
  syncDirty = false;
  /** nz-time-picker 用的 Date 对象（从 syncExecTime 'HH:mm' 字符串转换） */
  syncExecTimeObj: Date | null = null;

  notifyImForm: NotifyImForm = { notifyImEnabled: false, notifyImGroupId: '' };
  notifyImDirty = false;

  /** 知识库更新方式本地草稿（updateModeAuto / Manual 多选 + 自动模式调度参数） */
  updateModeForm: UpdateModeForm = {
    updateModeAuto: false,
    updateModeManual: false,
    autoCronPeriod: 'daily',
    autoCronTime: '02:00',
  };
  updateModeDirty = false;
  readonly cronPeriodOptions: CronOption[] = [
    { value: 'daily', label: '每天' },
    { value: 'weekly', label: '每周' },
    { value: 'monthly', label: '每月' },
  ];
  /** 调度时间候选项（按整点，0–23 时） */
  readonly cronTimeOptions: CronOption[] = Array.from({ length: 24 }, (_, h) => {
    const hh = String(h).padStart(2, '0');
    return { value: `${hh}:00`, label: `${hh}:00` };
  });
  /**
   * 目录树根（rootSubPath 对应的节点）。null = 未配置 rootSubPath。
   * 整棵树缓存在节点 `children` 上，渲染时由 `dirRows` 持有 flatten 后的可见列表。
   */
  dirRoot: DirTreeNode | null = null;
  /** 可见目录行（dirRoot 树按 expanded 路径 flatten 出的扁平列表，*ngFor 直接用） */
  dirRows: DirTreeNode[] = [];
  dirRowsLoading = false;
  dirRowsError = '';

  /**
   * 子目录行（来自 config.rootSubPathTree）。
   * 与 dirRows 根行并列渲染，展示用例生成/执行知识库等固定子目录的管理员。
   */
  subDirRows: DirAdminRow[] = [];

  // ===== 表单校验错误（保存前校验，字段为空时展示红色小字） =====
  validationErrors: Record<string, string> = {};

  // ===== 全局保存（draft 字段统一 PUT） =====
  savingAll = false;
  /**
   * 是否有任意 draft 字段未保存（聚合 dirty flag）。
   * O(1) 布尔或运算，模板可直接绑（符合「极轻量」例外）。
   */
  get hasDirty(): boolean {
    return (
      this.repoDirty ||
      this.sourceDirty ||
      this.gitSourceDirty ||
      this.chatInsightDirty ||
      this.reviewDirty ||
      this.personalReviewDirty ||
      this.updateModeDirty ||
      this.notifyImDirty ||
      this.syncDirty
    );
  }

  // ===== 知识库根目录 dropdown =====
  /** 根目录候选项（fetch top-level dirs of group's S3 namespace） */
  rootSubPathOptions: RootSubPathOption[] = [];
  rootSubPathOptionsLoading = false;
  rootSubPathOptionsError = '';
  rootSubPathSaving = false;

  /** 特殊 "root" 选项对应的 wire 值，供模板做空态分支判断 */
  readonly rootModeValue = ROOT_MODE_VALUE;

  // ===== 管理员编辑器 modal 状态 =====
  @ViewChild('adminEditorTpl', { static: true }) adminEditorTpl?: TemplateRef<unknown>;
  private adminEditorRef: NzModalRef | null = null;
  /** 编辑中的目录行引用（同时也用于回写） */
  editingRow: DirAdminRow | null = null;
  editorAdmins: KbDirectoryAdmin[] = [];
  editorSelectedUsernames: string[] = [];
  editorSearchKeyword = '';
  editorSaving = false;
  editorError = '';

  // ===== 删除管理员确认弹框状态（agno-confirm-modal 样式） =====
  private removeConfirmRef: NzModalRef | null = null;
  /** 待确认删除的目录 / 管理员（用于模板渲染） */
  removeConfirmRow: DirAdminRow | null = null;
  removeConfirmAdmin: KbDirectoryAdmin | null = null;

  // ===== Im 通知群 =====
  imGroupRows: ImGroupRow[] = [];
  /** 任意 Im 写入（add/remove）进行中 — 同时锁所有 chip 的 X 按钮 */
  imGroupSaving = false;
  imGroupError = '';

  @ViewChild('addImGroupTpl', { static: true }) addImGroupTpl?: TemplateRef<unknown>;
  private addImGroupRef: NzModalRef | null = null;
  addImGroupInput = '';
  addImGroupSubmitting = false;
  addImGroupError = '';

  private removeImConfirmRef: NzModalRef | null = null;
  removeImConfirmId: string | null = null;
  removeImConfirmLabel = '';

  private destroy$ = new Subject<void>();

  // ===== 顶部 stepper：3 步配置导航（数据驱动 + IntersectionObserver 自动切 active） =====
  readonly stepperSections: ReadonlyArray<{ index: number; name: string; desc: string }> = [
    { index: 1, name: '知识来源', desc: '配置数据从哪些地方收集进来' },
    { index: 2, name: '知识审核', desc: '配置入库前需要谁来把关' },
    { index: 3, name: '知识发布', desc: '配置最终的知识库落在哪里' },
  ];
  /** 当前 active 的 section（1/2/3），默认 1（页首） */
  activeSection = 1;
  @ViewChild('section1', { static: false }) private section1Ref?: ElementRef<HTMLElement>;
  @ViewChild('section2', { static: false }) private section2Ref?: ElementRef<HTMLElement>;
  @ViewChild('section3', { static: false }) private section3Ref?: ElementRef<HTMLElement>;
  private sectionObserver: IntersectionObserver | null = null;
  /** AfterViewInit 里挂的 setTimeout 句柄，OnDestroy 时需 clearTimeout 防止悬空回调 */
  private observerTimeoutId: ReturnType<typeof setTimeout> | null = null;

  constructor(
    private kbpilotConfig: KbpilotConfigService,
    private userRole: UserRoleService,
    private s3Browser: S3BrowserService,
    private modal: NzModalService,
    private message: NzMessageService
  ) {}

  ngOnInit(): void {
    this.userRole.selectTeamChange
      .pipe(
        map((g) => (g ?? '').trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName) => {
        this.groupName = groupName;
        this.resetState();
        if (groupName) {
          this.loadConfig();
        }
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    this.sectionObserver?.disconnect();
    this.sectionObserver = null;
    if (this.observerTimeoutId !== null) {
      clearTimeout(this.observerTimeoutId);
      this.observerTimeoutId = null;
    }
  }

  ngAfterViewInit(): void {
    // group 切换或 loadState 变化都可能导致 section ref 出现/消失，启 observer 时用最新 ref
    // 用一次 setTimeout 让初次渲染完成（*ngIf 里挂的元素），再观察
    this.observerTimeoutId = setTimeout(() => {
      this.observerTimeoutId = null;
      this.setupSectionObserver();
    }, 0);
  }

  /**
   * 顶部 stepper：点击节点滚到对应分组。
   * 用 scrollIntoView smooth + scroll-margin-top 偏移避开 sticky bar。
   */
  scrollToSection(index: number): void {
    const refs: Record<number, ElementRef<HTMLElement> | undefined> = {
      1: this.section1Ref,
      2: this.section2Ref,
      3: this.section3Ref,
    };
    const el = refs[index]?.nativeElement;
    if (!el) {
      return;
    }
    el.scrollIntoView({ behavior: 'smooth', block: 'start' });
    // 立即把 active 切到目标 — 避免点击后等 observer 抖动
    this.activeSection = index;
  }

  trackBySectionIndex = (_: number, item: { index: number }): number => item.index;

  /**
   * 启 IntersectionObserver 监听 3 个 section title。
   * 取距离视口顶部 0–35% 区间的 section 作为 active（避免离顶部太远的也被算入）。
   */
  private setupSectionObserver(): void {
    this.sectionObserver?.disconnect();
    const els = [this.section1Ref?.nativeElement, this.section2Ref?.nativeElement, this.section3Ref?.nativeElement].filter(
      (el): el is HTMLElement => !!el
    );
    if (els.length === 0) {
      return;
    }
    // 滚动容器是 .agno-kbpilot-config__content，但 IntersectionObserver 默认 root=viewport 也够用
    // 设 rootMargin 顶部为负、底部为视口的 -65%：保留窗口顶部 ~35% 高度做 "active 区"
    this.sectionObserver = new IntersectionObserver(
      (entries) => {
        // 取最靠近顶部、当前 isIntersecting 的那个；都不在区间则保持原 active 不变
        const visible = entries.filter((e) => e.isIntersecting).sort((a, b) => a.boundingClientRect.top - b.boundingClientRect.top);
        if (visible.length > 0) {
          const id = visible[0].target.id;
          const match = /kbpilot-section-(\d+)/.exec(id);
          if (match) {
            this.activeSection = Number(match[1]);
          }
        }
      },
      {
        // 顶部 0、底部 -65vh（active 带宽 ≈ 35vh，够触达每个 title）
        rootMargin: '0px 0px -65% 0px',
        threshold: 0,
      }
    );
    els.forEach((el) => this.sectionObserver?.observe(el));
  }

  /** 重新加载配置（错误时的重试入口） */
  loadConfig(): void {
    if (!this.groupName) {
      return;
    }
    // 快照当前 groupName — 用户快速切 group 时，老请求的回调可能在新请求之后到达；
    // next/error 里校验 group 是否仍是发起时的那个，否则丢弃响应避免覆盖最新状态。
    const requestedGroup = this.groupName;
    this.loadState = 'loading';
    this.loadError = '';
    this.recomputeConnectionStatus();
    this.kbpilotConfig
      .getConfig(requestedGroup)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (cfg) => {
          if (this.groupName !== requestedGroup) {
            return;
          }
          this.config = cfg;
          this.repoForm = {
            gitPushRepo: cfg?.gitPushRepo ?? '',
            gitPushBranch: cfg?.gitPushBranch || 'main',
            rootSubPath: cfg?.rootSubPath ?? '',
          };
          this.sourceForm = {
            bmSyncEnabled: cfg?.bmSyncEnabled ?? false,
            bmDocsetId: cfg?.bmDocsetId ?? '',
            bmEnv: cfg?.bmEnv || 'idc',
            imSource: cfg?.imSource ?? false,
            kmSource: cfg?.kmSource ?? false,
          };
          this.gitSourceForm = {
            gitSourceEnabled: cfg?.gitSourceEnabled ?? false,
            gitRepoUrl: cfg?.gitRepoUrl ?? '',
            gitRepoBranch: cfg?.gitRepoBranch || 'main',
          };
          this.chatInsightForm = { chatInsightEnabled: cfg?.chatInsightEnabled ?? false };
          this.reviewForm = { reviewEnabled: cfg?.reviewEnabled ?? false };
          this.personalReviewForm = {
            personalReviewEnabled: cfg?.personalReviewEnabled ?? false,
            dailyNotifyTime: cfg?.personalReviewNotifyTime || '10:00',
          };
          this.personalReviewNotifyTimeObj = this.parseTimeStringToDate(this.personalReviewForm.dailyNotifyTime);
          this.updateModeForm = {
            updateModeAuto: cfg?.updateModeAuto ?? false,
            updateModeManual: cfg?.updateModeManual ?? false,
            // TODO: 后端给出调度字段后从 cfg 读取
            autoCronPeriod: 'daily',
            autoCronTime: '02:00',
          };
          this.imGroupRows = this.buildImGroupRows(cfg?.notifyImGroupIds ?? []);
          this.notifyImForm = {
            notifyImEnabled: cfg?.notifyImEnabled ?? false,
            notifyImGroupId: cfg?.notifyImGroupIds?.[0] ?? '',
          };
          this.repoDirty = false;
          this.sourceDirty = false;
          this.gitSourceDirty = false;
          this.chatInsightDirty = false;
          this.reviewDirty = false;
          this.personalReviewDirty = false;
          this.updateModeDirty = false;
          this.notifyImDirty = false;
          this.syncForm = { syncExecTime: cfg?.syncExecTime ?? '05:00' };
          this.syncExecTimeObj = this.parseTimeStringToDate(this.syncForm.syncExecTime);
          this.syncDirty = false;
          this.applyGitPushInfo(cfg);
          this.applySubDirRows(cfg);
          this.loadState = 'success';
          this.recomputeConnectionStatus();
          this.recomputeSourceConnectionStatus();
          // 拿到 config 后并发：(a) 加载根目录候选项；(b) 拉根 children（树形 lazy load 起点）
          this.loadRootSubPathOptions();
          this.loadDirRowsFromTree();
        },
        error: (err) => {
          if (this.groupName !== requestedGroup) {
            return;
          }
          this.loadState = 'error';
          this.loadError = this.formatError(err);
          this.recomputeConnectionStatus();
        },
      });
  }

  onRepoFormChange(): void {
    this.repoDirty = this.isRepoFormDifferent();
    this.recomputeConnectionStatus();
    if (this.repoForm.gitPushRepo?.trim()) delete this.validationErrors['gitPushRepo'];
    if (this.repoForm.gitPushBranch?.trim()) delete this.validationErrors['gitPushBranch'];
  }

  /**
   * 信源主开关切换：开启时强制把 Im/km 设为 true（设计：开启后默认勾选不可取消）；
   * 关闭时不动 Im/km 旧值（不可见，保留以便重新启用还原）。
   */
  onSourceEnabledToggle(): void {
    if (this.loadState !== 'success') {
      return;
    }
    const next = !this.sourceForm.bmSyncEnabled;
    this.sourceForm = {
      ...this.sourceForm,
      bmSyncEnabled: next,
      ...(next ? { imSource: true, kmSource: true } : {}),
    };
    this.onSourceFormChange();
  }

  onSourceFormChange(): void {
    this.sourceDirty = this.isSourceFormDifferent();
    this.recomputeSourceConnectionStatus();
    if (this.sourceForm.bmEnv) delete this.validationErrors['bmEnv'];
    if (this.sourceForm.bmDocsetId?.trim()) delete this.validationErrors['bmDocsetId'];
  }

  onGitSourceEnabledToggle(): void {
    if (this.loadState !== 'success') {
      return;
    }
    this.gitSourceForm = { ...this.gitSourceForm, gitSourceEnabled: !this.gitSourceForm.gitSourceEnabled };
    this.onGitSourceFormChange();
  }

  onGitSourceFormChange(): void {
    this.gitSourceDirty = this.isGitSourceFormDifferent();
    if (this.gitSourceForm.gitRepoUrl?.trim()) delete this.validationErrors['gitRepoUrl'];
    if (this.gitSourceForm.gitRepoBranch?.trim()) delete this.validationErrors['gitRepoBranch'];
  }

  /** agent 会话信源开关切换：纯布尔开关，无展开字段 */
  onChatInsightToggle(): void {
    if (this.loadState !== 'success') {
      return;
    }
    this.chatInsightForm = { chatInsightEnabled: !this.chatInsightForm.chatInsightEnabled };
    this.chatInsightDirty = this.chatInsightForm.chatInsightEnabled !== !!this.config?.chatInsightEnabled;
  }

  // 知识审核配置（reviewEnabled + 目录管理员表 + Im）

  /** 审核主开关切换：UI 局部草稿；后端 PUT 由统一 Save 接入后下发 */
  onReviewEnabledToggle(): void {
    if (this.loadState !== 'success') {
      return;
    }
    this.reviewForm = { reviewEnabled: !this.reviewForm.reviewEnabled };
    this.reviewDirty = this.reviewForm.reviewEnabled !== !!this.config?.reviewEnabled;
  }

  /** 个人知识推送审核开关切换 */
  onPersonalReviewEnabledToggle(): void {
    if (this.loadState !== 'success') {
      return;
    }
    this.personalReviewForm = { ...this.personalReviewForm, personalReviewEnabled: !this.personalReviewForm.personalReviewEnabled };
    this.personalReviewDirty =
      this.personalReviewForm.personalReviewEnabled !== !!this.config?.personalReviewEnabled ||
      this.personalReviewForm.dailyNotifyTime !== (this.config?.personalReviewNotifyTime ?? '');
  }

  /** 个人知识推送审核每日通知时间变更 */
  onPersonalReviewTimeChange(): void {
    if (this.personalReviewNotifyTimeObj) {
      const hh = String(this.personalReviewNotifyTimeObj.getHours()).padStart(2, '0');
      const mm = String(this.personalReviewNotifyTimeObj.getMinutes()).padStart(2, '0');
      this.personalReviewForm = { ...this.personalReviewForm, dailyNotifyTime: `${hh}:${mm}` };
    }
    this.personalReviewDirty =
      this.personalReviewForm.personalReviewEnabled !== !!this.config?.personalReviewEnabled ||
      this.personalReviewForm.dailyNotifyTime !== (this.config?.personalReviewNotifyTime ?? '');
  }

  // 同步周期

  onSyncFormChange(): void {
    // nz-time-picker 返回 Date 对象，转成 'HH:mm' 格式
    if (this.syncExecTimeObj) {
      const hh = String(this.syncExecTimeObj.getHours()).padStart(2, '0');
      const mm = String(this.syncExecTimeObj.getMinutes()).padStart(2, '0');
      this.syncForm.syncExecTime = `${hh}:${mm}`;
    }
    this.syncDirty = this.syncForm.syncExecTime !== (this.config?.syncExecTime ?? '05:00');
  }

  // Im 群通知配置

  onNotifyImToggle(): void {
    if (this.loadState !== 'success') {
      return;
    }
    this.notifyImForm = { ...this.notifyImForm, notifyImEnabled: !this.notifyImForm.notifyImEnabled };
    this.onNotifyImFormChange();
  }

  onNotifyImFormChange(): void {
    if (!this.config) {
      this.notifyImDirty = false;
      return;
    }
    this.notifyImDirty =
      this.notifyImForm.notifyImEnabled !== !!this.config.notifyImEnabled ||
      (this.notifyImForm.notifyImGroupId ?? '') !== (this.config.notifyImGroupIds?.[0] ?? '');
    if (this.notifyImForm.notifyImGroupId?.trim()) delete this.validationErrors['notifyImGroupId'];
  }

  // 知识库更新方式（updateModeAuto / updateModeManual + 自动调度参数）

  /**
   * native checkbox 的 ngModelChange 回调；与 option-card 的 click 不必并行触发，
   * 因为外层 <label> 会让浏览器自己处理点击 → checkbox 切换。
   */
  onUpdateModeAutoChange(): void {
    this.recomputeUpdateModeDirty();
  }

  onUpdateModeManualChange(): void {
    this.recomputeUpdateModeDirty();
  }

  onAutoScheduleChange(): void {
    // 调度字段后端接入待定，先只做 dirty 标记
    this.recomputeUpdateModeDirty();
  }

  private recomputeUpdateModeDirty(): void {
    if (!this.config) {
      this.updateModeDirty = false;
      return;
    }
    this.updateModeDirty =
      this.updateModeForm.updateModeAuto !== !!this.config.updateModeAuto ||
      this.updateModeForm.updateModeManual !== !!this.config.updateModeManual;
    // 调度字段（autoCronPeriod / autoCronTime）后端字段未确定，暂不计入 dirty 比较
  }

  // ----- 管理员编辑器 -----

  /** 打开管理员编辑器 modal（点行尾「+ 添加管理员」） */
  openAdminEditor(row: DirAdminRow): void {
    if (!this.adminEditorTpl) {
      return;
    }
    this.editingRow = row;
    this.editorAdmins = row.admins.map((a) => ({ ...a }));
    this.editorSelectedUsernames = this.editorAdmins.map((admin) => admin.username);
    this.editorSearchKeyword = '';
    this.editorSaving = false;
    this.editorError = '';

    this.adminEditorRef = this.modal.create({
      nzContent: this.adminEditorTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 520,
      nzClassName: 'agno-kbpilot-admin-modal',
    });
  }

  closeAdminEditor(): void {
    this.adminEditorRef?.close();
    this.adminEditorRef = null;
    this.editingRow = null;
  }

  /** 将搜索结果加入编辑器 admins 列表。 */
  addAdminToEditor(user: UserSearchItem): void {
    if (this.editorAdmins.some((a) => a.username === user.username)) {
      return;
    }
    this.editorAdmins = [
      ...this.editorAdmins,
      {
        username: user.username,
        lastName: user.lastName ?? '',
        email: user.email ?? '',
      },
    ];
    this.editorSelectedUsernames = [...this.editorSelectedUsernames, user.username];
  }

  /** 从编辑器内移除（编辑器关闭前的本地操作，未真正提交） */
  removeAdminFromEditor(username: string): void {
    this.editorAdmins = this.editorAdmins.filter((a) => a.username !== username);
    this.editorSelectedUsernames = this.editorSelectedUsernames.filter((selected) => selected !== username);
  }

  /** 保存编辑器内的整套 admins（POST /knowledge/directories upsert） */
  saveAdmins(): void {
    if (!this.editingRow || !this.groupName) {
      return;
    }
    this.editorSaving = true;
    this.editorError = '';
    const row = this.editingRow;
    const payload: UpsertKbDirectoryPayload = {
      s3_path: row.s3Path,
      admins: this.editorAdmins.map((a) => ({
        username: a.username,
        last_name: a.lastName ?? '',
        email: a.email ?? '',
      })),
    };

    this.kbpilotConfig
      .upsertDirectoryAdmins(this.groupName, payload)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.editorSaving = false))
      )
      .subscribe({
        next: (saved) => {
          row.admins = (saved?.admins ?? this.editorAdmins).map((a) => ({ ...a }));
          row.error = '';
          // 同步刷新 config 快照，避免后续 drill / 回到上层时 self 行 admins 反查到旧数据
          if (saved) {
            this.upsertConfigDirectoryAdmins(saved);
          }
          this.message.success('管理员已保存');
          this.closeAdminEditor();
        },
        error: (err) => {
          this.editorError = this.formatError(err);
        },
      });
  }

  // ----- chip 内 X 删除（带全局确认弹框） -----

  /** 点 chip 上的 X：弹全局确认弹框，确认后调用 upsert 整套替换 */
  removeAdminFromRow(row: DirAdminRow, admin: KbDirectoryAdmin, confirmTpl: TemplateRef<unknown>): void {
    if (row.saving) {
      return;
    }
    this.removeConfirmRow = row;
    this.removeConfirmAdmin = admin;
    this.removeConfirmRef = this.modal.create({
      nzContent: confirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.removeConfirmRef.afterClose.pipe(takeUntil(this.destroy$)).subscribe((confirmed: unknown) => {
      const targetRow = this.removeConfirmRow;
      const targetAdmin = this.removeConfirmAdmin;
      this.removeConfirmRow = null;
      this.removeConfirmAdmin = null;
      this.removeConfirmRef = null;
      if (confirmed === true && targetRow && targetAdmin) {
        this.performRemoveAdmin(targetRow, targetAdmin.username);
      }
    });
  }

  confirmRemoveAdmin(): void {
    this.removeConfirmRef?.close(true);
  }

  cancelRemoveAdmin(): void {
    this.removeConfirmRef?.close(false);
  }

  /** 实际执行删除：整套替换 admins（去掉一个） */
  private performRemoveAdmin(row: DirAdminRow, username: string): void {
    if (!this.groupName) {
      return;
    }
    row.saving = true;
    row.error = '';
    const payload: UpsertKbDirectoryPayload = {
      s3_path: row.s3Path,
      admins: row.admins
        .filter((a) => a.username !== username)
        .map((a) => ({
          username: a.username,
          last_name: a.lastName ?? '',
          email: a.email ?? '',
        })),
    };

    this.kbpilotConfig
      .upsertDirectoryAdmins(this.groupName, payload)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (row.saving = false))
      )
      .subscribe({
        next: (saved) => {
          row.admins = (saved?.admins ?? []).map((a) => ({ ...a }));
          if (saved) {
            this.upsertConfigDirectoryAdmins(saved);
          }
          this.message.success('管理员已移除');
        },
        error: (err) => {
          row.error = this.formatError(err);
          this.message.error(`移除失败：${row.error}`);
        },
      });
  }

  // Im 通知群（即时增删 + PUT，与 admin chip 模式一致）

  openAddImGroup(): void {
    if (!this.addImGroupTpl || this.imGroupSaving) {
      return;
    }
    this.addImGroupInput = '';
    this.addImGroupSubmitting = false;
    this.addImGroupError = '';
    this.addImGroupRef = this.modal.create({
      nzContent: this.addImGroupTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 480,
      nzClassName: 'agno-kbpilot-admin-modal',
    });
  }

  closeAddImGroup(): void {
    this.addImGroupRef?.close();
    this.addImGroupRef = null;
  }

  submitAddImGroup(): void {
    const id = (this.addImGroupInput ?? '').trim();
    if (!id || this.addImGroupSubmitting) {
      return;
    }
    if ((this.config?.notifyImGroupIds ?? []).includes(id)) {
      this.addImGroupError = '该群已在通知列表中';
      return;
    }
    this.performAddImGroup(id);
  }

  private performAddImGroup(id: string): void {
    if (!this.groupName) {
      return;
    }
    this.addImGroupSubmitting = true;
    this.addImGroupError = '';
    const newIds = [...(this.config?.notifyImGroupIds ?? []), id];

    this.kbpilotConfig
      .updateConfig(this.groupName, { notifyImGroupIds: newIds })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.addImGroupSubmitting = false))
      )
      .subscribe({
        next: (cfg) => {
          this.config = cfg;
          this.imGroupRows = this.buildImGroupRows(cfg?.notifyImGroupIds ?? []);
          this.message.success('通知群已添加');
          this.closeAddImGroup();
        },
        error: (err) => {
          this.addImGroupError = this.formatError(err);
        },
      });
  }

  /** 点 chip X：弹确认，确认后 PUT 整套替换 */
  removeImGroup(group: ImGroupRow, confirmTpl: TemplateRef<unknown>): void {
    if (this.imGroupSaving) {
      return;
    }
    this.removeImConfirmId = group.id;
    this.removeImConfirmLabel = group.label;
    this.removeImConfirmRef = this.modal.create({
      nzContent: confirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    this.removeImConfirmRef.afterClose.pipe(takeUntil(this.destroy$)).subscribe((confirmed: unknown) => {
      const id = this.removeImConfirmId;
      this.removeImConfirmId = null;
      this.removeImConfirmLabel = '';
      this.removeImConfirmRef = null;
      if (confirmed === true && id) {
        this.performRemoveImGroup(id);
      }
    });
  }

  confirmRemoveImGroup(): void {
    this.removeImConfirmRef?.close(true);
  }

  cancelRemoveImGroup(): void {
    this.removeImConfirmRef?.close(false);
  }

  private performRemoveImGroup(id: string): void {
    if (!this.groupName) {
      return;
    }
    this.imGroupSaving = true;
    this.imGroupError = '';
    const newIds = (this.config?.notifyImGroupIds ?? []).filter((x) => x !== id);

    this.kbpilotConfig
      .updateConfig(this.groupName, { notifyImGroupIds: newIds })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.imGroupSaving = false))
      )
      .subscribe({
        next: (cfg) => {
          this.config = cfg;
          this.imGroupRows = this.buildImGroupRows(cfg?.notifyImGroupIds ?? []);
          this.message.success('已移除通知群');
        },
        error: (err) => {
          this.imGroupError = this.formatError(err);
          this.message.error(`移除失败：${this.imGroupError}`);
        },
      });
  }

  /** 把 ID[] 转成 ImGroupRow[]（label = id 占位，待后端给名称解析） */
  private buildImGroupRows(ids: string[] | null | undefined): ImGroupRow[] {
    if (!ids?.length) {
      return [];
    }
    return ids.map((id) => ({
      id,
      // TODO: 等后端给 Im 群名称解析接口后用真实群名替代
      label: id,
    }));
  }

  // 知识库根目录 dropdown / 目录管理员表（基于 S3 tree API）

  /** 加载根目录候选项（top-level dirs of group's S3 namespace） */
  loadRootSubPathOptions(): void {
    if (!this.groupName) {
      this.rootSubPathOptions = [];
      return;
    }
    this.rootSubPathOptionsLoading = true;
    this.rootSubPathOptionsError = '';
    this.s3Browser
      .getDirTreeWithReview(this.groupName, '', 'group')
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.rootSubPathOptionsLoading = false))
      )
      .subscribe({
        next: (items) => {
          const defaultLabel = `${this.groupName}组qa知识库`;
          const defaultPath = this.normalizeDirPath(defaultLabel);
          const apiOpts: RootSubPathOption[] = (items ?? [])
            .filter((it) => !!it.name)
            .map((it) => ({
              value: this.normalizeDirPath(it.name),
              label: it.name,
            }));
          const current = this.config?.rootSubPath ?? '';
          const currentNorm = current ? this.normalizeDirPath(current) : '';
          // 接口已有、或当前已保存的就是构造 path → 不再插 value='' 的默认项
          const hasExactPath =
            apiOpts.some((o) => o.value === defaultPath) || currentNorm === defaultPath;
          const opts: RootSubPathOption[] = [];
          if (!hasExactPath) {
            opts.push({ value: '', label: defaultLabel });
          }
          opts.push(...apiOpts);
          if (current && !opts.some((o) => o.value === current || o.value === currentNorm)) {
            const lastSeg = current.replace(/\/+$/, '').split('/').pop() || current;
            const insertAt = opts[0]?.value === '' ? 1 : 0;
            opts.splice(insertAt, 0, { value: current, label: lastSeg });
          }
          this.rootSubPathOptions = opts;
          if (hasExactPath && !(this.repoForm.rootSubPath ?? '').trim()) {
            this.repoForm = { ...this.repoForm, rootSubPath: defaultPath };
          }
        },
        error: (err) => {
          this.rootSubPathOptionsError = this.formatError(err);
          this.rootSubPathOptions = [];
        },
      });
  }

  /**
   * 知识库根目录下拉变化 → 立即 PUT config（auto-save 模式）。
   *
   * 与 gitPushRepo / gitPushBranch 的「draft 待统一保存」模式刻意不同：
   * 这是个离散选择（user picks an option），并且影响下方目录管理员表的数据源，
   * 立即落地后才能让目录管理员表立刻反映新根。
   */
  onRootSubPathChange(newValue: string): void {
    if (this.loadState !== 'success' || this.rootSubPathSaving) {
      return;
    }
    const constructedPath = this.normalizeDirPath(`${this.groupName}组qa知识库`);
    const selected = (newValue ?? '').trim();
    // 默认构造项 value 仍为 ''；PUT 时传构造 path/
    const next = selected || constructedPath;
    const current = this.config?.rootSubPath ?? '';
    if (next === current) {
      return;
    }
    this.rootSubPathSaving = true;
    this.kbpilotConfig
      .updateConfig(this.groupName, { rootSubPath: next })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.rootSubPathSaving = false))
      )
      .subscribe({
        next: (cfg) => {
          this.config = cfg;
          const saved = cfg?.rootSubPath ?? '';
          const keepConstructedOpt = this.rootSubPathOptions.some((o) => o.value === '');
          this.repoForm = {
            ...this.repoForm,
            rootSubPath: saved === constructedPath && keepConstructedOpt ? '' : saved,
          };
          this.message.success('知识库根目录已更新');
          // rootSubPath 变了 → 丢弃旧树缓存，重拉根 children
          this.dirRoot = null;
          this.loadDirRowsFromTree();
        },
        error: (err) => {
          // 回滚 UI 选中态
          this.repoForm = { ...this.repoForm, rootSubPath: current };
          this.message.error(`保存失败：${this.formatError(err)}`);
        },
      });
  }

  /**
   * 拉「根节点」的 children（rootSubPath 一层）。重试入口；用户切 group / rootSubPath 时调。
   * 根节点自身默认展开，子目录默认折叠 — 用户点击行才 lazy load 该子目录的 children。
   *
   * 特殊：rootSubPath === 'root' 走 `loadDirRowsRootMode`，把所有顶级目录平铺为根行。
   */
  loadDirRowsFromTree(): void {
    if (!this.groupName || !this.config) {
      this.dirRoot = null;
      this.dirRows = [];
      return;
    }
    const raw = this.config.rootSubPath ?? '';
    if (this.isRootMode(raw)) {
      this.loadDirRowsRootMode();
      return;
    }
    const rootNoTrail = raw.replace(/\/+$/, '');
    if (!rootNoTrail) {
      // rootSubPath 为空时，合成默认目录行（{groupName}组qa知识库，s3Path = ''）
      this.buildDefaultDirRow();
      return;
    }
    const lastSeg = rootNoTrail.split('/').pop() || rootNoTrail;
    // 优先复用已存在的根节点（保持其 admins / 已加载的 subtree 不丢），
    // 仅当 s3Path 与新 rootSubPath 不一致 / 是 virtual 时才整体重建
    let root = this.dirRoot;
    if (!root || root.virtual || (root.s3Path ?? '').replace(/\/+$/, '') !== rootNoTrail) {
      root = this.makeDirNode(rootNoTrail + '/', lastSeg, /*depth*/ 0);
      // 根节点默认展开（让用户一进来就能看到第一层子目录）
      root.expanded = true;
      this.dirRoot = root;
    }
    // 同步根节点的 admins 快照（来自 config.directoryAdmins lookup）
    this.syncNodeAdminsFromConfig(root);
    // 根节点自身即为展示行，立即渲染，不等 children API 返回
    this.recomputeDirRows();

    // 仍然拉 children 数据（接口不变），供后续需要时使用
    this.dirRowsLoading = true;
    this.dirRowsError = '';
    root.childrenError = '';
    this.s3Browser
      .getDirTreeWithReview(this.groupName, rootNoTrail, 'group')
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.dirRowsLoading = false))
      )
      .subscribe({
        next: (items) => {
          root!.children = this.makeChildNodes(items, root!);
        },
        error: (err) => {
          this.dirRowsError = this.formatError(err);
        },
      });
  }

  /**
   * "root" 模式：构造 depth=-1 的 virtual 根（不渲染为行），其 children 即所有顶级目录。
   * - virtual 根恒视为 "展开"（recomputeDirRows 总会下钻其 children）
   * - 顶级目录自身仍是折叠态 — 用户点击行才 lazy load 该目录下的子目录
   * - admin 写入沿用 row.s3Path，无需特判（顶级目录的 s3Path 形如 'foo/'）
   */
  private loadDirRowsRootMode(): void {
    if (!this.groupName) {
      return;
    }
    let root = this.dirRoot;
    if (!root || !root.virtual) {
      root = this.makeDirNode('', '', /*depth*/ -1);
      root.virtual = true;
      root.expanded = true; // 虚拟根永远 "展开"，children 直接作为首层渲染
      this.dirRoot = root;
    }

    this.dirRowsLoading = true;
    this.dirRowsError = '';
    root.childrenError = '';
    this.s3Browser
      .getDirTreeWithReview(this.groupName, '', 'group')
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.dirRowsLoading = false))
      )
      .subscribe({
        next: (items) => {
          root!.children = this.makeChildNodes(items, root!);
          this.recomputeDirRows();
        },
        error: (err) => {
          this.dirRowsError = this.formatError(err);
          this.recomputeDirRows();
        },
      });
  }

  /** rootSubPath 是否处于特殊 "root" 模式（取所有顶级目录） */
  private isRootMode(value: string | null | undefined): boolean {
    return (value ?? '') === ROOT_MODE_VALUE;
  }

  /**
   * rootSubPath 为空时，合成一个默认目录行：`{groupName}组qa知识库`。
   *
   * s3Path 使用真实目录路径（`{groupName}组qa知识库/`），后端可正常识别。
   * admins 通过调 tree 接口获取（找到同名目录则取其 admins，否则为空）。
   */
  private buildDefaultDirRow(): void {
    const dirName = `${this.groupName}组qa知识库`;
    const s3Path = `${dirName}/`;
    let root = this.dirRoot;
    // 复用已有同路径节点，否则新建
    if (!root || root.virtual || root.s3Path !== s3Path) {
      root = this.makeDirNode(s3Path, dirName, 0);
      root.isDefault = true;
      this.dirRoot = root;
    } else {
      root.isDefault = true;
    }
    this.recomputeDirRows();

    // 防重入：上一次请求还在飞就不再重发
    if (this.dirRowsLoading) {
      return;
    }

    // 通过 tree 接口加载 admins（group 根目录下查找同名目录）
    this.dirRowsLoading = true;
    this.dirRowsError = '';
    this.s3Browser
      .getDirTreeWithReview(this.groupName, '', 'group')
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.dirRowsLoading = false))
      )
      .subscribe({
        next: (items) => {
          // 用 this.dirRoot 取最新节点，避免闭包引用已被替换的旧节点
          const current = this.dirRoot;
          if (!current || current.s3Path !== s3Path) {
            return;
          }
          const match = (items ?? []).find((it) => it.name === dirName);
          current.admins = (match?.admins ?? []).map((a) => ({
            username: a.username ?? '',
            lastName: a.lastName ?? '',
            email: a.email ?? '',
          }));
          this.recomputeDirRows();
        },
        error: (err) => {
          this.dirRowsError = this.formatError(err);
        },
      });
  }

  /**
   * 行点击：toggle 节点展开 / 折叠。
   * - 折叠：仅切 flag，children 缓存留在内存
   * - 展开：若 children 未加载（null）则触发 lazy load；已加载则直接展开
   */
  toggleDirNode(node: DirTreeNode): void {
    if (node.saving || node.childrenLoading) {
      return;
    }
    if (node.expanded) {
      node.expanded = false;
      this.recomputeDirRows();
      return;
    }
    node.expanded = true;
    if (node.children === null) {
      this.loadChildrenForNode(node);
    } else {
      this.recomputeDirRows();
    }
  }

  /** 重试某节点的 children 加载（行内 childrenError 旁的「重试」按钮） */
  retryLoadChildren(node: DirTreeNode): void {
    if (!node.childrenLoading) {
      this.loadChildrenForNode(node);
    }
  }

  /**
   * 为某节点 lazy load children，并写入节点。
   * 失败时 children 保持原值（null 仍为 null，不强制变 []），允许用户再次点击重试。
   */
  private loadChildrenForNode(node: DirTreeNode): void {
    if (!this.groupName) {
      return;
    }
    const noTrail = (node.s3Path ?? '').replace(/\/+$/, '');
    if (!noTrail) {
      return;
    }
    node.childrenLoading = true;
    node.childrenError = '';
    this.recomputeDirRows();
    this.s3Browser
      .getDirTreeWithReview(this.groupName, noTrail, 'group')
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          node.childrenLoading = false;
          this.recomputeDirRows();
        })
      )
      .subscribe({
        next: (items) => {
          node.children = this.makeChildNodes(items, node);
        },
        error: (err) => {
          node.childrenError = this.formatError(err);
        },
      });
  }

  /** 把 tree API 响应包成 DirTreeNode（depth = parent.depth + 1） */
  private makeChildNodes(items: S3BrowserDirTreeItem[], parent: DirTreeNode): DirTreeNode[] {
    const parentNoTrail = (parent.s3Path ?? '').replace(/\/+$/, '');
    // virtual 根（s3Path = ''）的 children 是顶级目录，无父前缀；其他场景按 'parent/' 拼接
    const prefix = parentNoTrail ? parentNoTrail + '/' : '';
    return (items ?? []).map((item) => {
      const node = this.makeDirNode(prefix + item.name + '/', item.name, parent.depth + 1);
      node.admins = (item.admins ?? []).map((a) => ({
        username: a.username ?? '',
        lastName: a.lastName ?? '',
        email: a.email ?? '',
      }));
      return node;
    });
  }

  /** 工厂：创建一个折叠态、未加载 children 的节点 */
  private makeDirNode(s3PathWithTrail: string, displayName: string, depth: number): DirTreeNode {
    return {
      s3Path: s3PathWithTrail,
      displayName,
      admins: [],
      saving: false,
      error: '',
      depth,
      expanded: false,
      children: null,
      childrenLoading: false,
      childrenError: '',
    };
  }

  /**
   * 把节点 admins 与 `config.directoryAdmins` 快照对齐。
   *
   * `config.directoryAdmins` 的语义是「`config.rootSubPath` 这一个目录自己的管理员」
   * （扁平 admin 数组，不是 {s3Path, admins} 配对列表）—— 因此该函数只应在「根节点」
   * 上调用，且仅当根节点的 s3Path 与 `config.rootSubPath` 对齐时才有效。
   *
   * 子节点的 admins 不走此通道，由 tree API inline 在 children 里返回。
   */
  private syncNodeAdminsFromConfig(node: DirTreeNode): void {
    node.admins = this.lookupAdminsByPath(node.s3Path ?? '');
  }

  /**
   * 从 config.directoryAdmins map 中按路径查找管理员列表。
   *
   * HttpClientService 会对响应 object key 执行 lodash.camelCase，导致路径 key 被变形
   * （末尾 `/` 被吃掉，`/` 分隔的路径段会被驼峰合并）。
   * 因此不能直接用路径字符串做 key 查找，改为 normalize（去掉所有非字母/数字/中文字符后
   * 转小写）后遍历 entries 模糊匹配，既能找到变形 key，又对未变形的原始 key 兼容。
   */
  private lookupAdminsByPath(s3Path: string): KbDirectoryAdmin[] {
    const map = this.config?.directoryAdmins;
    if (!map) return [];
    const norm = (s: string): string => s.replace(/[^a-zA-Z0-9\u4e00-\u9fa5]/g, '').toLowerCase();
    const target = norm(s3Path);
    if (!target) return [];
    for (const [k, v] of Object.entries(map)) {
      if (norm(k) === target) {
        return (Array.isArray(v) ? v : []).map((a) => ({
          username: (a as KbDirectoryAdmin).username ?? '',
          lastName: (a as KbDirectoryAdmin).lastName ?? '',
          email: (a as KbDirectoryAdmin).email ?? '',
        }));
      }
    }
    return [];
  }

  /**
   * 把 dirRoot flatten 成可见行列表（单层模式）。
   *
   * - 普通根节点：根节点自身作为唯一一行展示（即选中的那个目录本身）
   * - virtual 根（root 模式）：children 直接作为展示行（每个顶级目录一行）
   */
  private recomputeDirRows(): void {
    if (!this.dirRoot) {
      this.dirRows = [];
      return;
    }
    if (this.dirRoot.virtual) {
      this.dirRows = this.dirRoot.children ? [...this.dirRoot.children] : [];
    } else {
      this.dirRows = [this.dirRoot];
    }
  }

  /** *ngFor track by — 按 s3Path 锁身份，折叠/展开后 DOM 复用，不重建 */
  trackDirRow = (_: number, row: DirTreeNode): string => row.s3Path;

  /**
   * upsert 完一条目录管理员后，按需把根目录的 admins 同步到 `config.directoryAdmins`。
   *
   * 仅当 `saved.s3Path` 命中 `config.rootSubPath` 时才回写 —— `config.directoryAdmins`
   * 的语义就是「根目录自己的管理员」，不持有任何子目录的 admins。子目录写入这里 no-op，
   * 行级 `node.admins` 已在调用方更新；下次进入该子目录还是从 tree 接口拿最新值。
   */
  private upsertConfigDirectoryAdmins(saved: KbDirectory): void {
    if (!this.config) return;
    const admins = (saved.admins ?? []).map((a) => ({
      username: a.username ?? '',
      lastName: a.lastName ?? '',
      email: a.email ?? '',
    }));
    // 找到 map 中对应的（可能已变形的）key，原地替换；找不到则用 s3Path 写入新 key
    const prevMap = this.config.directoryAdmins ?? {};
    const norm = (s: string): string => s.replace(/[^a-zA-Z0-9\u4e00-\u9fa5]/g, '').toLowerCase();
    const target = norm(saved.s3Path ?? '');
    const existingKey = Object.keys(prevMap).find((k) => norm(k) === target) ?? saved.s3Path ?? '';
    this.config = { ...this.config, directoryAdmins: { ...prevMap, [existingKey]: admins } };
    // 同步更新 subDirRows 中命中的行
    this.applySubDirRowAdmins(saved.s3Path ?? '', admins);
  }

  /** 把 'foo' 规范成 'foo/'（dirpath 末尾必须 /） */
  private normalizeDirPath(name: string): string {
    return name.endsWith('/') ? name : name + '/';
  }

  // 全局保存：把所有 dirty draft 字段聚合为单次 PUT /knowledge/config
  // （rootSubPath / admins / Im 群仍走各自的 auto-save，不在此处理）

  saveAllDirty(): void {
    if (!this.groupName || !this.hasDirty || this.savingAll) {
      return;
    }
    if (!this.validateBeforeSave()) {
      this.message.error('请填写所有必填项后再保存');
      return;
    }
    const payload: UpdateKbConfigPayload = {};
    if (this.repoDirty) {
      payload.gitPushRepo = this.repoForm.gitPushRepo;
      payload.gitPushBranch = this.repoForm.gitPushBranch;
    }
    if (this.sourceDirty) {
      payload.bmSyncEnabled = this.sourceForm.bmSyncEnabled;
      payload.bmDocsetId = this.sourceForm.bmDocsetId;
      payload.bmEnv = this.sourceForm.bmEnv;
      payload.imSource = this.sourceForm.imSource;
      payload.kmSource = this.sourceForm.kmSource;
    }
    if (this.gitSourceDirty) {
      payload.gitSourceEnabled = this.gitSourceForm.gitSourceEnabled;
      payload.gitRepoUrl = this.gitSourceForm.gitRepoUrl;
      payload.gitRepoBranch = this.gitSourceForm.gitRepoBranch;
      payload.gitPaths = '*.md';
    }
    if (this.chatInsightDirty) {
      payload.chatInsightEnabled = this.chatInsightForm.chatInsightEnabled;
    }
    if (this.reviewDirty) {
      payload.reviewEnabled = this.reviewForm.reviewEnabled;
    }
    if (this.personalReviewDirty) {
      payload.personalReviewEnabled = this.personalReviewForm.personalReviewEnabled;
      payload.personalReviewNotifyTime = this.personalReviewForm.dailyNotifyTime;
    }
    if (this.updateModeDirty) {
      payload.updateModeAuto = this.updateModeForm.updateModeAuto;
      payload.updateModeManual = this.updateModeForm.updateModeManual;
      // autoCronPeriod / autoCronTime 后端字段未定，暂不上送
    }
    if (this.notifyImDirty) {
      payload.notifyImEnabled = this.notifyImForm.notifyImEnabled;
      // 本地单输入 → 后端数组（过滤空串）
      payload.notifyImGroupIds = this.notifyImForm.notifyImGroupId ? [this.notifyImForm.notifyImGroupId] : [];
    }
    if (this.syncDirty) {
      payload.syncExecTime = this.syncForm.syncExecTime;
      payload.syncFrequencyType = 'daily';
      payload.syncWeekdays = [1, 2, 3, 4, 5, 6, 7];
    }

    this.savingAll = true;
    this.kbpilotConfig
      .updateConfig(this.groupName, payload)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => (this.savingAll = false))
      )
      .subscribe({
        next: (cfg) => {
          this.config = cfg;
          // 用最新 config 回写所有 form 并清 dirty flags
          this.applyConfigToForms(cfg);
          this.message.success('配置已保存');
        },
        error: (err) => {
          this.message.error(`保存失败：${this.formatError(err)}`);
        },
      });
  }

  discardAllDirty(): void {
    if (!this.config || !this.hasDirty || this.savingAll) {
      return;
    }
    this.applyConfigToForms(this.config);
    this.validationErrors = {};
    this.message.info('已放弃修改');
  }

  /**
   * 保存前校验：返回 true 表示通过；false 时 validationErrors 已填充错误信息。
   */
  private validateBeforeSave(): boolean {
    const errors: Record<string, string> = {};

    if (this.sourceForm.bmSyncEnabled) {
      if (!this.sourceForm.bmEnv) errors['bmEnv'] = '请选择环境';
      if (!this.sourceForm.bmDocsetId?.trim()) errors['bmDocsetId'] = '请填写 docset_id';
    }

    if (this.gitSourceForm.gitSourceEnabled) {
      if (!this.gitSourceForm.gitRepoUrl?.trim()) errors['gitRepoUrl'] = '请填写仓库地址';
      if (!this.gitSourceForm.gitRepoBranch?.trim()) errors['gitRepoBranch'] = '请填写分支';
    }

    if (this.notifyImForm.notifyImEnabled) {
      if (!this.notifyImForm.notifyImGroupId?.trim()) errors['notifyImGroupId'] = `请填写 ${this.imName} 群号`;
    }

    this.validationErrors = errors;
    return Object.keys(errors).length === 0;
  }

  /**
   * 将 config 写回 4 个 form 段并清 dirty flag。
   * 用于 saveAllDirty 成功 / discardAllDirty 重置；不动 rootSubPath（auto-save 字段）
   * 也不重拉 dir tree（save 不会改 root 与 admins 数据）。
   */
  private applyConfigToForms(cfg: KbConfig): void {
    this.repoForm = {
      gitPushRepo: cfg.gitPushRepo ?? '',
      gitPushBranch: cfg.gitPushBranch || 'main',
      rootSubPath: cfg.rootSubPath ?? '',
    };
    this.repoDirty = false;
    this.sourceForm = {
      bmSyncEnabled: !!cfg.bmSyncEnabled,
      bmDocsetId: cfg.bmDocsetId ?? '',
      bmEnv: cfg.bmEnv || 'idc',
      imSource: !!cfg.imSource,
      kmSource: !!cfg.kmSource,
    };
    this.sourceDirty = false;
    this.gitSourceForm = {
      gitSourceEnabled: !!cfg.gitSourceEnabled,
      gitRepoUrl: cfg.gitRepoUrl ?? '',
      gitRepoBranch: cfg.gitRepoBranch || 'main',
    };
    this.gitSourceDirty = false;
    this.chatInsightForm = { chatInsightEnabled: !!cfg.chatInsightEnabled };
    this.chatInsightDirty = false;
    this.reviewForm = { reviewEnabled: !!cfg.reviewEnabled };
    this.reviewDirty = false;
    this.personalReviewForm = {
      personalReviewEnabled: !!cfg.personalReviewEnabled,
      dailyNotifyTime: cfg.personalReviewNotifyTime || '10:00',
    };
    this.personalReviewNotifyTimeObj = this.parseTimeStringToDate(this.personalReviewForm.dailyNotifyTime);
    this.personalReviewDirty = false;
    this.updateModeForm = {
      ...this.updateModeForm,
      updateModeAuto: !!cfg.updateModeAuto,
      updateModeManual: !!cfg.updateModeManual,
    };
    this.updateModeDirty = false;
    this.notifyImForm = {
      notifyImEnabled: !!cfg.notifyImEnabled,
      notifyImGroupId: cfg.notifyImGroupIds?.[0] ?? '',
    };
    this.notifyImDirty = false;
    // Im 群行视图：以 cfg 为准重建（应对后端规范化/去重，或与并行 chip auto-save 同步）
    this.imGroupRows = this.buildImGroupRows(cfg.notifyImGroupIds ?? []);
    this.syncForm = { syncExecTime: cfg.syncExecTime ?? '05:00' };
    this.syncExecTimeObj = this.parseTimeStringToDate(this.syncForm.syncExecTime);
    this.syncDirty = false;
    this.applyGitPushInfo(cfg);
    this.applySubDirRows(cfg);
    this.recomputeConnectionStatus();
    this.recomputeSourceConnectionStatus();
  }

  // 私有 helpers

  /** 从 cfg.gitPushInfo 数组中提取 generate / execute 条目并预计算到属性上 */
  private applyGitPushInfo(cfg: KbConfig | null): void {
    const list = cfg?.gitPushInfo ?? [];
    this.gitPushInfoGenerate = list.find((i) => i.type === 'generate') ?? null;
    this.gitPushInfoExecute = list.find((i) => i.type === 'execute') ?? null;
  }

  /**
   * 从 cfg.rootSubPathTree 生成 subDirRows，并从 directoryAdmins map 中填充 admins。
   * rootSubPathTree 中每条路径对应一个子目录行（用例生成/执行知识库等）。
   */
  private applySubDirRows(cfg: KbConfig | null): void {
    const tree = cfg?.rootSubPathTree ?? [];
    this.subDirRows = tree.map((path) => {
      const parts = path.replace(/\/$/, '').split('/');
      const displayName = parts[parts.length - 1] ?? path;
      const admins = this.lookupAdminsByPath(path);
      return {
        s3Path: path.endsWith('/') ? path : path + '/',
        displayName,
        admins,
        saving: false,
        error: '',
      };
    });
  }

  /** 保存某子目录管理员后，定点更新 subDirRows 中命中的行 */
  private applySubDirRowAdmins(s3Path: string, admins: KbDirectoryAdmin[]): void {
    const norm = (s: string): string => s.replace(/[^a-zA-Z0-9\u4e00-\u9fa5]/g, '').toLowerCase();
    const target = norm(s3Path);
    const idx = this.subDirRows.findIndex((r) => norm(r.s3Path) === target);
    if (idx === -1) return;
    this.subDirRows = this.subDirRows.map((r, i) => (i === idx ? { ...r, admins: [...admins] } : r));
  }

  /** 将 'HH:mm' 格式的字符串转换为 Date 对象，用于 nz-time-picker */
  private parseTimeStringToDate(timeStr: string): Date {
    const [hh, mm] = timeStr.split(':');
    const date = new Date();
    date.setHours(parseInt(hh, 10), parseInt(mm, 10), 0, 0);
    return date;
  }

  private resetState(): void {
    this.config = null;
    this.repoForm = { gitPushRepo: '', gitPushBranch: 'main', rootSubPath: '' };
    this.repoDirty = false;
    this.sourceForm = {
      bmSyncEnabled: false,
      bmDocsetId: '',
      bmEnv: '',
      imSource: false,
      kmSource: false,
    };
    this.sourceDirty = false;
    this.gitSourceForm = {
      gitSourceEnabled: false,
      gitRepoUrl: '',
      gitRepoBranch: 'main',
    };
    this.gitSourceDirty = false;
    this.chatInsightForm = { chatInsightEnabled: false };
    this.chatInsightDirty = false;
    this.reviewForm = { reviewEnabled: false };
    this.reviewDirty = false;
    this.personalReviewForm = { personalReviewEnabled: false, dailyNotifyTime: '10:00' };
    this.personalReviewNotifyTimeObj = this.parseTimeStringToDate('10:00');
    this.personalReviewDirty = false;
    this.updateModeForm = {
      updateModeAuto: false,
      updateModeManual: false,
      autoCronPeriod: 'daily',
      autoCronTime: '02:00',
    };
    this.updateModeDirty = false;
    this.dirRoot = null;
    this.dirRows = [];
    this.subDirRows = [];
    this.dirRowsLoading = false;
    this.dirRowsError = '';
    this.rootSubPathOptions = [];
    this.rootSubPathOptionsLoading = false;
    this.rootSubPathOptionsError = '';
    this.rootSubPathSaving = false;
    this.imGroupRows = [];
    this.imGroupSaving = false;
    this.imGroupError = '';
    this.notifyImForm = { notifyImEnabled: false, notifyImGroupId: '' };
    this.notifyImDirty = false;
    this.syncForm = { syncExecTime: '05:00' };
    this.syncExecTimeObj = this.parseTimeStringToDate('05:00');
    this.syncDirty = false;
    this.gitPushInfoGenerate = null;
    this.gitPushInfoExecute = null;
    this.loadState = 'idle';
    this.loadError = '';
    this.recomputeConnectionStatus();
    this.recomputeSourceConnectionStatus();
  }

  private isRepoFormDifferent(): boolean {
    if (!this.config) {
      return false;
    }
    return (
      (this.repoForm.gitPushRepo ?? '') !== (this.config.gitPushRepo ?? '') ||
      (this.repoForm.gitPushBranch ?? '') !== (this.config.gitPushBranch ?? '')
      // rootSubPath 改为 dropdown auto-save，不进 dirty 队列
    );
  }

  private isSourceFormDifferent(): boolean {
    if (!this.config) {
      return false;
    }
    return (
      this.sourceForm.bmSyncEnabled !== !!this.config.bmSyncEnabled ||
      (this.sourceForm.bmDocsetId ?? '') !== (this.config.bmDocsetId ?? '') ||
      (this.sourceForm.bmEnv ?? '') !== (this.config.bmEnv ?? '') ||
      this.sourceForm.imSource !== !!this.config.imSource ||
      this.sourceForm.kmSource !== !!this.config.kmSource
    );
  }

  private isGitSourceFormDifferent(): boolean {
    if (!this.config) {
      return false;
    }
    return (
      this.gitSourceForm.gitSourceEnabled !== !!this.config.gitSourceEnabled ||
      (this.gitSourceForm.gitRepoUrl ?? '') !== (this.config.gitRepoUrl ?? '') ||
      (this.gitSourceForm.gitRepoBranch ?? '') !== (this.config.gitRepoBranch ?? '')
    );
  }

  private recomputeConnectionStatus(): void {
    let status: ConnectionStatus;
    if (!this.groupName) {
      status = 'idle';
    } else if (this.loadState === 'loading') {
      status = 'loading';
    } else if (this.loadState === 'error') {
      status = 'error';
    } else if ((this.config?.gitPushInfo ?? []).some((i) => i.repo?.trim())) {
      status = 'connected';
    } else {
      status = 'disconnected';
    }
    this.repoConnectionStatus = status;
    this.repoConnectionLabel = this.getConnectionLabel(status);
  }

  private recomputeSourceConnectionStatus(): void {
    // 设计：开关 ON 时显示「已联通」蓝色 pill，OFF 时不显示
    this.sourceConnectionStatus = this.sourceForm.bmSyncEnabled ? 'connected' : 'idle';
  }

  private getConnectionLabel(status: ConnectionStatus): string {
    switch (status) {
      case 'connected':
        return '已连接';
      case 'loading':
        return '加载中';
      case 'error':
        return '加载失败';
      case 'disconnected':
        return '未连接';
      default:
        return '未配置';
    }
  }

  private formatError(err: unknown): string {
    if (!err) {
      return 'unknown error';
    }
    const e = err as { status?: number; message?: string; error?: { detail?: string; message?: string; error?: string } };
    const status = e.status ? `${e.status} ` : '';
    const detail = e.error?.detail ?? e.error?.message ?? e.error?.error ?? e.message;
    return `${status}${detail ?? 'request failed'}`;
  }
}
