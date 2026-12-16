import { Component, OnInit, OnDestroy, AfterViewInit, TemplateRef, ViewChild, inject, ChangeDetectorRef, Injector, ViewContainerRef, createNgModule, ComponentRef, NgModuleRef } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { AgentChatStateService } from '../../../services/chat/agent-chat-state.service';
import { ResourcePreviewService } from '../../../services/preview/resource-preview.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { UserService } from '../../../services/core/user.service';
import { HELP_CENTER_NAV_KEYS, HelpCenterNavKey, SettingsTabKey } from '../../settings/settings.types';
import { AgentHelpDocService, HelpDocTabKey } from '../../../services/chat/agent-help-doc.service';
import { Subject, combineLatest, Observable, of, race, timer, Subscription } from 'rxjs';
import { takeUntil, debounceTime, map, distinctUntilChanged, filter as rxFilter, take, switchMap } from 'rxjs/operators';
import { NavigationEnd } from '@angular/router';
import { SessionStreamBridgeService } from '../../store/session-stream-bridge.service';
import { WorkflowStreamBridgeService } from '../../store/workflow-stream-bridge.service';
import { WorkflowStreamStore } from '../../store/workflow-stream.store';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { NzSelectComponent } from 'ng-zorro-antd/select';
import { DigitalWorkerService } from '../../../services/digital-worker/digital-worker.service';
import { DigitalWorkerStateService, SummonedWorker } from '../../../services/digital-worker/digital-worker-state.service';
import { AgentChatInputRefService } from '../../../services/chat/agent-chat-input-ref.service';
import { GlobalStateService } from '../../../services/core/globalState.service';
import { DigitalWorker } from '@domain/digital-worker';
import { InputSchemaFormStateService } from '../../../services/chat/input-schema-form-state.service';
import { ChatMountStateService } from '../../../services/chat/chat-mount-state.service';
import { WebSocketService } from '../../../services/core/web-socket.service';
import { ensureMermaidLoaded } from '../../../shared/mermaid/ensure-mermaid';
import { canOpenImClient, EXTERNAL_URLS, hasConfiguredUrl, isAppFeatureEnabled, isResourceSettingsTab, isResourceSettingsTabEnabled, openExternalUrl } from '@config/app.config.helpers';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { MobileNavKey } from './mobile/agno-agent-mobile-bottom-nav.component';

/** localStorage key：用户勾选过"不再提示"后，切换项目组时跳过确认弹框 */
const SKIP_GROUP_SWITCH_CONFIRM_KEY = 'agno-agent:skip-group-switch-confirm';

@Component({
  selector: 'app-agno-agent-page',
  templateUrl: './agno-agent-page.component.html',
  styleUrls: ['./agno-agent-page.component.less'],
})
export class AgnoAgentPageComponent implements OnInit, AfterViewInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private globalStateSub?: Subscription;
  private jwtOpenSub?: Subscription;
  headerScrolled = false;
  private scrollListeners: Array<{ el: Element; fn: EventListener }> = [];
  private pendingSharedWorkerId: number | null = null;
  private handlingSharedWorkerId: number | null = null;
  private readonly sharedWorkerReadyTimeoutMs = 3000;
  settingsModalVisible = false;
  settingsActiveTab: SettingsTabKey = 'basic';
  settingsActiveHelpDocTab: HelpDocTabKey = 'qa-platform-intro';
  /** 帮助中心导航项深链目标（`?help=<key>`），null = 默认平台介绍 */
  settingsHelpCenterNav: HelpCenterNavKey | null = null;
  imBotDeeplinkProjectId: number | null = null;
  imBotDeeplinkSessionId: string | null = null;
  userMenuVisible = false;
  copyingToken = false;
  readonly hasImApiDoc = hasConfiguredUrl(EXTERNAL_URLS.im.apiDoc);
  /** 报障浮球依赖 Im 通知链路，未配置 Im.openClient 视为开源环境不展示 */
  readonly showFeedbackFloat = canOpenImClient();

  /** ≤ @bp-mobile 走手机壳层 */
  isMobile = false;
  mobileDrawerOpen = false;
  mobileNavActive: MobileNavKey | null = null;
  mobileSessionTitle = '新会话';
  private mobileMediaQuery?: MediaQueryList;
  private mobileMediaListener?: (event: MediaQueryListEvent) => void;
  /** 进入系统管理前的来路，手机抽屉复用 */
  private routeBeforeSystemAdmin: string | null = null;
  /** 用于判断 NavigationEnd 是否应关闭手机抽屉（忽略仅 ?tab= 变更） */
  private lastDrawerNavUrl = '';

  private get userInfo(): Record<string, string> {
    return (this.userRoleService.userInfo as Record<string, string>) || {};
  }

  get allGroups(): Array<{ name?: string; group?: { name?: string }; id?: string | number }> {
    const groups = (this.userRoleService.allGroups as Array<{ name?: string; group?: { name?: string }; id?: string | number }>) || [];
    return [...groups].sort((a, b) => this.getGroupLabel(a).localeCompare(this.getGroupLabel(b), 'zh-Hans-CN'));
  }

  /**
   * 项目组 nz-select 的受控绑定值。
   * 不再用 getter（否则弹框取消后视图无法回弹到旧值）。
   * 初始化与切组成功后，通过 syncSelectedGroupModel() 与 userRoleService 保持一致。
   */
  selectedGroupModel = '';

  /** 切组确认弹框内"不再提示"复选框绑定值 */
  skipGroupSwitchConfirm = false;

  /** 弹框标题中动态展示的目标组名 */
  pendingGroupLabel = '';

  /** 弹框内容模板（含"不再提示"复选框） */
  @ViewChild('groupSwitchContent', { static: true }) groupSwitchContentTpl!: TemplateRef<void>;

  /** 项目组 nz-select 组件实例，用于在弹框取消时硬核调用 writeValue 强制回弹视图 */
  @ViewChild('groupSelect', { static: false }) groupSelectRef?: NzSelectComponent;

  /** Settings / Preview / 个人偏好 动态挂载点（首次打开再拉 Feature chunk） */
  @ViewChild('settingsHost', { read: ViewContainerRef, static: true }) settingsHost!: ViewContainerRef;
  @ViewChild('previewHost', { read: ViewContainerRef, static: true }) previewHost!: ViewContainerRef;
  @ViewChild('userPreferenceHost', { read: ViewContainerRef, static: true }) userPreferenceHost!: ViewContainerRef;

  private settingsCmpRef: ComponentRef<any> | null = null;
  private settingsModuleRef: NgModuleRef<unknown> | null = null;
  private settingsMounting: Promise<void> | null = null;
  private previewCmpRef: ComponentRef<any> | null = null;
  private previewModuleRef: NgModuleRef<unknown> | null = null;
  private previewMounting: Promise<void> | null = null;
  private userPreferenceCmpRef: ComponentRef<any> | null = null;
  private userPreferenceModuleRef: NgModuleRef<unknown> | null = null;
  private userPreferenceMounting: Promise<void> | null = null;

  /** forceResetSelectView 内的兜底 setTimeout id，用于弹框"确认"前取消它，避免把视图又刷回旧组 */
  private selectResetTimerId: ReturnType<typeof setTimeout> | null = null;

  private getRealSelectedGroup(): string {
    const first = this.allGroups[0];
    const firstName = first?.name ?? '';
    return this.userRoleService.getSelectTeam() || firstName || '';
  }

  private syncSelectedGroupModel(): void {
    this.selectedGroupModel = this.getRealSelectedGroup();
  }

  getGroupLabel(g: { name?: string; group?: { name?: string }; id?: string | number }): string {
    return g.name ?? g.group?.name ?? (g.id != null ? String(g.id) : '');
  }

  onGroupSelectChange(value: string): void {
    if (!value) {
      // 防御性：不允许清空（nzAllowClear=false 已保证）
      this.syncSelectedGroupModel();
      return;
    }

    const current = this.getRealSelectedGroup();
    if (value === current) return; // 幂等：选了相同值直接忽略

    // 读"不再提示"标志
    const skipConfirm = this.readSkipGroupSwitchConfirm();
    if (skipConfirm) {
      this.performGroupSwitch(value);
      return;
    }

    // 弹确认框：先把 select 视图强制回弹到当前值，避免用户看到"假切换"状态
    this.pendingGroupLabel = value;
    this.skipGroupSwitchConfirm = false;
    this.forceResetSelectView(current);

    // 自定义弹框：使用 modal.create + 模板，自渲染 header/footer，按钮居中
    // afterClose 统一处理 X / 取消 / 确认 / Esc，结果约定 'confirm' | 'cancel' | undefined
    this.modal
      .create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.groupSwitchContentTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'group-switch-modal',
      })
      .afterClose.pipe(take(1))
      .subscribe((result) => {
        if (result === 'confirm') {
          if (this.skipGroupSwitchConfirm) {
            this.writeSkipGroupSwitchConfirm(true);
          }
          this.performGroupSwitch(value);
          return;
        }
        // 兜底：弹框关闭后再异步强制回弹一次（modal 关闭会触发 CD，此时再 writeValue 最稳）
        this.skipGroupSwitchConfirm = false;
        this.forceResetSelectView(current);
      });
  }

  /**
   * 强制让 nz-select 视图同步到指定值。
   *
   * 背景：[(ngModel)] 在 (ngModelChange) 回调内把值设回原值（A → B → A），
   *       Angular 变更检测判定"上一轮 CD 值未变" → 不再触发 nz-select.writeValue，
   *       而 nz-select 内部 listOfValue 已被点击改为 B，视图卡在新值。
   *
   * 修复：直接拿到 NzSelectComponent 实例，手动 writeValue + detectChanges；
   *       再跨一个宏任务异步兜底一次，防止 Angular forms 二次回写。
   *
   * 注意：异步兜底的 setTimeout 在"确认切组"路径下会把视图又刷回旧组，
   *       因此 performGroupSwitch 必须先调用 cancelPendingSelectReset()。
   */
  private forceResetSelectView(target: string): void {
    this.cancelPendingSelectReset();

    this.selectedGroupModel = target;
    try {
      this.groupSelectRef?.writeValue(target);
      this.cdr.detectChanges();
    } catch {
      /* 极端情况 NzSelectComponent 内部异常时静默降级，async 兜底会再尝试一次 */
    }

    this.selectResetTimerId = setTimeout(() => {
      this.selectResetTimerId = null;
      this.selectedGroupModel = target;
      try {
        this.groupSelectRef?.writeValue(target);
        this.cdr.detectChanges();
      } catch {
        /* 同上 */
      }
    }, 0);
  }

  /** 取消 forceResetSelectView 排队中的异步兜底任务，避免它在切组确认后把视图又刷回旧组 */
  private cancelPendingSelectReset(): void {
    if (this.selectResetTimerId !== null) {
      clearTimeout(this.selectResetTimerId);
      this.selectResetTimerId = null;
    }
  }

  /**
   * 执行真正的切组动作。
   * 顺序严格：
   *   0) 取消 forceResetSelectView 排队中的兜底任务，避免它把视图刷回旧组
   *   1) 清 URL 的 ?session=，避免 tryRestoreSession 用旧 session 恢复
   *   2) 清 sessionId 与 workflow active session（chatState.setSessionId(null) 经 Bridge 会联动清空 messages 与 SessionStreamStore.activeSession）
   *   3) 触发 userRoleService.changeSelectTeam → selectTeamChange 发射 → sessions 组件重新 loadSessions / loadTaskSessions
   *   4) 硬核同步 nz-select 内部状态到新组（同 forceResetSelectView 的原因，Angular 对"无变化"ngModel 不触发 writeValue）
   */
  private performGroupSwitch(newGroup: string): void {
    this.cancelPendingSelectReset();

    const currentParams = { ...this.route.snapshot.queryParams };
    delete currentParams.session;

    this.router
      .navigate([], {
        relativeTo: this.route,
        queryParams: currentParams,
        replaceUrl: true,
      })
      .then(() => {
        this.chatState.setSessionId(null);
        this.workflowStreamStore.setActiveSession(null);
        this.userRoleService.changeSelectTeam(newGroup);

        // 硬核同步新组显示：直接改 selectedGroupModel + writeValue + detectChanges
        this.selectedGroupModel = newGroup;
        try {
          this.groupSelectRef?.writeValue(newGroup);
          this.cdr.detectChanges();
        } catch {
          /* 静默降级，selectTeamChange 订阅里 syncSelectedGroupModel 会再兜底一次 */
        }
      });
  }

  /**
   * 团队深链统一处理：/?switchTeam=<group> 或 /?kb=personal&group=<group> 共用。
   *
   * 等 selectTeamChange 首次派发真实组名（避开 getUserInfo 初始化竞争），然后：
   *  - targetGroup 非空且与当前组不同 → 先清 session / active session，再 changeSelectTeam 切组，
   *    setTimeout 推迟一帧避开 BehaviorSubject 同步重入（切组后 selectTeamChange 会再发射，
   *    下一轮触发 onReady）。
   *  - targetGroup 为空或已匹配 → 直接同步触发 onReady。
   *  - 切组路径下 onReady 在下一次 selectTeamChange 发射时执行；已匹配路径当轮执行。
   *
   * @param targetGroup 目标组名（空串表示不切组，仅等初始化）
   * @param onReady 组就绪后的回调（打开面板 / 清 URL 参数等）
   */
  private handleTeamDeepLink(targetGroup: string, onReady: () => void): void {
    this.userRoleService.selectTeamChange
      .pipe(
        rxFilter((t): t is string => !!t),
        take(1),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        const current = (this.userRoleService.getSelectTeam() || '').trim();
        if (targetGroup && targetGroup !== current) {
          // 与首页 nz-select 切组一致：先清旧 session，再切组
          this.chatState.setSessionId(null);
          this.workflowStreamStore.setActiveSession(null);
          // 推迟一帧：changeSelectTeam 会同步派发 selectTeamChange，
          // 但当前订阅已 take(1) 完成，下一轮订阅在下面的链路里建立
          setTimeout(() => {
            this.userRoleService.changeSelectTeam(targetGroup);
            // 切组后 selectTeamChange 会再发射，等它稳定后执行 onReady
            this.userRoleService.selectTeamChange
              .pipe(
                rxFilter((t): t is string => !!t),
                take(1),
                takeUntil(this.destroy$)
              )
              .subscribe(() => onReady());
          });
        } else {
          onReady();
        }
      });
  }

  private readSkipGroupSwitchConfirm(): boolean {
    try {
      return localStorage.getItem(SKIP_GROUP_SWITCH_CONFIRM_KEY) === '1';
    } catch {
      return false;
    }
  }

  private writeSkipGroupSwitchConfirm(value: boolean): void {
    try {
      if (value) localStorage.setItem(SKIP_GROUP_SWITCH_CONFIRM_KEY, '1');
      else localStorage.removeItem(SKIP_GROUP_SWITCH_CONFIRM_KEY);
    } catch {
      /* localStorage 不可用时静默降级 */
    }
  }

  stopEvent(event: Event): void {
    event.stopPropagation();
  }

  get avatarInitials(): string {
    const u = this.userInfo;
    const name = u['name'] || u['username'] || u['realName'] || '';
    if (!name) return '?';
    const parts = String(name).trim().split(/\s+/);
    if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase().slice(0, 2);
    return name.slice(0, 2).toUpperCase();
  }

  get userName(): string {
    const u = this.userInfo;
    return u['lastName'] || u['username'] || u['name'] || u['email'] || '未登录';
  }

  get userAvatar(): string {
    return this.userInfo['avatar'] || '';
  }

  logout(): void {
    this.userService.logout();
  }

  copyToken(): void {
    if (this.copyingToken) return;
    this.copyingToken = true;
    this.userService
      .getUserToken()
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (token) => {
          if (!token) {
            this.message.error('复制失败');
            this.copyingToken = false;
            return;
          }
          this.copyToClipboard(token);
          this.copyingToken = false;
        },
        error: () => {
          this.message.error('复制失败');
          this.copyingToken = false;
        },
      });
  }

  /** 打开 QA-Agent 接口文档（Im 文档） */
  openApiDoc(): void {
    openExternalUrl(EXTERNAL_URLS.im.apiDoc, 'noopener,noreferrer');
  }

  private copyToClipboard(text: string): void {
    // 优先使用 Clipboard API（需要 HTTPS），降级使用 execCommand
    if (navigator.clipboard && window.isSecureContext) {
      navigator.clipboard.writeText(text).then(
        () => this.message.success('Token 已复制'),
        () => this.fallbackCopy(text)
      );
    } else {
      this.fallbackCopy(text);
    }
  }

  private fallbackCopy(text: string): void {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.cssText = 'position:fixed;top:-9999px;left:-9999px;opacity:0';
    document.body.appendChild(ta);
    ta.focus();
    ta.select();
    const ok = document.execCommand('copy');
    document.body.removeChild(ta);
    ok ? this.message.success('Token 已复制') : this.message.error('复制失败');
  }
  isNewSessionPage$ = this.chatState.state$.pipe(
    map((state) => !state.isSessionHistoryLoading && (state.messages?.length ?? 0) === 0 && !state.sessionId),
    distinctUntilChanged()
  );

  sessionHistoryLoading$ = this.chatState.state$.pipe(
    map((state) => state.isSessionHistoryLoading),
    distinctUntilChanged()
  );

  /** 是否为聊天主页面（非子页面如 digital-worker、test-task-list） */
  showKbDirectory$!: Observable<boolean>;

  previewMargin$ = combineLatest([this.previewService.getPreviewState(), this.previewService.getWidth()]).pipe(
    map(([state, width]) => (state.isOpen ? width + 8 : 12))
  );

  constructor(
    private route: ActivatedRoute,
    private router: Router,
    private chatState: AgentChatStateService,
    private previewService: ResourcePreviewService,
    private userRoleService: UserRoleService,
    private userService: UserService,
    private helpDocService: AgentHelpDocService,
    private _sessionStreamBridge: SessionStreamBridgeService,
    private _workflowStreamBridge: WorkflowStreamBridgeService,
    private message: NzMessageService,
    private modal: NzModalService,
    private dwService: DigitalWorkerService,
    private dwState: DigitalWorkerStateService,
    private inputRef: AgentChatInputRefService,
    private schemaFormState: InputSchemaFormStateService,
    private globalState: GlobalStateService,
    private chatMountState: ChatMountStateService,
    private webSocketService: WebSocketService,
    private cdr: ChangeDetectorRef,
    private injector: Injector
  ) {}

  /** signalStore 是值而非类型，用 inject() 注入而不是 constructor 参数 */
  private workflowStreamStore = inject(WorkflowStreamStore);

  private get isRootRoute(): boolean {
    const path = this.router.url.split('?')[0];
    return path === '/' || path === '';
  }

  ngOnInit(): void {
    this.initMobileLayout();

    // Settings 已动态挂载：壳负责注册 key + 拉取 skill/知识库/推荐员工写入 GlobalState，供 Chat 输入栏消费
    this.chatMountState.ensureRegistered();
    this.chatMountState.refreshAll();

    // 初始化项目组受控绑定值（userRoleService 已初始化则立即同步；未初始化则在 selectTeamChange 订阅中兜底）
    this.syncSelectedGroupModel();

    this.chatState.state$
      .pipe(
        takeUntil(this.destroy$),
        map((state) => {
          if (state.sessionTitle?.trim()) {
            return state.sessionTitle.trim();
          }
          if (!state.sessionId) {
            return '新会话';
          }
          const hit = state.sessions?.find((s) => s.sessionId === state.sessionId);
          return (hit?.sessionName || '会话').trim();
        }),
        distinctUntilChanged()
      )
      .subscribe((title) => {
        this.mobileSessionTitle = title || '新会话';
        this.cdr.markForCheck();
      });

    this.router.events
      .pipe(
        rxFilter((e): e is NavigationEnd => e instanceof NavigationEnd),
        takeUntil(this.destroy$)
      )
      .subscribe((e) => {
        this.syncMobileNavActiveByRoute();
        // 切历史「个人/协同」会写 URL ?tab= 并触发 NavigationEnd；不应因此收起抽屉
        if (this.mobileDrawerOpen && this.shouldCloseMobileDrawerOnNavigation(e.urlAfterRedirects)) {
          this.closeMobileDrawer();
        }
        this.lastDrawerNavUrl = e.urlAfterRedirects;
        this.cdr.markForCheck();
      });
    this.lastDrawerNavUrl = this.router.url;
    this.syncMobileNavActiveByRoute();

    // 任意预览打开时再挂载 Preview Feature
    this.previewService
      .getPreviewState()
      .pipe(
        takeUntil(this.destroy$),
        rxFilter((s) => !!s?.isOpen)
      )
      .subscribe(() => {
        void this.ensurePreviewMounted();
      });

    // 工作区目录按钮：features.knowledgeDirectory 关闭时不显示；部分路由也可加入 hiddenKbPaths
    const hiddenKbPaths: string[] = [];
    const knowledgeDirectoryEnabled = isAppFeatureEnabled('knowledgeDirectory');
    this.showKbDirectory$ = new Observable<boolean>((subscriber) => {
      const emit = (url: string) => {
        const path = url.split('?')[0];
        subscriber.next(knowledgeDirectoryEnabled && !hiddenKbPaths.includes(path));
      };
      emit(this.router.url);
      this.router.events
        .pipe(
          rxFilter((e): e is NavigationEnd => e instanceof NavigationEnd),
          takeUntil(this.destroy$)
        )
        .subscribe((e) => emit(e.urlAfterRedirects));
    }).pipe(distinctUntilChanged());

    this.route.queryParams.pipe(takeUntil(this.destroy$)).subscribe((params) => {
      if (!this.isRootRoute) return;
      this.chatState.syncFromQueryParams({
        //agent: params.agent,
        session: params.session,
        //team: params.team,
        //db_id: params.db_id
        tab: params.tab,
      });
      this.handleSharedWorkerParam(params.dw);
      if (!params.session && this.chatState.getState().sessionId) {
        // If URL has no session param but state has one, clear it
        this.chatState.setSessionId(null);
      }
    });

    this.chatState.state$.pipe(debounceTime(150), takeUntil(this.destroy$)).subscribe(() => {
      if (!this.isRootRoute) return;
      const q = this.chatState.getQueryParams();
      const cur = this.route.snapshot.queryParams;
      const curWithoutSharedWorker = { ...cur };
      delete curWithoutSharedWorker.dw;
      const same = ['agent', 'session', 'team', 'db_id', 'tab'].every(
        (k) => (q as Record<string, string>)[k] === curWithoutSharedWorker[k]
      );
      if (same) return;
      this.router.navigate([], {
        relativeTo: this.route,
        queryParams: { ...q, dw: cur.dw },
        queryParamsHandling: 'merge',
        replaceUrl: true,
      });
    });

    this.userRoleService.selectTeamChange
      .pipe(
        map((group) => (group || '').trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((group) => {
        this.previewService.closePreview();
        // 每次切组（含初始化后首次派发）都同步一次，保证 selectedGroupModel 与真实值一致
        this.syncSelectedGroupModel();
        this.chatMountState.refreshAll(group);
        // WS 建连放在壳层：移动端 *ngIf 不挂载 sidebar，原先只在 sidebar 里 connectAll 会导致手机永不连 WS
        if (group) {
          this.webSocketService.connectAll(group);
        }
      });

    // 深链：数据看板 Top10「新开页面」切组 → /?switchTeam=<目标组>
    const switchTeam = this.route.snapshot.queryParams['switchTeam'];
    if (switchTeam) {
      this.handleTeamDeepLink(switchTeam, () => {
        // 清掉 ?switchTeam，避免刷新 / 分享链接重复触发切组
        this.router.navigate([], {
          relativeTo: this.route,
          queryParams: { switchTeam: null },
          queryParamsHandling: 'merge',
          replaceUrl: true,
        });
      });
    }

    // 深链：/?kb=personal[&group=xxx] → 打开工作区目录个人目录。
    // 指定 group 且当前不在该组 → 先切组再打开；否则直接打开。
    const kbParam = this.route.snapshot.queryParams['kb'];
    if (kbParam === 'personal') {
      const targetGroup = (this.route.snapshot.queryParams['group'] || '').trim();
      this.handleTeamDeepLink(targetGroup, () => {
        if (isAppFeatureEnabled('knowledgeDirectory')) {
          this.openKnowledgeDirectory('personal');
        }
        // 清掉 ?kb，避免刷新 / 分享链接重复触发
        this.router.navigate([], {
          relativeTo: this.route,
          queryParams: { kb: null, group: null },
          queryParamsHandling: 'merge',
          replaceUrl: true,
        });
      });
    }

    // 深链：/?help=changelog → 打开帮助中心并定位到指定导航项（更新日志 / 常见问题等）
    const helpNavParam = String(this.route.snapshot.queryParams['help'] || '').trim().toLowerCase();
    const helpNav = HELP_CENTER_NAV_KEYS.find((key) => key === helpNavParam);
    if (helpNav && isAppFeatureEnabled('helpCenter')) {
      this.openSettingsModal('basic', undefined, helpNav);
      // 清掉 ?help，避免刷新 / 分享链接重复触发
      this.router.navigate([], {
        relativeTo: this.route,
        queryParams: { help: null },
        queryParamsHandling: 'merge',
        replaceUrl: true,
      });
    }

    this.helpDocService.openHelpDoc$.pipe(takeUntil(this.destroy$)).subscribe((helpDocTab) => {
      this.openSettingsModal('basic', helpDocTab);
    });

    // 深链：/?settings=kbpilot&docsetId=<id>&env=<env> → 打开设置弹窗 KBPilot tab。
    // 由 Im 半屏「在浏览器中打开」经 pp.openSysBrowser 跳转而来；落地页登录态由浏览器负责。
    const settingsParam = this.route.snapshot.queryParams['settings'];
    if (settingsParam === 'kbpilot') {
      const docsetId = (this.route.snapshot.queryParams['docsetId'] || '').trim();
      const env = (this.route.snapshot.queryParams['env'] || '').trim();
      // eslint-disable-next-line no-console
      console.log('[deep-link] kbpilot', { docsetId, env });
      if (isResourceSettingsTabEnabled('kbpilot')) {
        this.openSettingsModal('kbpilot');
      }
      // 清掉深链参数，避免刷新/分享重复触发
      this.router.navigate([], {
        relativeTo: this.route,
        queryParams: { settings: null, docsetId: null, env: null },
        queryParamsHandling: 'merge',
        replaceUrl: true,
      });
    }

    // 深链：/?resourcePage=Im-bot&project_id=<id>&session_id=<sid> → 打开设置弹窗 Im机器人 tab（028-Im-bot-settings）
    const resourcePageParam = (this.route.snapshot.queryParams['resourcePage'] || '').trim();
    if (resourcePageParam === 'im-bot' || resourcePageParam === 'imBot') {
      const rawPid = (this.route.snapshot.queryParams['project_id'] || '').trim();
      const parsedPid = rawPid ? Number(rawPid) : null;
      this.imBotDeeplinkProjectId = parsedPid && !Number.isNaN(parsedPid) ? parsedPid : null;
      this.imBotDeeplinkSessionId = (this.route.snapshot.queryParams['session_id'] || '').trim() || null;
      if (isResourceSettingsTabEnabled('im-bot')) {
        this.openSettingsModal('im-bot');
      }
      this.router.navigate([], {
        relativeTo: this.route,
        queryParams: { resourcePage: null, project_id: null, session_id: null },
        queryParamsHandling: 'merge',
        replaceUrl: true,
      });
    }

    // 订阅聊天输入栏「管理技能 / 知识库」按钮事件，打开设置弹窗对应标签页
    this.globalStateSub = this.globalState.subscribe('agno.openSettings', (tab: string) => {
      if ((tab === 'skills' || tab === 'kb') && isResourceSettingsTabEnabled(tab)) {
        this.openSettingsModal(tab as 'skills' | 'kb');
      }
    });

    // 订阅全局「打开 JWT 密钥配置」事件，其他页面可通过 globalState.notify('agno.openJwtManager', true) 唤起
    // 注意 globalState 用 BehaviorSubject，订阅即触发当前值（undefined），需 guard 拦截避免进页面就弹
    this.jwtOpenSub = this.globalState.subscribe('agno.openJwtManager', (value: unknown) => {
      if (value !== undefined) {
        this.openUserPreferenceModal('jwt');
      }
    });
  }

  ngAfterViewInit(): void {
    // 延迟一帧等待子组件渲染完成，再查找滚动容器
    requestAnimationFrame(() => this.bindScrollListeners());
    // 路由切换后子页面 DOM 变化，需要重新绑定
    this.router.events
      .pipe(
        rxFilter((e): e is NavigationEnd => e instanceof NavigationEnd),
        debounceTime(100),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        this.unbindScrollListeners();
        requestAnimationFrame(() => this.bindScrollListeners());
      });
  }

  private bindScrollListeners(): void {
    const main = document.querySelector('app-agno-agent-page main');
    if (!main) return;
    const scrollEls = main.querySelectorAll('.agno-page-scroll, .overflow-y-auto, .overflow-auto');
    scrollEls.forEach((el) => {
      const fn: EventListener = () => {
        this.headerScrolled = (el as HTMLElement).scrollTop > 200;
      };
      el.addEventListener('scroll', fn, { passive: true });
      this.scrollListeners.push({ el, fn });
    });
  }

  private unbindScrollListeners(): void {
    this.scrollListeners.forEach(({ el, fn }) => el.removeEventListener('scroll', fn));
    this.scrollListeners = [];
    this.headerScrolled = false;
  }

  ngOnDestroy(): void {
    this.teardownMobileLayout();
    this.unbindScrollListeners();
    this.cancelPendingSelectReset();
    this.globalStateSub?.unsubscribe();
    this.jwtOpenSub?.unsubscribe();
    this.settingsCmpRef?.destroy();
    this.settingsCmpRef = null;
    this.settingsModuleRef?.destroy();
    this.settingsModuleRef = null;
    this.previewCmpRef?.destroy();
    this.previewCmpRef = null;
    this.previewModuleRef?.destroy();
    this.previewModuleRef = null;
    this.userPreferenceCmpRef?.destroy();
    this.userPreferenceCmpRef = null;
    this.userPreferenceModuleRef?.destroy();
    this.userPreferenceModuleRef = null;
    this.destroy$.next();
    this.destroy$.complete();
  }

  private initMobileLayout(): void {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return;
    }
    this.mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.applyMobileLayout(this.mobileMediaQuery.matches);
    this.mobileMediaListener = (event: MediaQueryListEvent) => {
      this.applyMobileLayout(event.matches);
      this.cdr.markForCheck();
    };
    if (typeof this.mobileMediaQuery.addEventListener === 'function') {
      this.mobileMediaQuery.addEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.addListener(this.mobileMediaListener);
    }
  }

  private teardownMobileLayout(): void {
    if (!this.mobileMediaQuery || !this.mobileMediaListener) {
      return;
    }
    if (typeof this.mobileMediaQuery.removeEventListener === 'function') {
      this.mobileMediaQuery.removeEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.removeListener(this.mobileMediaListener);
    }
    this.mobileMediaQuery = undefined;
    this.mobileMediaListener = undefined;
  }

  private applyMobileLayout(isMobile: boolean): void {
    this.isMobile = isMobile;
    if (!isMobile) {
      this.mobileDrawerOpen = false;
    }
  }

  toggleMobileDrawer(): void {
    this.mobileDrawerOpen = !this.mobileDrawerOpen;
  }

  closeMobileDrawer(): void {
    this.mobileDrawerOpen = false;
  }

  /**
   * 路由变化是否应关闭手机历史抽屉。
   * 同 path 下仅 `tab`（个人/协同会话）变化时保持打开；选会话、切页面等仍关闭。
   */
  private shouldCloseMobileDrawerOnNavigation(nextUrl: string): boolean {
    const prevUrl = this.lastDrawerNavUrl || this.router.url;
    const prevPath = prevUrl.split('?')[0];
    const nextPath = nextUrl.split('?')[0];
    if (prevPath !== nextPath) {
      return true;
    }
    const prevParams = this.router.parseUrl(prevUrl).queryParams;
    const nextParams = this.router.parseUrl(nextUrl).queryParams;
    const keys = new Set([...Object.keys(prevParams), ...Object.keys(nextParams)]);
    for (const key of keys) {
      if (key === 'tab') {
        continue;
      }
      if ((prevParams[key] ?? '') !== (nextParams[key] ?? '')) {
        return true;
      }
    }
    return false;
  }

  private syncMobileNavActiveByRoute(): void {
    const path = this.router.url.split('?')[0];
    if (path === '/test-task-list') {
      this.mobileNavActive = 'test';
      return;
    }
    if (path === '/digital-worker') {
      this.mobileNavActive = 'dw';
      return;
    }
    if (path === '/scheduled-task') {
      this.mobileNavActive = 'scheduled-task';
      return;
    }
    if (path === '/task-dashboard' || path.startsWith('/task-dashboard/')) {
      this.mobileNavActive = 'task-dashboard';
      return;
    }
    if (path === '/data-dashboard') {
      this.mobileNavActive = 'data-dashboard';
      return;
    }
    if (path === '/plugin') {
      this.mobileNavActive = 'plugin';
      return;
    }
    if (path === '/' || path === '') {
      this.mobileNavActive = 'chat';
      return;
    }
    this.mobileNavActive = null;
  }

  onMobileNavNavigate(key: MobileNavKey): void {
    this.closeMobileDrawer();
    switch (key) {
      case 'chat':
        this.navigateMobileChatHome();
        break;
      case 'task-dashboard':
        this.previewService.closePreview();
        this.router.navigate(['/task-dashboard']);
        break;
      case 'test':
        this.router.navigate(['/test-task-list']);
        break;
      case 'dw':
        this.previewService.closePreview();
        this.router.navigate(['/digital-worker']);
        break;
      case 'scheduled-task':
        this.previewService.closePreview();
        this.router.navigate(['/scheduled-task']);
        break;
      case 'data-dashboard':
        this.previewService.closePreview();
        this.router.navigate(['/data-dashboard']);
        break;
      case 'plugin':
        this.previewService.closePreview();
        this.router.navigate(['/plugin']);
        break;
    }
  }

  /** 底栏「会话」：回到聊天主路径，保留当前 session query（若有） */
  private navigateMobileChatHome(): void {
    const session = this.route.snapshot.queryParams['session'];
    this.router.navigate(['/'], {
      queryParams: session ? { session } : {},
    });
  }

  onMobileNewChat(): void {
    this.previewService.closePreview();
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.inputRef.inputMessage = '';
    const currentParams = { ...this.route.snapshot.queryParams };
    delete currentParams['session'];
    this.router.navigate(['/'], {
      queryParams: currentParams,
      replaceUrl: true,
    });
  }

  onMobileOpenSystemAdmin(): void {
    const currentPath = this.router.url.split('?')[0];
    if (currentPath === '/system-admin') {
      const target = this.routeBeforeSystemAdmin || '/';
      this.routeBeforeSystemAdmin = null;
      this.router.navigateByUrl(target);
      return;
    }
    this.routeBeforeSystemAdmin = this.router.url;
    this.router.navigate(['/system-admin']);
  }

  onMobileGroupPick(value: string): void {
    this.onGroupSelectChange(value);
  }

  private getReadyGroupName(): string | null {
    const selected = (this.userRoleService.getSelectTeam() || '').trim();
    if (selected) return selected;
    const firstGroup = this.getGroupLabel(
      this.allGroups[0] || ({} as { name?: string; group?: { name?: string }; id?: string | number })
    ).trim();
    return firstGroup || null;
  }

  private waitForSharedWorkerContext(): Observable<string | null> {
    return this.userRoleService.userInfoChange.pipe(
      rxFilter(() => !this.userRoleService.isUserInfoUndefined()),
      take(1),
      switchMap(() => {
        const readyGroup = this.getReadyGroupName();
        if (readyGroup) return of(readyGroup);
        return this.userRoleService.selectTeamChange.pipe(
          map(() => this.getReadyGroupName()),
          rxFilter((groupName): groupName is string => !!groupName),
          take(1)
        );
      })
    );
  }

  private handleSharedWorkerParam(value: unknown): void {
    const rawValue = Array.isArray(value) ? value[0] : value;
    if (rawValue == null || rawValue === '') return;
    const workerId = Number(rawValue);
    if (!Number.isInteger(workerId) || workerId <= 0) {
      this.message.warning('分享链接无效');
      this.clearSharedWorkerParam();
      return;
    }
    if (this.handlingSharedWorkerId === workerId || this.pendingSharedWorkerId === workerId) {
      return;
    }

    this.pendingSharedWorkerId = workerId;
    race(this.waitForSharedWorkerContext(), timer(this.sharedWorkerReadyTimeoutMs).pipe(map(() => null)))
      .pipe(takeUntil(this.destroy$))
      .subscribe((groupName) => {
        if (!groupName) {
          if (this.pendingSharedWorkerId !== workerId) return;
          this.message.warning('当前工作区未初始化，无法召唤分享的专家');
          this.clearSharedWorkerParam();
          return;
        }
        this.loadSharedWorker(workerId, groupName);
      });
  }

  private loadSharedWorker(workerId: number, groupName?: string | null): void {
    const selectedGroup = groupName || this.userRoleService.getSelectTeam() || undefined;
    this.dwService
      .getWorkerDetailWithSchema(workerId, selectedGroup ? { groupName: selectedGroup } : undefined)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (worker) => {
          this.trySummonSharedWorker(worker);
        },
        error: () => {
          this.message.warning('分享的专家暂不可用或你没有权限使用');
          this.clearSharedWorkerParam();
        },
      });
  }

  private trySummonSharedWorker(worker: DigitalWorker): void {
    this.pendingSharedWorkerId = null;
    this.handlingSharedWorkerId = worker.id;

    if (!worker.isAvailable) {
      this.message.warning('当前agent无权限使用，请联系agent作者咨询');
      this.clearSharedWorkerParam();
      return;
    }

    if (!worker.isOnline) {
      this.message.warning('当前agent不在线，暂时无法召唤');
      this.clearSharedWorkerParam();
      return;
    }

    const inputSchema = worker.agentDetail?.inputSchema;
    if (inputSchema && typeof inputSchema === 'object' && Object.keys(inputSchema).length > 0) {
      requestAnimationFrame(() => {
        this.schemaFormState.activate(
          { id: worker.id, name: worker.name, displayName: worker.displayName, avatar: worker.avatar || '' },
          inputSchema
        );
        this.message.success(`已为你召唤「${worker.displayName || worker.name}」`);
        this.clearSharedWorkerParam();
      });
      return;
    }

    const summonedWorker = this.toSummonedWorker(worker);
    requestAnimationFrame(() => {
      this.dwState.summon(summonedWorker);
      const prefix = this.dwState.snapshot.map((w) => `@${w.displayName} `).join('');
      this.inputRef.inputMessage = prefix;
      this.message.success(`已为你召唤「${worker.displayName || worker.name}」`);
      this.clearSharedWorkerParam();
    });
  }

  private toSummonedWorker(worker: DigitalWorker): SummonedWorker {
    return {
      id: worker.id,
      name: worker.name,
      displayName: worker.displayName,
      description: worker.description || '',
      avatar: worker.avatar || '',
      agentUrl: worker.agentUrl || '',
      samplePrompt: worker.samplePrompt || '',
      suggestedPrompts: Array.isArray(worker.suggestedPrompts) ? worker.suggestedPrompts : [],
    };
  }

  private clearSharedWorkerParam(): void {
    this.pendingSharedWorkerId = null;
    const currentParams = { ...this.route.snapshot.queryParams };
    if (!currentParams.dw) {
      this.handlingSharedWorkerId = null;
      return;
    }
    delete currentParams.dw;
    this.router
      .navigate([], {
        relativeTo: this.route,
        queryParams: currentParams,
        replaceUrl: true,
      })
      .finally(() => {
        this.handlingSharedWorkerId = null;
      });
  }

  async openSettingsModal(tab: SettingsTabKey, helpDocTab?: HelpDocTabKey, helpNav?: HelpCenterNavKey): Promise<void> {
    if (isResourceSettingsTab(tab) && !isResourceSettingsTabEnabled(tab)) {
      return;
    }
    this.settingsActiveTab = tab;
    this.settingsHelpCenterNav = helpNav ?? null;
    if (helpDocTab) {
      this.settingsActiveHelpDocTab = helpDocTab;
    }
    await this.ensureSettingsMounted();
    this.settingsModalVisible = true;
    this.settingsCmpRef?.setInput('activeTab', this.settingsActiveTab);
    this.settingsCmpRef?.setInput('activeHelpDocTab', this.settingsActiveHelpDocTab);
    this.settingsCmpRef?.setInput('helpCenterNav', this.settingsHelpCenterNav);
    this.settingsCmpRef?.setInput('deeplinkProjectId', this.imBotDeeplinkProjectId);
    this.settingsCmpRef?.setInput('deeplinkSessionId', this.imBotDeeplinkSessionId);
    this.settingsCmpRef?.setInput('visible', true);
    this.cdr.markForCheck();
  }

  onSettingsModalVisibleChange(visible: boolean): void {
    this.settingsModalVisible = visible;
    this.settingsCmpRef?.setInput('visible', visible);
  }

  onSettingsTabChange(tab: SettingsTabKey): void {
    this.settingsActiveTab = tab;
    this.settingsCmpRef?.setInput('activeTab', tab);
  }

  async openKnowledgeDirectory(initialRoot: 'group' | 'personal' = 'group'): Promise<void> {
    if (!isAppFeatureEnabled('knowledgeDirectory')) {
      return;
    }
    const groupName = this.userRoleService.getSelectTeam() || '';
    if (!groupName) return;
    await this.ensurePreviewMounted();
    this.previewService.openKnowledgeDirectoryPreview({
      title: '工作区目录',
      groupName,
      initialRoot,
      refreshKey: Date.now(),
    });
    this.previewService.expandReviewToFractionOfRoot(0.5);
  }

  private async ensureSettingsMounted(): Promise<void> {
    if (this.settingsCmpRef) return;
    if (!this.settingsMounting) {
      this.settingsMounting = (async () => {
        const [m] = await Promise.all([
          import('../../settings/settings.module'),
          ensureMermaidLoaded(),
        ]);
        this.settingsModuleRef = createNgModule(m.SettingsFeatureModule, this.injector);
        this.settingsCmpRef = this.settingsHost.createComponent(m.AgnoAgentSettingsModalComponent, {
          ngModuleRef: this.settingsModuleRef,
          environmentInjector: this.settingsModuleRef.injector,
        });
        this.settingsCmpRef.setInput('visible', false);
        this.settingsCmpRef.setInput('activeTab', this.settingsActiveTab);
        this.settingsCmpRef.setInput('activeHelpDocTab', this.settingsActiveHelpDocTab);
        this.settingsCmpRef.setInput('helpCenterNav', this.settingsHelpCenterNav);
        this.settingsCmpRef.instance.visibleChange.subscribe((v: boolean) => this.onSettingsModalVisibleChange(v));
        this.settingsCmpRef.instance.activeTabChange.subscribe((t: SettingsTabKey) => this.onSettingsTabChange(t));
      })();
    }
    await this.settingsMounting;
  }

  private async ensurePreviewMounted(): Promise<void> {
    if (this.previewCmpRef) return;
    if (!this.previewMounting) {
      this.previewMounting = (async () => {
        const [m] = await Promise.all([
          import('../../preview/preview.module'),
          ensureMermaidLoaded(),
        ]);
        this.previewModuleRef = createNgModule(m.PreviewFeatureModule, this.injector);
        this.previewCmpRef = this.previewHost.createComponent(m.ResourcePreviewWindowComponent, {
          ngModuleRef: this.previewModuleRef,
          environmentInjector: this.previewModuleRef.injector,
        });
      })();
    }
    await this.previewMounting;
  }

  async openUserPreferenceModal(section: 'shortcut' | 'jwt' = 'shortcut'): Promise<void> {
    try {
      await this.ensureUserPreferenceMounted();
      this.userPreferenceCmpRef?.setInput('initialSection', section);
      this.userPreferenceCmpRef?.setInput('visible', true);
      this.cdr.markForCheck();
    } catch {
      this.message.error('个人偏好加载失败，请重试');
    }
  }

  onUserPreferenceVisibleChange(visible: boolean): void {
    this.userPreferenceCmpRef?.setInput('visible', visible);
  }

  private async ensureUserPreferenceMounted(): Promise<void> {
    if (this.userPreferenceCmpRef) return;
    if (!this.userPreferenceMounting) {
      this.userPreferenceMounting = (async () => {
        try {
          const m = await import('../../components/user-preference/user-preference.module');
          this.userPreferenceModuleRef = createNgModule(m.UserPreferenceModule, this.injector);
          this.userPreferenceCmpRef = this.userPreferenceHost.createComponent(m.UserPreferenceModalComponent, {
            ngModuleRef: this.userPreferenceModuleRef,
            environmentInjector: this.userPreferenceModuleRef.injector,
          });
          this.userPreferenceCmpRef.setInput('visible', false);
          this.userPreferenceCmpRef.instance.visibleChange.subscribe((v: boolean) =>
            this.onUserPreferenceVisibleChange(v)
          );
        } catch (e) {
          this.userPreferenceMounting = null;
          throw e;
        }
      })();
    }
    await this.userPreferenceMounting;
  }
}
