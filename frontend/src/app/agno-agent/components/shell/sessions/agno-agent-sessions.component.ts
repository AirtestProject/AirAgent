import { Component, OnInit, OnDestroy, AfterViewInit, ElementRef, ViewChild, inject, TemplateRef } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { NzModalService } from 'ng-zorro-antd/modal';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { workflowRunsToMessages } from '../../../utils/session-workflow-runs-to-messages';
import { groupSessionAttachmentsByRunId } from '../../../utils/session-attachment.util';
import { groupSessionSkillsByRunId, groupSessionWorkersByRunId, groupCreatedByUsernameByRunId } from '../../../utils/session-function.util';
import { MultiAgentService, resolveSessionRunsErrorMessage } from '../../../../services/chat/multiAgentService';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { Subject, fromEvent, interval, forkJoin, of } from 'rxjs';
import { takeUntil, throttleTime, filter, take, timeout, debounceTime, distinctUntilChanged, map, catchError } from 'rxjs/operators';
import { SessionEntry } from '../../../../services/core/agent-os.types';
import { SessionStreamStore } from '../../../store/session-stream.store';
import { AgentWsStreamService } from '../../../../services/chat/agent-ws-stream.service';
import { WorkflowStreamStore } from '../../../store/workflow-stream.store';
import { toSessionKey } from '../../../store/session-stream.types';
import { HistorySessionDemoStore } from '../../../store/history-session-demo.store';
import { FeedbackSnapshotCacheService } from '../../../../services/chat/feedback-snapshot-cache.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { WebSocketService } from '../../../../services/core/web-socket.service';
import { TaskDashboardService } from '../../../../services/task-dashboard/task-dashboard.service';
import { TaskDashboardWsService, NewTaskStartedEvent } from '../../../../services/task-dashboard/task-dashboard-ws.service';
import { TaskSession } from '@domain/task-dashboard';
import { resolveSessionAsyncTasks } from '@domain/session-async-task';
import { applySessionPlatformStatus, scopeToSessionTab, SessionMeta } from '@domain/session-meta/session-meta';
import { AgentChatInputRefService } from '../../../../services/chat/agent-chat-input-ref.service';
import { ReplayImageCacheService } from '../../../../services/chat/replay-image-cache.service';
import { getImProductName } from '@config/app.config.helpers';

interface SessionListResponse {
  count?: number;
  next?: string | null;
  previous?: string | null;
  results?: unknown[];
}

interface TaskSessionListResponse {
  count?: number;
  next?: string | null;
  previous?: string | null;
  results?: TaskSession[];
}

/** 协同会话分类定义 */
interface TaskCategory {
  label: string;
  value: string;
  /** 查询参数 key（手动触发用 trigger，其余用 triggerSource） */
  paramKey: string;
  /** 查询参数 value */
  paramValue: string;
  sessions: TaskSession[];
  loading: boolean;
  loadingMore: boolean;
  hasMore: boolean;
  pageIndex: number;
  collapsed: boolean;
}

@Component({
  selector: 'app-agno-agent-sessions',
  templateUrl: './agno-agent-sessions.component.html',
  styleUrls: ['./agno-agent-sessions.component.less'],
})
export class AgnoAgentSessionsComponent implements OnInit, OnDestroy, AfterViewInit {
  state$ = this.chatState.state$;
  state = this.chatState.getState();
  private sessionStreamStore = inject(SessionStreamStore);
  private workflowStreamStore = inject(WorkflowStreamStore);
  private historySessionDemoStore = inject(HistorySessionDemoStore);
  private feedbackSnapshotCache = inject(FeedbackSnapshotCacheService);
  private destroy$ = new Subject<void>();
  pageSize = 10;
  pageIndex = 1;
  hasMore = false;
  loadingMore = false;
  private scrollThreshold = 80;
  private scrollHost: HTMLElement | null = null;
  private scrollBound = false;
  private scrollSub: import('rxjs').Subscription | null = null;

  // 协同会话 - 按触发来源分类
  taskCategories: TaskCategory[] = [
    {
      label: `${getImProductName()}触发`,
      value: 'im_chat',
      paramKey: 'trigger',
      paramValue: 'im_chat',
      sessions: [],
      loading: false,
      loadingMore: false,
      hasMore: false,
      pageIndex: 1,
      collapsed: false,
    },
    {
      label: '管线触发',
      value: 'api',
      paramKey: 'trigger',
      paramValue: 'api',
      sessions: [],
      loading: false,
      loadingMore: false,
      hasMore: false,
      pageIndex: 1,
      collapsed: false,
    },
    {
      label: '定时任务',
      value: 'celery',
      paramKey: 'trigger',
      paramValue: 'celery',
      sessions: [],
      loading: false,
      loadingMore: false,
      hasMore: false,
      pageIndex: 1,
      collapsed: false,
    },
    {
      label: '手动触发',
      value: 'manual',
      paramKey: 'trigger',
      paramValue: 'manual',
      sessions: [],
      loading: false,
      loadingMore: false,
      hasMore: false,
      pageIndex: 1,
      collapsed: false,
    },
    {
      label: 'Webhook触发',
      value: 'webhook',
      paramKey: 'trigger',
      paramValue: 'webhook',
      sessions: [],
      loading: false,
      loadingMore: false,
      hasMore: false,
      pageIndex: 1,
      collapsed: false,
    },
  ];
  isTaskSessionsLoading = false;
  taskPageSize = 10;
  taskContainerOverflows = false;

  // Tab 切换：本地 tab 状态优先，chatState.activeTab 仅在点击会话时更新（用于 URL 持久化）
  private _activeTab: 'recent' | 'task' = 'recent';
  get activeTab(): 'recent' | 'task' {
    return this._activeTab;
  }

  /** 协同会话是否全部分类都为空 */
  get isTaskCategoriesEmpty(): boolean {
    return this.taskCategories.every((cat) => cat.sessions.length === 0);
  }

  /** 当前用户是否有权删除协同会话（系统管理员或当前组管理员） */
  canDeleteTaskSession = false;

  // 多选状态
  /** 多选选中的 session ID 集合 */
  multiSelectIds = new Set<string>();
  /** 批量管理模式（由底部「批量管理」按钮显式开启，无需先有选中项） */
  batchMode = false;
  /** 最后一次单选操作的 session index（用于 Shift 连选） */
  private lastClickIndex = -1;
  /** 最大批量删除数量 */
  private readonly BATCH_DELETE_LIMIT = 50;

  // 会话搜索（服务端检索，search 参数）
  /** 搜索关键词 */
  searchKeyword = '';
  /** 搜索输入流，debounce 后触发服务端检索 */
  private searchInput$ = new Subject<string>();

  // 历史对话置顶（服务端，列表接口返回 pinned 字段）
  /** 已置顶的个人会话 sessionId 集合 */
  pinnedIds = new Set<string>();

  // 协同会话置顶（服务端）
  /** 已置顶的协同会话 sessionId 集合 */
  pinnedTaskIds = new Set<string>();

  // 历史项「...」更多菜单
  /** 当前更多菜单作用的个人会话 */
  moreMenuEntry: SessionEntry | null = null;
  /** 当前更多菜单作用的协同会话 */
  moreMenuTaskEntry: TaskSession | null = null;

  // 标题内联编辑
  /** 正在编辑标题的 sessionId（个人会话用） */
  editingTitleSessionId: string | null = null;
  /** 正在编辑标题的 TaskSession.id（协同会话用，entry.id 全局唯一） */
  editingTaskTitleItemId: number | null = null;
  /** 正在编辑标题的分类 index（协同会话用，个人会话为 -1） */
  editingTitleCategoryIndex: number = -1;
  /** 编辑中的临时标题值 */
  editingTitleValue = '';
  /** 标题保存中的 sessionId */
  savingTitleSessionId: string | null = null;

  // 右键菜单
  contextMenuVisible = false;
  contextMenuX = 0;
  contextMenuY = 0;
  contextMenuSessionId: string | null = null;
  contextMenuScope: 'private' | 'project' = 'private';
  private contextMenuCloseListener: (() => void) | null = null;

  // 自定义确认弹框
  @ViewChild('confirmModalTpl', { static: true }) confirmModalTpl!: TemplateRef<any>;
  confirmModalTitle = '';
  confirmModalContent = '';
  confirmModalOkText = '确认';
  confirmModalIcon = 'info-circle';
  confirmModalDanger = false;

  @ViewChild('scrollContainer', { static: false }) set scrollContainerRef(ref: ElementRef<HTMLElement> | null) {
    if (ref?.nativeElement) {
      // 滚动监听绑到外层可滚动祖先：PC 侧栏 / 移动端抽屉；列表自身不独立滚动
      const host = this.resolveScrollHost(ref.nativeElement);
      // 容器可能因 *ngIf 切换组/加载状态被重建，需要重新绑定
      if (this.scrollHost !== host) {
        this.scrollSub?.unsubscribe();
        this.scrollHost = host;
        this.scrollSub = fromEvent(this.scrollHost, 'scroll')
          .pipe(throttleTime(200, undefined, { leading: true, trailing: true }), takeUntil(this.destroy$))
          .subscribe(() => this.onScroll());
        this.scrollBound = true;
      }
    } else {
      // 容器被销毁
      this.scrollSub?.unsubscribe();
      this.scrollSub = null;
      this.scrollHost = null;
      this.scrollBound = false;
    }
  }

  /** PC：`.agno-sidebar__scroll`；移动端抽屉：`.mobile-drawer__sessions`（移动端无 sidebar） */
  private resolveScrollHost(from: HTMLElement): HTMLElement {
    const known = from.closest('.agno-sidebar__scroll, .mobile-drawer__sessions') as HTMLElement | null;
    if (known) return known;
    return from;
  }

  constructor(
    private chatState: AgentChatStateService,
    private modal: NzModalService,
    private message: NzMessageService,
    private router: Router,
    private userRole: UserRoleService,
    private route: ActivatedRoute,
    private multiAgentService: MultiAgentService,
    private elRef: ElementRef<HTMLElement>,
    private agentWsStream: AgentWsStreamService,
    private resourcePreviewService: ResourcePreviewService,
    private webSocketService: WebSocketService,
    private taskDashboardService: TaskDashboardService,
    private taskWsService: TaskDashboardWsService,
    private inputRef: AgentChatInputRefService,
    private replayImageCache: ReplayImageCacheService,
  ) {}

  /**
   * 上一次 state$ 发射时 chatState.activeTab 的值。
   * 仅当 chatState.activeTab 与上一次发射的值不同时，才同步到本地 _activeTab，
   * 避免 state$ 因其他字段（如 messages）频繁发射时错误覆盖本地状态。
   */
  private _prevChatActiveTab: 'recent' | 'task' = 'recent';

  ngOnInit(): void {
    // 搜索输入 debounce 后触发服务端检索当前 tab
    this.searchInput$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => this.applySearch());

    this.chatState.state$.pipe(takeUntil(this.destroy$)).subscribe((state) => {
      const prevSessionId = this.state.sessionId;
      this.state = state;
      const chatActiveTab = state.activeTab ?? 'recent';
      // 仅当 chatState.activeTab 与上一次发射的值不同时，才同步到本地 _activeTab。
      // 这确保：
      // 1. URL 带 tab=task 进入 / task-dashboard 点击卡片 → chatState.activeTab 变化 → 本地同步
      // 2. 用户手动切换 tab 后 state$ 因 messages 等字段发射 → chatState.activeTab 未变 → 不同步
      if (chatActiveTab !== this._prevChatActiveTab) {
        this._prevChatActiveTab = chatActiveTab;
        this._activeTab = chatActiveTab;
      }

      // sessionId 变化时，延迟一帧等 DOM 渲染后滚动到对应 item
      if (state.sessionId && state.sessionId !== prevSessionId) {
        this.scrollToActiveSession();
      }
    });

    this.userRole.selectTeamChange.pipe(takeUntil(this.destroy$)).subscribe((groupCode) => {
      if (groupCode) {
        // 切组场景：不自动选中 session，直接停留在新建会话空态；仅刷新列表。
        // 重置滚动位置和加载状态，确保新列表加载后滚动加载更多功能正常
        if (this.scrollHost) {
          this.scrollHost.scrollTop = 0;
        }
        this.searchKeyword = '';
        this.loadingMore = false;
        this.hasMore = false;
        this.loadSessions();
        this.loadTaskSessions();
        this.updateDeletePermission();
      }
    });

    // 初始化删除权限
    this.updateDeletePermission();

    // 监听协同会话移除事件（如 workflow error 时）
    this.chatState.taskSessionRemoved$.pipe(takeUntil(this.destroy$)).subscribe((sessionId) => {
      for (const cat of this.taskCategories) {
        cat.sessions = cat.sessions.filter((s) => s.sessionId !== sessionId);
      }
    });

    // 插件侧 openSession 请求：直接触发 selectSession，绕过仅改 URL 不刷新的问题
    // 插件会话默认走协同 tab（task），无个人 session
    this.chatState.pluginOpenSession$.pipe(takeUntil(this.destroy$)).subscribe(({ sessionId, tab }) => {
      const fromTab = tab === 'recent' ? 'recent' : 'task';
      this.selectSession(sessionId, fromTab);
    });

    // 超时操作后请求重载当前会话历史，刷新 runs 状态
    this.chatState.reloadSessionHistory$.pipe(takeUntil(this.destroy$)).subscribe((sessionId) => {
      if (sessionId && sessionId === this.chatState.getState().sessionId) {
        this.selectSession(sessionId, this._activeTab);
      }
    });

    // fork_session 成功：静默刷新列表并跳转到新 session
    this.chatState.sessionForked$.pipe(takeUntil(this.destroy$)).subscribe((event) => {
      this.reloadSessionsAfterForkAndSelect(event.sessionId, event.forkedFromSessionId);
    });

    // 监听新建协同会话事件，插入到手动触发分类的头部
    this.chatState.taskSessionAdded$.pipe(takeUntil(this.destroy$)).subscribe((event) => {
      const manualCat = this.taskCategories.find((c) => c.value === 'manual');
      if (!manualCat) return;
      const exists = manualCat.sessions.some((s) => s.sessionId === event.sessionId);
      if (!exists) {
        const now = typeof event.createdAt === 'number' ? new Date(event.createdAt * 1000).toISOString() : String(event.createdAt);
        manualCat.sessions = [
          {
            id: 0,
            sessionId: event.sessionId,
            title: event.sessionName,
            firstMessage: event.sessionName,
            userDisplayName: '',
            runId: null,
            agent: null,
            createdAt: now,
            updatedAt: now,
            deleted: false,
            taskType: '',
            sessionType: '',
            trigger: '',
            model: '',
            scope: 'project',
            status: 'running',
            lastActivity: {},
            triggerSource: '',
            endAt: null,
            user: 0,
            group: 0,
          },
          ...manualCat.sessions,
        ];
        // 确保手动触发分类展开
        manualCat.collapsed = false;
      }
    });

    // 监听 WS NewTaskStarted 事件，将新任务插入对应分类头部
    this.taskWsService.newTask$.pipe(takeUntil(this.destroy$)).subscribe((event) => {
      this.onNewTaskStarted(event);
    });
  }

  ngAfterViewInit(): void {}

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    this.unregisterContextMenuCloseListener();
  }

  private waitForWsConnectThenReconnect(sessionId: string, runId: string): void {
    // 如果已经连接，直接发送重连消息
    if (this.webSocketService.isConnected('chat')) {
      this.agentWsStream.reconnectSessionStream(sessionId, runId);
      return;
    }

    // 等待 WS 连接成功
    interval(100)
      .pipe(
        filter(() => this.webSocketService.isConnected('chat')),
        take(1),
        timeout(10000),
        takeUntil(this.destroy$)
      )
      .subscribe({
        next: () => {
          this.agentWsStream.reconnectSessionStream(sessionId, runId);
        },
        error: () => {
          console.warn('等待 WS 连接超时（10s），重连消息未发送', { sessionId, runId });
        },
      });
  }

  private mapResults(raw: unknown[]): SessionEntry[] {
    return Array.isArray(raw)
      ? raw.map((e) => {
          const entry = e as Record<string, unknown>;
          return {
            sessionId: (entry.sessionId ?? entry.session_id) as string,
            sessionName: (entry.title ?? entry.sessionName ?? entry.session_name) as string,
            createdAt: (entry.createdAt ?? entry.created_at) as number,
            updatedAt: (entry.updatedAt ?? entry.updated_at) as number | undefined,
            scope: (entry.scope ?? entry.visibility ?? 'private') as 'private' | 'project',
            pinned: !!(entry.isPinned ?? entry.pinned),
            trigger: (entry.trigger as string) || undefined,
            triggerSource: (entry.triggerSource ?? entry.trigger_source) as string || undefined,
          };
        })
      : [];
  }

  /** 标记个人会话列表是否已加载完成（用于判断两个列表是否都已就绪） */
  private recentSessionsLoaded = false;
  private taskSessionsLoaded = false;
  /**
   * 切组触发的 loadSessions 完成后，若 URL 无 ?session=，维持新建空态。
   */

  loadSessions(): void {
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode) return;
    this.pageIndex = 1;
    this.hasMore = false;
    this.pinnedIds = new Set<string>();
    this.chatState.setIsSessionsLoading(true);
    this.recentSessionsLoaded = false;
    const params: Record<string, unknown> = {
      groupName: groupCode,
      limit: this.pageSize,
      offset: (this.pageIndex - 1) * this.pageSize,
      pinFirst: true,
      scope: 'private',
    };
    const title = this.searchKeyword.trim();
    if (title) params['search'] = title;
    this.multiAgentService
      .getSessionList(params)
      .subscribe({
        next: (res: SessionListResponse) => {
          const data = this.mapResults(res.results ?? []);
          this.chatState.setSessions(data);
          this.syncPinnedIds(data);
          this.hasMore = !!res.next;
          this.recentSessionsLoaded = true;
          this.tryRestoreSession();
          // 首屏若未撑满容器且仍有更多数据，自动回填以保证可滚动加载
          this.backfillRecentSessions();
        },
        error: () => {
          this.chatState.setSessions([]);
          this.recentSessionsLoaded = true;
          this.tryRestoreSession();
        },
      })
      .add(() => this.chatState.setIsSessionsLoading(false));
  }

  /**
   * fork_session 成功后：静默拉取个人 + 协同会话列表，更新侧栏后跳转到新 session。
   * 不展示列表 loading，避免打断当前浏览。
   */
  private reloadSessionsAfterForkAndSelect(newSessionId: string, forkedFromSessionId?: string): void {
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode || !newSessionId.trim()) return;

    const title = this.searchKeyword.trim();
    const recentParams: Record<string, unknown> = {
      groupName: groupCode,
      limit: this.pageSize,
      offset: 0,
      pinFirst: true,
      scope: 'private',
    };
    if (title) recentParams['search'] = title;

    const recent$ = this.multiAgentService.getSessionList(recentParams).pipe(
      map((res: SessionListResponse) => ({
        sessions: this.mapResults(res.results ?? []),
        hasMore: !!res.next,
      })),
      catchError(() => of({ sessions: [] as SessionEntry[], hasMore: false }))
    );

    const taskRequests = this.taskCategories.map((cat) => {
      const filters: Record<string, string> = { pinFirst: 'true', scope: 'project' };
      filters[cat.paramKey] = cat.paramValue;
      if (title) filters['search'] = title;
      return this.taskDashboardService.getTaskSessions(groupCode, filters, this.taskPageSize, 0).pipe(
        map((res: TaskSessionListResponse) => ({
          cat,
          sessions: res.results ?? [],
          hasMore: !!res.next,
        })),
        catchError(() => of({ cat, sessions: [] as TaskSession[], hasMore: false }))
      );
    });

    forkJoin({
      recent: recent$,
      tasks: taskRequests.length ? forkJoin(taskRequests) : of([]),
    }).subscribe(({ recent, tasks }) => {
      this.chatState.setSessions(recent.sessions);
      this.syncPinnedIds(recent.sessions);
      this.pageIndex = 1;
      this.hasMore = recent.hasMore;
      this.recentSessionsLoaded = true;

      for (const item of tasks) {
        item.cat.sessions = item.sessions;
        item.cat.hasMore = item.hasMore;
        item.cat.pageIndex = 1;
        this.syncTaskPinnedIds(item.sessions);
      }
      this.taskSessionsLoaded = true;

      let tab: 'recent' | 'task' | undefined;
      if (recent.sessions.some((s) => s.sessionId === newSessionId)) {
        tab = 'recent';
      } else {
        for (const item of tasks) {
          if (item.sessions.some((s) => s.sessionId === newSessionId)) {
            tab = 'task';
            break;
          }
        }
      }

      if (!tab && forkedFromSessionId) {
        const sourceEntry = recent.sessions.find((s) => s.sessionId === forkedFromSessionId);
        if (sourceEntry?.scope === 'project') {
          tab = 'task';
        } else if (sourceEntry) {
          tab = 'recent';
        }
      }
      if (!tab) {
        tab = this.chatState.getState().activeTab === 'task' ? 'task' : 'recent';
      }

      this.selectSession(newSessionId, tab);
    });
  }

  /**
   * 分享链接打开时，session 不在当前列表中：
   * 1. 请求 /agent/chat-session/runs?session_id=xxx&share_token=xxx
   * 2. 接口返回 dict { title, sessionId, data }，其中 data 为普通 runs 数据
   * 3. 在列表顶部插入一条临时 session 条目
   * 4. 使用 data 渲染会话详情并定位到该 session
   */
  private loadSharedSession(sessionId: string, shareToken: string, groupCode: string, existingSessions: SessionEntry[]): void {
    this.chatState.setIsSessionHistoryLoading(true);
    forkJoin({
      res: this.multiAgentService.getSharedSessionDetail(sessionId, shareToken, groupCode),
      meta: this.multiAgentService.getSessionMeta(sessionId, groupCode, shareToken),
    }).subscribe({
      next: ({ res, meta }: { res: any; meta: SessionMeta | null }) => {
        // 接口返回 dict：{ title, sessionId, data: [...runs] }
        const sharedTitle = res?.title ?? res?.sessionName ?? meta?.title ?? '分享的会话';
        const sharedSessionId = res?.sessionId ?? sessionId;
        const runsData = res?.data ?? res;

        // 在列表顶部插入临时 session 条目，记住 shareToken 供后续切换时使用
        const sharedEntry: SessionEntry = {
          sessionId: sharedSessionId,
          sessionName: sharedTitle,
          createdAt: Date.now(),
          scope: 'private',
          shareToken,
        };
        this.chatState.setSessions([sharedEntry, ...existingSessions]);

        // 使用 runs 数据渲染会话详情
        this.workflowStreamStore.setActiveSession(sharedSessionId);
        this.chatState.setSessionId(sharedSessionId);
        this.chatState.update({
          imGroup: meta?.imGroup ?? null,
          redmineUrl: meta?.redmineUrl ?? '',
          redmineIssueId: meta?.redmineIssueId ?? '',
          sessionAsyncTasks: meta ? meta.asyncJobs : resolveSessionAsyncTasks(res),
        });
        if (meta?.groupName) {
          this.chatState.setActiveSessionGroup(meta.groupName);
        }
        this.sessionStreamStore.setHistoryRunningRun(sharedSessionId, null);
        this.historySessionDemoStore.setSessionRunsFromResponse(sharedSessionId, runsData);
        this.feedbackSnapshotCache.stashHistory(sharedSessionId, runsData);

        const workflowMessages = workflowRunsToMessages(runsData, sharedSessionId, {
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
        applySessionPlatformStatus(workflowMessages, meta?.platformStatus);

        this.sessionStreamStore.setSessionHistory(sharedSessionId, workflowMessages);
        this.workflowStreamStore.setSessionWorkflowHistory(
          sharedSessionId,
          workflowMessages
            .filter(
              (message) => message.messageType === 'workflow' && !!message.workflowTimeline && message.workflowTimeline.status !== 'running'
            )
            .map((message) => message.workflowTimeline!)
        );

        this.chatState.setIsSessionHistoryLoading(false);

        // 更新 URL（移除 share_token 参数，保持干净的 session URL）
        this.router.navigate(['/'], {
          queryParams: { session: sharedSessionId },
          replaceUrl: true,
        });

        // 附件列表单独请求
        this.multiAgentService.getSessionAttachments(sharedSessionId, groupCode, shareToken).subscribe({
          next: (items) => {
            const list = Array.isArray(items) ? items : [];
            const byRun = groupSessionAttachmentsByRunId(list);
            this.sessionStreamStore.mergeHistoryAttachments(sharedSessionId, byRun);
          },
          error: () => {},
        });

        // skill 列表
        this.multiAgentService.getSessionFunction(sharedSessionId, groupCode, shareToken).subscribe({
          next: (fnRes) => {
            const byRun = groupSessionSkillsByRunId(fnRes);
            this.sessionStreamStore.mergeHistoryRunSkills(sharedSessionId, byRun);
            this.sessionStreamStore.mergeHistoryRunWorkers(sharedSessionId, groupSessionWorkersByRunId(fnRes));
            this.sessionStreamStore.mergeHistoryRunCreatedBy(sharedSessionId, groupCreatedByUsernameByRunId(fnRes));
          },
          error: () => {},
        });
      },
      error: () => {
        this.chatState.setIsSessionHistoryLoading(false);
        this.message.error('分享的会话加载失败，可能链接已失效');
        this.newChat();
      },
    });
  }
  // ========== 协同会话 ==========

  loadTaskSessions(): void {
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode) return;
    this.isTaskSessionsLoading = true;
    this.taskContainerOverflows = false;
    this.taskSessionsLoaded = false;
    this.pinnedTaskIds = new Set<string>();

    let loadedCount = 0;
    const totalCategories = this.taskCategories.length;
    const title = this.searchKeyword.trim();

    for (const cat of this.taskCategories) {
      cat.pageIndex = 1;
      cat.hasMore = false;
      cat.sessions = [];
      cat.loading = true;

      const filters: Record<string, string> = { pinFirst: 'true', scope: 'project' };
      filters[cat.paramKey] = cat.paramValue;
      if (title) filters['search'] = title;

      this.taskDashboardService
        .getTaskSessions(groupCode, filters, this.taskPageSize, 0)
        .subscribe({
          next: (res: TaskSessionListResponse) => {
            cat.sessions = res.results ?? [];
            cat.hasMore = !!res.next;
            this.syncTaskPinnedIds(cat.sessions);
          },
          error: () => {
            cat.sessions = [];
          },
        })
        .add(() => {
          cat.loading = false;
          loadedCount++;
          if (loadedCount === totalCategories) {
            this.isTaskSessionsLoading = false;
            this.taskSessionsLoaded = true;
            requestAnimationFrame(() => this.checkTaskContainerOverflow());
            this.tryRestoreSession();
          }
        });
    }
  }

  selectTaskSession(entry: TaskSession): void {
    this.chatState.update({
      sessionTitle: entry.title || entry.firstMessage || null,
      sessionTrigger: entry.trigger || '',
      sessionTriggerSource: entry.triggerSource || '',
    });
    this.selectSession(entry.sessionId, 'task');
  }

  /** 刷新指定分类：清空已加载列表，重新拉取第一页 */
  refreshCategorySessions(cat: TaskCategory, event?: Event): void {
    if (event) {
      event.stopPropagation();
    }
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode || cat.loading || cat.loadingMore) return;

    for (const s of cat.sessions) {
      this.pinnedTaskIds.delete(s.sessionId);
    }
    this.pinnedTaskIds = new Set(this.pinnedTaskIds);

    cat.pageIndex = 1;
    cat.hasMore = false;
    cat.sessions = [];
    cat.collapsed = false;
    cat.loading = true;

    const filters: Record<string, string> = { pinFirst: 'true', scope: 'project' };
    filters[cat.paramKey] = cat.paramValue;
    const title = this.searchKeyword.trim();
    if (title) filters['search'] = title;

    this.taskDashboardService
      .getTaskSessions(groupCode, filters, this.taskPageSize, 0)
      .subscribe({
        next: (res: TaskSessionListResponse) => {
          cat.sessions = res.results ?? [];
          cat.hasMore = !!res.next;
          this.syncTaskPinnedIds(cat.sessions);
          requestAnimationFrame(() => this.checkTaskContainerOverflow());
        },
        error: () => {
          cat.sessions = [];
          cat.hasMore = false;
        },
      })
      .add(() => (cat.loading = false));
  }

  /** 加载指定分类的下一页 */
  loadMoreCategorySessions(cat: TaskCategory, event?: Event): void {
    if (event) {
      event.stopPropagation();
    }
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode || !cat.hasMore || cat.loadingMore || cat.loading) return;
    cat.loadingMore = true;

    const filters: Record<string, string> = { pinFirst: 'true', scope: 'project' };
    filters[cat.paramKey] = cat.paramValue;
    const title = this.searchKeyword.trim();
    if (title) filters['search'] = title;

    this.taskDashboardService
      .getTaskSessions(groupCode, filters, this.taskPageSize, cat.pageIndex * this.taskPageSize)
      .subscribe({
        next: (res: TaskSessionListResponse) => {
          cat.sessions = [...cat.sessions, ...(res.results ?? [])];
          cat.hasMore = !!res.next;
          cat.pageIndex += 1;
          this.syncTaskPinnedIds(res.results ?? []);
          requestAnimationFrame(() => this.checkTaskContainerOverflow());
        },
        error: () => {},
      })
      .add(() => (cat.loadingMore = false));
  }

  /** 切换分类展开/收起，空分类不可展开 */
  toggleCategory(cat: TaskCategory): void {
    if (!cat.loading && cat.sessions.length === 0) return;
    cat.collapsed = !cat.collapsed;
  }

  /** 处理 WS NewTaskStarted 事件，插入到对应 trigger 分类头部 */
  private onNewTaskStarted(event: NewTaskStartedEvent): void {
    const cat = this.taskCategories.find((c) => c.value === event.trigger);
    if (!cat) return;

    // 避免重复插入
    if (cat.sessions.some((s) => s.sessionId === event.sessionId)) return;

    const newSession: TaskSession = {
      id: Date.now(),
      sessionId: event.sessionId,
      title: event.title,
      firstMessage: event.title,
      userDisplayName: event.userDisplayName,
      runId: null,
      agent: null,
      createdAt: event.createdAt,
      updatedAt: event.createdAt,
      deleted: false,
      taskType: '',
      sessionType: 'workflow',
      trigger: event.trigger,
      model: '',
      scope: event.scope,
      status: event.status,
      lastActivity: event.lastActivity,
      triggerSource: event.triggerSource,
      endAt: null,
      user: 0,
      group: 0,
    };

    cat.sessions = [newSession, ...cat.sessions];
    cat.collapsed = false;
  }

  // ========== 会话恢复 ==========

  /**
   * 两个列表都加载完成后，统一判断 URL 中的 session 应该从哪个列表恢复。
   * 解决竞态问题：避免一个列表先返回时误杀属于另一个列表的 session。
   */
  private tryRestoreSession(): void {
    // 必须两个列表都加载完才能判断
    if (!this.recentSessionsLoaded || !this.taskSessionsLoaded) return;

    const sessionId = this.route.snapshot.queryParamMap.get('session');
    if (!sessionId) {
      // URL 无 session：维持新建空态
      return;
    }

    // 如果该 session 的聊天历史已经加载过（比如另一个列表先触发了 selectSession），跳过
    const key = toSessionKey(sessionId);
    const hasHistory = !!this.sessionStreamStore.historyBySession()[key]?.length;
    if (hasHistory) return;

    const shareToken = this.route.snapshot.queryParamMap.get('share_token');
    const groupCode = this.userRole.getSelectTeam();
    const recentSessions = this.chatState.getState().sessions ?? [];

    // 1. 分享链接：session 不在列表中，通过 share_token 获取详情
    if (shareToken) {
      this.loadSharedSession(sessionId, shareToken, groupCode, recentSessions);
      return;
    }

    // 2. 非分享链接：通过详情接口首个 run.scope 判断会话归属（private=个人，project=协同）
    // 协同会话不在个人列表里，刷新后 sessionTitle 为空；有标题时补上，没有标题时顶栏仍显示操作按钮
    const taskEntry = this.findLoadedTaskSession(sessionId);
    if (taskEntry) {
      this.chatState.update({
        sessionTitle: taskEntry.title || taskEntry.firstMessage || null,
        sessionTrigger: taskEntry.trigger || '',
        sessionTriggerSource: taskEntry.triggerSource || '',
      });
    }
    this.selectSession(sessionId, taskEntry ? 'task' : undefined, true);
  }

  private findLoadedTaskSession(sessionId: string): TaskSession | undefined {
    for (const category of this.taskCategories) {
      const found = category.sessions.find((session) => session.sessionId === sessionId);
      if (found) return found;
    }
    return undefined;
  }

  // ========== 个人会话 ==========

  newChat(): void {
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.workflowStreamStore.setActiveSession(null);
    this.inputRef.resetForNewChat();
    this.inputRef.inputMessage = '';
    const currentParams = { ...this.route.snapshot.queryParams };
    delete currentParams.session;
    this.router.navigate(['/'], {
      queryParams: currentParams,
      replaceUrl: true,
    });
  }
  switchTab(tab: 'recent' | 'task'): void {
    this._activeTab = tab;
    this._prevChatActiveTab = tab;
    this.chatState.update({ activeTab: tab });
    this.clearMultiSelect();
    if (this.scrollHost) {
      this.scrollHost.scrollTop = 0;
    }
    // 切到带搜索关键词的 tab 时，按服务端检索刷新该 tab 列表
    if (this.searchKeyword.trim()) {
      if (tab === 'recent') {
        this.loadSessions();
      } else {
        this.loadTaskSessions();
      }
    }
  }

  private checkTaskContainerOverflow(): void {
    const el = this.scrollHost;
    if (!el) return;
    this.taskContainerOverflows = el.scrollHeight > el.clientHeight;
  }

  /** 滚动到当前选中的 session item，使其可见 */
  private scrollToActiveSession(): void {
    // 延迟两帧确保 DOM 已渲染（tab 切换 + 列表渲染）
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        const container = this.scrollHost;
        if (!container) return;
        const activeEl = container.querySelector('.agno-session-item--selected') as HTMLElement;
        if (!activeEl) return;
        activeEl.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
      });
    });
  }

  private onScroll(): void {
    const el = this.scrollHost || this.elRef.nativeElement.parentElement || this.elRef.nativeElement;
    if (!el) return;

    if (this.activeTab === 'recent') {
      if (!this.hasMore || this.loadingMore) return;
      const { scrollTop, clientHeight, scrollHeight } = el;
      if (scrollTop + clientHeight >= scrollHeight - this.scrollThreshold) this.loadMore();
    } else {
      // 协同会话滚动到底部不自动加载（改为每个分类单独点击加载更多）
    }
  }

  loadMore(): void {
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode || !this.hasMore || this.loadingMore) return;
    this.loadingMore = true;
    // offset 以当前已加载数量为准，避免删除后用 pageIndex*pageSize 跳过/漏取记录
    const params: Record<string, unknown> = {
      groupName: groupCode,
      limit: this.pageSize,
      offset: this.chatState.getState().sessions?.length ?? 0,
      pinFirst: true,
      scope: 'private',
    };
    const title = this.searchKeyword.trim();
    if (title) params['search'] = title;
    this.multiAgentService
      .getSessionList(params)
      .subscribe({
        next: (res: SessionListResponse) => {
          const data = this.mapResults(res.results ?? []);
          this.chatState.setSessions((prev) => [...(prev ?? []), ...data]);
          this.syncPinnedIds(data);
          this.hasMore = !!res.next && data.length > 0;
          this.pageIndex += 1;
          // 若仍未撑满容器且有更多数据，继续回填
          this.backfillRecentSessions();
        },
        error: () => {},
      })
      .add(() => (this.loadingMore = false));
  }

  /**
   * recent tab 回填：列表未撑满滚动容器（无法触发滚动加载）且仍有更多数据时，
   * 自动拉取下一页，直至撑满或无更多数据。解决"删到只剩少量、容器不溢出导致
   * 滚动加载失效"的问题。
   */
  private backfillRecentSessions(): void {
    if (this.activeTab !== 'recent') return;
    if (!this.hasMore || this.loadingMore) return;
    requestAnimationFrame(() => {
      const el = this.scrollHost;
      if (!el) return;
      const canScroll = el.scrollHeight > el.clientHeight + this.scrollThreshold;
      if (!canScroll && this.hasMore && !this.loadingMore) {
        this.loadMore();
      }
    });
  }

  selectSession(sessionId: string, fromTab?: 'recent' | 'task', fromUrl = false): void {
    const currentSessionId = this.chatState.getState().sessionId;
    if (currentSessionId && currentSessionId !== sessionId) {
      this.resourcePreviewService.closePreview();
    }

    // 更新 tab 状态：点击会话时才更新 chatState.activeTab（影响 URL）
    let tab = fromTab ?? this._activeTab;
    this._activeTab = tab;
    this._prevChatActiveTab = tab;
    this.chatState.update({ activeTab: tab });

    // 检查该 session 是否绑定了 shareToken（分享会话）
    const sessionEntry = this.chatState.getState().sessions?.find((s) => s.sessionId === sessionId);
    const shareToken = sessionEntry?.shareToken;

    //加载历史会话详情
    const groupCode = this.userRole.getSelectTeam();
    this.chatState.setIsSessionHistoryLoading(true);

    // 分享会话使用带 shareToken 的接口，返回 dict { title, sessionId, data }
    const detail$ = shareToken
      ? this.multiAgentService.getSharedSessionDetail(sessionId, shareToken, groupCode)
      : this.multiAgentService.getSessionDetail(sessionId, groupCode);

    forkJoin({
      res: detail$,
      meta: this.multiAgentService.getSessionMeta(sessionId, groupCode, shareToken),
    }).subscribe({
      next: ({ res, meta }) => {
        // 分享会话返回 dict，runs 数据在 data 字段；普通会话直接就是 runs list
        const runsData = shareToken ? (res?.data ?? res) : res;

        this.workflowStreamStore.setActiveSession(sessionId);
        this.chatState.setSessionId(sessionId);

        // 从 runs 数据中提取 session 所属 group
        const sessionGroup = meta?.groupName || this.extractGroupFromRuns(runsData);
        this.chatState.setActiveSessionGroup(sessionGroup || groupCode || null);

        this.chatState.update({
          imGroup: meta ? meta.imGroup : this.extractImGroupFromRuns(runsData),
          redmineUrl: meta?.redmineUrl ?? '',
          redmineIssueId: meta?.redmineIssueId ?? '',
          sessionAsyncTasks: meta ? meta.asyncJobs : resolveSessionAsyncTasks(res),
        });

        // 从 runs 数据中提取 trigger_source（首个含此字段的 run item）
        const triggerSource = this.extractTriggerSourceFromRuns(runsData);
        if (triggerSource) {
          this.chatState.update({ sessionTriggerSource: triggerSource });
        }

        // 从 runs 数据中提取 trigger（首个含此字段的 run item）
        const trigger = this.extractTriggerFromRuns(runsData);
        if (trigger) {
          this.chatState.update({ sessionTrigger: trigger });
        }

        // 没有 run：留在会话页并用系统提示代替首页空态，输入框按只读隐藏
        if (!Array.isArray(runsData) || runsData.length === 0) {
          this.chatState.setReadonlySessionHint('此会话无数据，仅供查看');
          this.sessionStreamStore.setHistoryRunningRun(sessionId, null);
          this.sessionStreamStore.setSessionSystemMessage(sessionId, '此会话无数据，仅供查看');
          this.workflowStreamStore.setSessionWorkflowHistory(sessionId, []);
          this.chatState.setIsSessionHistoryLoading(false);
          this.router.navigate(['/'], {
            queryParams: this.chatState.getQueryParams(),
            replaceUrl: true,
          });
          return;
        }

        // 通过 URL 直接跳转且非分享会话：根据详情首个 run.scope 修正 tab，再检查会话归属
        if (fromUrl && !shareToken) {
          const scopeTab = scopeToSessionTab(meta?.scope) ?? this.resolveTabFromRunsScope(runsData);
          if (scopeTab && scopeTab !== tab) {
            tab = scopeTab;
            this._activeTab = scopeTab;
            this._prevChatActiveTab = scopeTab;
            this.chatState.update({ activeTab: scopeTab });
          }
          const hint = this.checkSessionOwnership(runsData, tab);
          this.chatState.setReadonlySessionHint(hint);
        }
        this.sessionStreamStore.setHistoryRunningRun(sessionId, null);
        this.historySessionDemoStore.setSessionRunsFromResponse(sessionId, runsData);
        this.feedbackSnapshotCache.stashHistory(sessionId, runsData);

        const workflowMessages = workflowRunsToMessages(runsData, sessionId, {
          imageCache: this.replayImageCache,
          onLatestRunningRun: (runningSessionId, runningRunId) => {
            this.sessionStreamStore.setHistoryRunningRun(runningSessionId, runningRunId);
            this.sessionStreamStore.bindRunSession(runningRunId, runningSessionId);
            // 等待 WS 连接成功后再发送重连消息
            this.waitForWsConnectThenReconnect(runningSessionId, runningRunId);
          },
          onReviewRun: (reviewSessionId, reviewRunId) => {
            this.waitForWsConnectThenReconnect(reviewSessionId, reviewRunId);
          },
        });
        applySessionPlatformStatus(workflowMessages, meta?.platformStatus);

        this.sessionStreamStore.setSessionHistory(sessionId, workflowMessages);
        this.workflowStreamStore.setSessionWorkflowHistory(
          sessionId,
          workflowMessages
            .filter(
              (message) => message.messageType === 'workflow' && !!message.workflowTimeline && message.workflowTimeline.status !== 'running'
            )
            .map((message) => message.workflowTimeline!)
        );

        this.chatState.setIsSessionHistoryLoading(false);
        this.router.navigate(['/'], {
          queryParams: this.chatState.getQueryParams(),
          replaceUrl: true,
        });

        // 附件列表单独请求，失败不影响历史消息展示
        this.multiAgentService.getSessionAttachments(sessionId, groupCode, shareToken).subscribe({
          next: (items) => {
            const list = Array.isArray(items) ? items : [];
            const byRun = groupSessionAttachmentsByRunId(list);
            this.sessionStreamStore.mergeHistoryAttachments(sessionId, byRun);
          },
          error: () => {},
        });

        // 与 workflow run 绑定的 skill 列表，失败不影响历史消息展示
        this.multiAgentService.getSessionFunction(sessionId, groupCode, shareToken).subscribe({
          next: (fnRes) => {
            const byRun = groupSessionSkillsByRunId(fnRes);
            this.sessionStreamStore.mergeHistoryRunSkills(sessionId, byRun);
            this.sessionStreamStore.mergeHistoryRunWorkers(sessionId, groupSessionWorkersByRunId(fnRes));
            this.sessionStreamStore.mergeHistoryRunCreatedBy(sessionId, groupCreatedByUsernameByRunId(fnRes));
          },
          error: () => {},
        });
      },
      error: (err) => {
        const msg = resolveSessionRunsErrorMessage(err);
        this.chatState.setIsSessionHistoryLoading(false);
        this.sessionStreamStore.setHistoryRunningRun(sessionId, null);
        this.sessionStreamStore.setSessionSystemMessage(sessionId, msg);
        this.message.error(msg);
        this.router.navigate(['/'], {
          queryParams: this.chatState.getQueryParams(),
          replaceUrl: true,
        });
      },
    });
  }

  private resolveTabFromRunsScope(runsData: unknown): 'recent' | 'task' | undefined {
    const runs = Array.isArray(runsData) ? runsData : [];
    if (runs.length === 0) {
      return undefined;
    }

    const firstRun = runs[0] as Record<string, unknown>;
    const scope = String(firstRun?.['scope'] ?? '')
      .trim()
      .toLowerCase();

    if (scope === 'private') {
      return 'recent';
    }
    if (scope === 'project') {
      return 'task';
    }
    return undefined;
  }

  /**
   * 检查会话归属，返回只读提示文案；返回 null 表示当前用户可正常操作。
   *
   * 对于知识库审核 session（含 status=REVIEW 的 run）：
   * - 使用 run 上的 group_name 判断组归属
   * - 使用 shared_usernames 判断用户是否有审核权限
   *
   * 对于普通 session：
   * - userId 格式：groupname_username（如 "_demogroup_demo.user@example.com"）
   * - 个人会话：组和用户都一致才可操作
   * - 协同会话：组一致即可操作
   */
  private checkSessionOwnership(runsData: unknown, tab: 'recent' | 'task'): string | null {
    const runs = Array.isArray(runsData) ? runsData : [];
    if (runs.length === 0) {
      return '此会话无数据，仅供查看';
    }

    // 检查是否为知识库审核 session（含 status=REVIEW 的 run）
    const reviewRun = runs.find(
      (r: any) => r.status === 'REVIEW' && (r.content_type === 'knowledge-review' || r.contentType === 'knowledge-review')
    );
    if (reviewRun) {
      return this.checkReviewSessionOwnership(reviewRun, tab);
    }

    const rawUserId: string = ((runs[0] as Record<string, unknown>)?.userId as string) ?? '';
    if (!rawUserId) {
      return '此会话仅供查看';
    }

    // userId 格式为 groupname_username
    // 除 _demo 外，groupname 中不含 '_'，可用第一个 '_' 分割；_demo 需特殊处理
    const currentGroup = this.userRole.getSelectTeam() ?? '';
    let sessionGroupName = '';
    let sessionUsername = '';

    if (rawUserId.startsWith('_demo_')) {
      sessionGroupName = '_demo';
      sessionUsername = rawUserId.substring('_demo_'.length);
    } else {
      const firstIdx = rawUserId.indexOf('_');
      if (firstIdx <= 0) {
        return '此会话仅供查看';
      }
      sessionGroupName = rawUserId.substring(0, firstIdx);
      sessionUsername = rawUserId.substring(firstIdx + 1);
    }

    const currentUsername = this.userRole.userInfo?.email ?? '';
    const groupMatch = sessionGroupName === currentGroup;
    const userMatch = sessionUsername === currentUsername;

    if (tab === 'task') {
      // 协同会话：组一致即可操作
      if (groupMatch) return null;
      return `此会话属于项目组「${sessionGroupName}」，仅供查看`;
    } else {
      // 个人会话：组和用户都一致才可操作
      if (groupMatch && userMatch) return null;
      return `此会话属于项目组「${sessionGroupName}」用户「${sessionUsername}」，仅供查看`;
    }
  }

  /**
   * 知识库审核 session 的归属判断：
   * 1. group_name 必须匹配当前组
   * 2. 无论个人会话还是协同会话，都需要检查 shared_usernames
   *    当前用户 email 前缀必须在 shared_usernames 中
   */
  private checkReviewSessionOwnership(reviewRun: any, tab: 'recent' | 'task'): string | null {
    const currentGroup = (this.userRole.getSelectTeam() ?? '').trim();
    const reviewGroup = (reviewRun.group_name ?? reviewRun.groupName ?? '').trim();

    // 组不匹配
    if (reviewGroup && reviewGroup !== currentGroup) {
      return `此审核会话属于项目组「${reviewGroup}」，仅供查看`;
    }

    // 无论个人还是协同，审核 session 都需要检查 shared_usernames
    const sharedUsernames: string[] = Array.isArray(reviewRun.shared_usernames ?? reviewRun.sharedUsernames)
      ? (reviewRun.shared_usernames ?? reviewRun.sharedUsernames)
      : [];

    if (sharedUsernames.length === 0) {
      // 没有限制则允许
      return null;
    }

    // 提取当前用户 email 前缀
    const currentEmail = this.userRole.userInfo?.email ?? '';
    const currentPrefix = currentEmail.includes('@') ? currentEmail.split('@')[0] : currentEmail;

    if (sharedUsernames.includes(currentPrefix)) {
      return null;
    }

    return '您不具备审核权限';
  }

  /**
   * 从 runs 数据中提取 session 所属的 group。
   * 通过解析 runs[0].userId（格式：groupname_username）获取。
   */
  private extractGroupFromRuns(runsData: unknown): string | null {
    const runs = Array.isArray(runsData) ? runsData : [];
    if (runs.length === 0) {
      return null;
    }

    const rawUserId: string = ((runs[0] as Record<string, unknown>)?.userId as string) ?? '';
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

  /** 从 runs 数据中提取首个 run item 的 ImGroup 字段 */
  private extractImGroupFromRuns(runsData: unknown): { imGroupId: string; groupName: string; status: string } | null {
    const runs = Array.isArray(runsData) ? runsData : [];
    for (const run of runs) {
      const item = run as Record<string, unknown>;
      const pg = item['imGroup'];
      if (pg && typeof pg === 'object') {
        const obj = pg as Record<string, unknown>;
        const imGroupId = obj['imGroupId'];
        if (typeof imGroupId === 'string' && imGroupId) {
          return {
            imGroupId: imGroupId,
            groupName: typeof obj['groupName'] === 'string' ? obj['groupName'] : '',
            status: typeof obj['status'] === 'string' ? obj['status'] : 'active',
          };
        }
      }
    }
    return null;
  }

  /** 从 runs 数据中提取首个含 triggerSource / trigger_source 字段的值 */
  private extractTriggerSourceFromRuns(runsData: unknown): string {
    const runs = Array.isArray(runsData) ? runsData : [];
    for (const run of runs) {
      const item = run as Record<string, unknown>;
      const ts = (item['triggerSource'] ?? item['trigger_source']) as string | undefined;
      if (typeof ts === 'string' && ts.trim()) return ts.trim();
    }
    return '';
  }

  /** 从 runs 数据中提取首个含 trigger 字段的值 */
  private extractTriggerFromRuns(runsData: unknown): string {
    const runs = Array.isArray(runsData) ? runsData : [];
    for (const run of runs) {
      const item = run as Record<string, unknown>;
      const t = item['trigger'] as string | undefined;
      if (typeof t === 'string' && t.trim()) return t.trim();
    }
    return '';
  }

  isSessionChatRunning(sessionId: string | null | undefined): boolean {
    if (!sessionId || !sessionId.trim()) return false;

    const key = toSessionKey(sessionId);
    const inflightCount = (this.sessionStreamStore.inflightBySession()[key] ?? []).length;
    const hasHistoryRunning = !!this.sessionStreamStore.historyRunningRunIdBySession()[key];

    return inflightCount > 0 || hasHistoryRunning;
  }

  // ========== 右键菜单 ==========

  /** 处理 session item 的点击事件（含多选逻辑） */
  onSessionItemClick(event: MouseEvent, entry: SessionEntry, index: number): void {
    const sessionId = entry.sessionId;
    const isCtrl = event.ctrlKey || event.metaKey;
    const isShift = event.shiftKey;

    // 批量管理模式：普通点击即切换选中
    if (this.batchMode && !isShift) {
      event.preventDefault();
      this.toggleSelect(sessionId);
      this.lastClickIndex = index;
      return;
    }

    if (isCtrl) {
      // Ctrl+Click: 切换单个选中
      event.preventDefault();
      if (this.multiSelectIds.has(sessionId)) {
        this.multiSelectIds.delete(sessionId);
      } else {
        this.multiSelectIds.add(sessionId);
      }
      this.lastClickIndex = index;
      return;
    }

    if (isShift && this.lastClickIndex >= 0) {
      // Shift+Click: 连选
      event.preventDefault();
      const list = this.getVisibleSessionList();
      const start = Math.min(this.lastClickIndex, index);
      const end = Math.max(this.lastClickIndex, index);
      for (let i = start; i <= end; i++) {
        if (list[i]) {
          this.multiSelectIds.add(list[i].sessionId);
        }
      }
      return;
    }

    // 普通点击: 清空多选 + 切换会话
    this.clearMultiSelect();
    this.lastClickIndex = index;
    this.chatState.update({
      sessionTitle: null,
      sessionTrigger: entry.trigger || '',
      sessionTriggerSource: entry.triggerSource || '',
    });
    this.selectSession(sessionId);
  }

  /** 处理协同会话 item 的点击事件（含多选逻辑） */
  onTaskSessionItemClick(event: MouseEvent, entry: TaskSession, index: number): void {
    const sessionId = entry.sessionId;
    const isCtrl = event.ctrlKey || event.metaKey;
    const isShift = event.shiftKey;

    // 批量管理模式：普通点击即切换选中
    if (this.batchMode && !isShift) {
      event.preventDefault();
      this.toggleSelect(sessionId);
      this.lastClickIndex = index;
      return;
    }

    if (isCtrl) {
      event.preventDefault();
      if (this.multiSelectIds.has(sessionId)) {
        this.multiSelectIds.delete(sessionId);
      } else {
        this.multiSelectIds.add(sessionId);
      }
      this.lastClickIndex = index;
      return;
    }

    if (isShift && this.lastClickIndex >= 0) {
      event.preventDefault();
      const list = this.getVisibleTaskSessionList();
      const start = Math.min(this.lastClickIndex, index);
      const end = Math.max(this.lastClickIndex, index);
      for (let i = start; i <= end; i++) {
        if (list[i]) {
          this.multiSelectIds.add(list[i].sessionId);
        }
      }
      return;
    }

    // 普通点击: 清空多选 + 切换会话
    this.clearMultiSelect();
    this.lastClickIndex = index;
    this.selectTaskSession(entry);
  }

  /** 获取当前个人会话 tab 的可见列表（供 Shift 连选计算范围） */
  private getVisibleSessionList(): SessionEntry[] {
    return this.displaySessions;
  }

  /** 获取协同会话 tab 的扁平化列表（供 Shift 连选计算范围） */
  private getVisibleTaskSessionList(): TaskSession[] {
    const list: TaskSession[] = [];
    for (const cat of this.taskCategories) {
      if (!cat.collapsed) {
        list.push(...this.filterTaskSessions(cat.sessions));
      }
    }
    return list;
  }

  /** 清空多选集合 */
  clearMultiSelect(): void {
    this.multiSelectIds = new Set<string>();
    this.lastClickIndex = -1;
    this.batchMode = false;
  }

  /** 判断是否处于多选模式（批量管理按钮开启 或 已有选中项） */
  get isMultiSelectMode(): boolean {
    return this.batchMode || this.multiSelectIds.size > 0;
  }

  /** 开启批量管理模式 */
  enterBatchMode(): void {
    if (this.activeTab === 'task' && !this.canDeleteTaskSession) return;
    this.batchMode = true;
  }

  /** 退出批量管理模式 */
  exitBatchMode(): void {
    this.clearMultiSelect();
  }

  /** 切换单个会话的选中状态 */
  toggleSelect(sessionId: string): void {
    if (this.multiSelectIds.has(sessionId)) {
      this.multiSelectIds.delete(sessionId);
    } else {
      this.multiSelectIds.add(sessionId);
    }
    this.multiSelectIds = new Set(this.multiSelectIds);
  }

  // ========== 会话搜索（服务端检索） ==========

  /** 输入框变化时推入 debounce 流 */
  onSearchInput(value: string): void {
    this.searchKeyword = value;
    this.searchInput$.next(value);
  }

  /** 触发当前 tab 的服务端检索 */
  private applySearch(): void {
    if (this.scrollHost) {
      this.scrollHost.scrollTop = 0;
    }
    this.loadingMore = false;
    this.hasMore = false;
    if (this.activeTab === 'recent') {
      this.loadSessions();
    } else {
      this.loadTaskSessions();
    }
  }

  /**
   * 个人会话展示列表：置顶项排前（服务端已 pin_first 排序，前端按 pinnedIds 稳定排序以保证置顶切换即时生效）。
   * 列表规模有限（≤ 数百），排序为轻量 O(n log n)，按规则 §7 可在模板使用。
   */
  get displaySessions(): SessionEntry[] {
    const source = this.state.sessions ?? [];
    return source.slice().sort((a, b) => {
      const pa = this.pinnedIds.has(a.sessionId) ? 1 : 0;
      const pb = this.pinnedIds.has(b.sessionId) ? 1 : 0;
      return pb - pa;
    });
  }

  /** 协同会话分类置顶排序后的 session 列表 */
  filterTaskSessions(sessions: TaskSession[]): TaskSession[] {
    return sessions.slice().sort((a, b) => {
      const pa = this.pinnedTaskIds.has(a.sessionId) ? 1 : 0;
      const pb = this.pinnedTaskIds.has(b.sessionId) ? 1 : 0;
      return pb - pa;
    });
  }

  /** 个人会话：搜索后服务端无结果 */
  get isRecentSearchEmpty(): boolean {
    return !!this.searchKeyword.trim() && (this.state.sessions?.length ?? 0) === 0;
  }

  /** 协同会话：搜索后所有分类均无匹配 */
  get isTaskSearchEmpty(): boolean {
    return !!this.searchKeyword.trim() && this.isTaskCategoriesEmpty;
  }

  clearSearch(): void {
    if (!this.searchKeyword) return;
    this.searchKeyword = '';
    this.applySearch();
  }

  // ========== 历史对话置顶（服务端） ==========

  /** 根据列表响应同步个人会话置顶集合 */
  private syncPinnedIds(sessions: SessionEntry[]): void {
    for (const s of sessions) {
      if (s.pinned) {
        this.pinnedIds.add(s.sessionId);
      } else {
        this.pinnedIds.delete(s.sessionId);
      }
    }
    this.pinnedIds = new Set(this.pinnedIds);
  }

  /** 设置个人会话置顶状态（同步集合 + 列表 entry.pinned） */
  private setRecentPinnedState(sessionId: string, pinned: boolean): void {
    if (pinned) {
      this.pinnedIds.add(sessionId);
    } else {
      this.pinnedIds.delete(sessionId);
    }
    this.pinnedIds = new Set(this.pinnedIds);
    this.chatState.setSessions(
      (prev) => prev?.map((s) => (s.sessionId === sessionId ? { ...s, pinned } : s)) ?? null
    );
  }

  isPinned(sessionId: string): boolean {
    return this.pinnedIds.has(sessionId);
  }

  togglePin(sessionId: string, event?: Event): void {
    event?.stopPropagation();
    const groupCode = this.userRole.getSelectTeam() ?? '';
    const willPin = !this.pinnedIds.has(sessionId);
    // 乐观更新
    this.setRecentPinnedState(sessionId, willPin);
    this.multiAgentService
      .pinSession(sessionId, groupCode, willPin)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => this.message.success(willPin ? '已置顶' : '已取消置顶'),
        error: (err) => {
          this.setRecentPinnedState(sessionId, !willPin);
          const errorMsg = err?.error?.message || err?.message || '操作失败';
          this.message.error(errorMsg);
        },
      });
  }

  // ========== 协同会话置顶（服务端） ==========

  /** 根据列表响应同步协同会话置顶集合 */
  private syncTaskPinnedIds(sessions: TaskSession[]): void {
    for (const s of sessions) {
      if (s.isPinned) {
        this.pinnedTaskIds.add(s.sessionId);
      } else {
        this.pinnedTaskIds.delete(s.sessionId);
      }
    }
    this.pinnedTaskIds = new Set(this.pinnedTaskIds);
  }

  /** 设置协同会话置顶状态（同步集合 + 分类列表 entry.isPinned） */
  private setTaskPinnedState(sessionId: string, pinned: boolean): void {
    if (pinned) {
      this.pinnedTaskIds.add(sessionId);
    } else {
      this.pinnedTaskIds.delete(sessionId);
    }
    this.pinnedTaskIds = new Set(this.pinnedTaskIds);
    this.taskCategories = this.taskCategories.map((cat) => ({
      ...cat,
      sessions: cat.sessions.map((s) => (s.sessionId === sessionId ? { ...s, isPinned: pinned } : s)),
    }));
  }

  isTaskPinned(sessionId: string): boolean {
    return this.pinnedTaskIds.has(sessionId);
  }

  toggleTaskPin(sessionId: string, event?: Event): void {
    event?.stopPropagation();
    const groupCode = this.userRole.getSelectTeam() ?? '';
    const willPin = !this.pinnedTaskIds.has(sessionId);
    // 乐观更新
    this.setTaskPinnedState(sessionId, willPin);
    this.multiAgentService
      .pinSession(sessionId, groupCode, willPin)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => this.message.success(willPin ? '已置顶' : '已取消置顶'),
        error: (err) => {
          this.setTaskPinnedState(sessionId, !willPin);
          const errorMsg = err?.error?.message || err?.message || '操作失败';
          this.message.error(errorMsg);
        },
      });
  }

  // ========== 历史项「...」更多菜单 ==========

  onMoreMenuOpen(entry: SessionEntry, event?: Event): void {
    event?.stopPropagation();
    this.moreMenuEntry = entry;
  }

  moreMenuTogglePin(): void {
    if (this.moreMenuEntry) {
      this.togglePin(this.moreMenuEntry.sessionId);
    }
  }

  moreMenuRename(event: Event): void {
    if (this.moreMenuEntry) {
      this.startTitleEdit(event, this.moreMenuEntry);
    }
  }

  moreMenuDelete(event: Event): void {
    if (this.moreMenuEntry) {
      this.deleteSession(this.moreMenuEntry.sessionId, event);
    }
  }

  // ========== 协同会话「...」更多菜单 ==========

  onTaskMoreMenuOpen(entry: TaskSession, event?: Event): void {
    event?.stopPropagation();
    this.moreMenuTaskEntry = entry;
  }

  taskMoreMenuRename(event: Event): void {
    if (this.moreMenuTaskEntry) {
      this.startTaskTitleEdit(event, this.moreMenuTaskEntry);
    }
  }

  taskMoreMenuTogglePin(): void {
    if (this.moreMenuTaskEntry) {
      this.toggleTaskPin(this.moreMenuTaskEntry.sessionId);
    }
  }

  taskMoreMenuDelete(event: Event): void {
    if (this.moreMenuTaskEntry) {
      const entry = this.moreMenuTaskEntry;
      this.deleteTaskSession(entry.sessionId, entry.title || entry.firstMessage || '-', event);
    }
  }

  onSessionContextMenu(event: MouseEvent, entry: SessionEntry): void {
    event.preventDefault();
    event.stopPropagation();

    // 如果右键点击的 session 不在多选集合中，将其加入
    if (this.multiSelectIds.size > 0 && !this.multiSelectIds.has(entry.sessionId)) {
      this.multiSelectIds.add(entry.sessionId);
    }

    this.contextMenuSessionId = entry.sessionId;
    this.contextMenuScope = entry.scope ?? 'private';
    this.contextMenuX = event.clientX;
    this.contextMenuY = event.clientY;
    this.contextMenuVisible = true;

    // 点击其他区域关闭菜单
    this.registerContextMenuCloseListener();
  }

  /** 协同会话右键菜单 */
  onTaskSessionContextMenu(event: MouseEvent, entry: TaskSession): void {
    event.preventDefault();
    event.stopPropagation();

    if (!this.canDeleteTaskSession) return;

    // 如果右键点击的 session 不在多选集合中，将其加入
    if (this.multiSelectIds.size > 0 && !this.multiSelectIds.has(entry.sessionId)) {
      this.multiSelectIds.add(entry.sessionId);
    }

    this.contextMenuSessionId = entry.sessionId;
    this.contextMenuScope = 'project';
    this.contextMenuX = event.clientX;
    this.contextMenuY = event.clientY;
    this.contextMenuVisible = true;

    this.registerContextMenuCloseListener();
  }

  private registerContextMenuCloseListener(): void {
    this.unregisterContextMenuCloseListener();
    const closeHandler = () => this.closeContextMenu();
    // 延迟注册，避免当前右键事件立即触发关闭
    setTimeout(() => {
      document.addEventListener('click', closeHandler);
      document.addEventListener('contextmenu', closeHandler);
      this.contextMenuCloseListener = () => {
        document.removeEventListener('click', closeHandler);
        document.removeEventListener('contextmenu', closeHandler);
      };
    }, 0);
  }

  private unregisterContextMenuCloseListener(): void {
    if (this.contextMenuCloseListener) {
      this.contextMenuCloseListener();
      this.contextMenuCloseListener = null;
    }
  }

  closeContextMenu(): void {
    this.contextMenuVisible = false;
    this.contextMenuSessionId = null;
    this.unregisterContextMenuCloseListener();
  }

  /** 打开自定义确认弹框，返回 Promise<boolean>（确认 true / 取消 false） */
  private showConfirmModal(options: {
    title: string;
    content: string;
    okText?: string;
    icon?: string;
    danger?: boolean;
  }): Promise<boolean> {
    this.confirmModalTitle = options.title;
    this.confirmModalContent = options.content;
    this.confirmModalOkText = options.okText || '确认';
    this.confirmModalIcon = options.icon || 'info-circle';
    this.confirmModalDanger = options.danger ?? false;

    return new Promise((resolve) => {
      this.modal
        .create<unknown, 'confirm' | 'cancel' | undefined>({
          nzContent: this.confirmModalTpl,
          nzFooter: null,
          nzClosable: true,
          nzCentered: true,
          nzMaskClosable: false,
          nzWidth: 449,
          nzClassName: 'agno-confirm-modal',
        })
        .afterClose.pipe(take(1))
        .subscribe((result) => {
          resolve(result === 'confirm');
        });
    });
  }

  changeSessionScope(scope: 'private' | 'project'): void {
    const sessionId = this.contextMenuSessionId;
    if (!sessionId || scope === this.contextMenuScope) {
      this.closeContextMenu();
      return;
    }

    if (scope === 'project') {
      // 转为协同会话需二次确认
      this.closeContextMenu();
      this.showConfirmModal({
        title: '转为协同会话',
        content: '转为协同会话后，该会话将对全组成员可见。确认继续？',
        okText: '确认转换',
        icon: 'swap',
      }).then((confirmed) => {
        if (confirmed) {
          this.doChangeSessionScope(sessionId, scope);
        }
      });
    } else {
      this.doChangeSessionScope(sessionId, scope);
      this.closeContextMenu();
    }
  }

  private doChangeSessionScope(sessionId: string, scope: 'private' | 'project'): void {
    this.multiAgentService.updateSessionScope(sessionId, scope).subscribe({
      next: () => {
        if (scope === 'project') {
          // 转为协同会话：从个人列表中移除
          const sessions = this.chatState.getState().sessions;
          if (sessions) {
            this.chatState.setSessions(sessions.filter((s) => s.sessionId !== sessionId));
          }
          // 切到协同会话 tab，刷新分类列表并定位该 session
          this._activeTab = 'task';
          this._prevChatActiveTab = 'task';
          this.chatState.update({ activeTab: 'task' });
          this.loadTaskSessionsAndSelect(sessionId);
          this.message.success('已切换为全组可见');
        } else {
          // 转为个人会话：更新列表中 scope
          const sessions = this.chatState.getState().sessions;
          if (sessions) {
            this.chatState.setSessions(sessions.map((s) => (s.sessionId === sessionId ? { ...s, scope } : s)));
          }
          this.loadTaskSessions();
          this.message.success('已切换为仅自己可见');
        }
      },
      error: (err) => {
        const errorMsg = err?.error?.message || err?.message || '操作失败';
        this.message.error(errorMsg);
      },
    });
  }

  /** 加载协同会话列表后自动选中指定 session */
  private loadTaskSessionsAndSelect(sessionId: string): void {
    const groupCode = this.userRole.getSelectTeam();
    if (!groupCode) return;
    this.isTaskSessionsLoading = true;
    this.taskContainerOverflows = false;
    this.pinnedTaskIds = new Set<string>();

    let loadedCount = 0;
    const totalCategories = this.taskCategories.length;

    for (const cat of this.taskCategories) {
      cat.pageIndex = 1;
      cat.hasMore = false;
      cat.sessions = [];
      cat.loading = true;

      const filters: Record<string, string> = { pinFirst: 'true', scope: 'project' };
      filters[cat.paramKey] = cat.paramValue;

      this.taskDashboardService
        .getTaskSessions(groupCode, filters, this.taskPageSize, 0)
        .subscribe({
          next: (res: TaskSessionListResponse) => {
            cat.sessions = res.results ?? [];
            cat.hasMore = !!res.next;
            this.syncTaskPinnedIds(cat.sessions);
          },
          error: () => {
            cat.sessions = [];
          },
        })
        .add(() => {
          cat.loading = false;
          loadedCount++;
          if (loadedCount === totalCategories) {
            this.isTaskSessionsLoading = false;
            // 展开包含目标 session 的分类
            for (const c of this.taskCategories) {
              if (c.sessions.some((s) => s.sessionId === sessionId)) {
                c.collapsed = false;
              }
            }
            // 选中该 session
            this.selectSession(sessionId, 'task');
            requestAnimationFrame(() => {
              this.checkTaskContainerOverflow();
              this.scrollToActiveSession();
            });
          }
        });
    }
  }

  // ── 标题内联编辑 ─────────────────────────────────────────────

  startTitleEdit(event: Event, entry: SessionEntry | TaskSession): void {
    event.stopPropagation();
    if (this.savingTitleSessionId) return;
    this.editingTitleSessionId = entry.sessionId;
    this.editingTitleValue = ('sessionName' in entry ? entry.sessionName : entry.title) || '';
    this.editingTitleCategoryIndex = -1; // 个人会话标记为 -1
    setTimeout(() => {
      const input = document.querySelector<HTMLInputElement>('.agno-session-title-edit-input--active');
      input?.select();
    });
  }

  startTaskTitleEdit(event: Event, entry: TaskSession): void {
    event.stopPropagation();
    if (this.savingTitleSessionId) return;
    this.editingTaskTitleItemId = entry.id;
    this.editingTitleValue = entry.title || entry.firstMessage || '';
    setTimeout(() => {
      const input = document.querySelector<HTMLInputElement>('.agno-session-title-edit-input--active');
      input?.select();
    });
  }

  saveTitleEdit(entry: SessionEntry): void {
    const newTitle = this.editingTitleValue.trim();
    if (!newTitle || newTitle === entry.sessionName) {
      this.cancelTitleEdit();
      return;
    }
    this.savingTitleSessionId = entry.sessionId;
    this.multiAgentService
      .updateSessionTitle(entry.sessionId, newTitle)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.chatState.setSessions(
            (prev) => prev?.map((s) => (s.sessionId === entry.sessionId ? { ...s, sessionName: newTitle } : s)) ?? null
          );
          this.editingTitleSessionId = null;
          this.savingTitleSessionId = null;
        },
        error: () => {
          this.editingTitleSessionId = null;
          this.savingTitleSessionId = null;
        },
      });
  }

  cancelTitleEdit(): void {
    this.editingTitleSessionId = null;
    this.editingTaskTitleItemId = null;
    this.editingTitleValue = '';
  }

  onTitleEditKeydown(event: KeyboardEvent, entry: SessionEntry): void {
    if (event.key === 'Enter') {
      event.preventDefault();
      this.saveTitleEdit(entry);
    } else if (event.key === 'Escape') {
      this.cancelTitleEdit();
    }
  }

  saveTaskTitleEdit(entry: TaskSession): void {
    const newTitle = this.editingTitleValue.trim();
    if (!newTitle || newTitle === entry.title) {
      this.cancelTitleEdit();
      return;
    }
    this.savingTitleSessionId = entry.sessionId;
    this.multiAgentService
      .updateSessionTitle(entry.sessionId, newTitle)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.taskCategories = this.taskCategories.map((cat) => ({
            ...cat,
            sessions: cat.sessions.map((s) => (s.sessionId === entry.sessionId ? { ...s, title: newTitle } : s)),
          }));
          if (this.chatState.getState().sessionId === entry.sessionId) {
            this.chatState.update({ sessionTitle: newTitle });
          }
          this.editingTaskTitleItemId = null;
          this.savingTitleSessionId = null;
        },
        error: () => {
          this.editingTaskTitleItemId = null;
          this.savingTitleSessionId = null;
        },
      });
  }

  onTaskTitleEditKeydown(event: KeyboardEvent, entry: TaskSession): void {
    if (event.key === 'Enter') {
      event.preventDefault();
      this.saveTaskTitleEdit(entry);
    } else if (event.key === 'Escape') {
      this.cancelTitleEdit();
    }
  }

  //TODO 需要后端支持
  deleteSession(sessionId: string, event: Event): void {
    event.stopPropagation();
    const s = this.chatState.getState();

    const entry = s.sessions?.find((e) => e.sessionId === sessionId);
    const sessionName = entry?.sessionName || sessionId;
    const currentSessionId = s.sessionId;

    this.showConfirmModal({
      title: '确认删除会话',
      content: `该操作将永久删除会话 "${sessionName}"，且不能撤销。`,
      okText: '删除',
      icon: 'delete',
      danger: true,
    }).then((confirmed) => {
      if (!confirmed) return;
      const groupCode = this.userRole.getSelectTeam() ?? '';
      this.multiAgentService.deleteSession(sessionId, groupCode).subscribe({
        next: () => {
          if (s.sessions) {
            this.chatState.setSessions(s.sessions.filter((e) => e.sessionId !== sessionId));
          }
          this.sessionStreamStore.clearSession(sessionId);
          this.workflowStreamStore.clearSession(sessionId);

          if (currentSessionId === sessionId) {
            this.newChat();
          }

          this.message.success('会话已删除');
          // 删除后列表可能不再撑满容器，回填以保证仍可滚动加载
          this.backfillRecentSessions();
        },
        error: (err) => {
          const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
          this.message.error(`删除失败: ${errorMsg}`);
          this.loadSessions();
        },
      });
    });
  }

  /** 更新当前用户对协同会话的删除权限 */
  private updateDeletePermission(): void {
    const groupName = this.userRole.getSelectTeam() || '';
    this.canDeleteTaskSession = this.userRole.isSysAdmin() || this.userRole.getGroupRole(groupName) === 'GA';
  }

  /** 删除协同会话 */
  deleteTaskSession(sessionId: string, sessionTitle: string, event: Event): void {
    event.stopPropagation();
    const currentSessionId = this.chatState.getState().sessionId;

    this.showConfirmModal({
      title: '确认删除会话',
      content: `该操作将永久删除协同会话 "${sessionTitle}"，且不能撤销。`,
      okText: '删除',
      icon: 'delete',
      danger: true,
    }).then((confirmed) => {
      if (!confirmed) return;
      const groupCode = this.userRole.getSelectTeam() ?? '';
      this.multiAgentService.deleteSession(sessionId, groupCode).subscribe({
        next: () => {
          for (const cat of this.taskCategories) {
            cat.sessions = cat.sessions.filter((s) => s.sessionId !== sessionId);
          }
          this.sessionStreamStore.clearSession(sessionId);
          this.workflowStreamStore.clearSession(sessionId);

          // 通知其他组件（如任务大盘）同步移除
          this.chatState.emitTaskSessionRemoved(sessionId);

          if (currentSessionId === sessionId) {
            this.newChat();
          }

          this.message.success('会话已删除');
        },
        error: (err) => {
          const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
          this.message.error(`删除失败: ${errorMsg}`);
          this.loadTaskSessions();
        },
      });
    });
  }

  // ========== 批量删除 ==========

  /** 批量删除选中的会话 */
  batchDeleteSelected(): void {
    this.closeContextMenu();

    const selectedIds = Array.from(this.multiSelectIds);
    if (selectedIds.length === 0) return;

    if (selectedIds.length > this.BATCH_DELETE_LIMIT) {
      this.message.warning(`一次最多删除 ${this.BATCH_DELETE_LIMIT} 个会话，当前选中 ${selectedIds.length} 个，请取消部分选中后重试。`);
      return;
    }

    const currentSessionId = this.chatState.getState().sessionId;
    const isTaskTab = this.activeTab === 'task';

    this.showConfirmModal({
      title: '确认批量删除',
      content: `该操作将永久删除 ${selectedIds.length} 个会话，且不能撤销。`,
      okText: `删除（${selectedIds.length}个）`,
      icon: 'delete',
      danger: true,
    }).then((confirmed) => {
      if (!confirmed) return;
      const groupCode = this.userRole.getSelectTeam() ?? '';
      const idSet = new Set(selectedIds);
      this.multiAgentService
        .batchDeleteSessions(selectedIds, groupCode)
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: () => {
            if (isTaskTab) {
              this.taskCategories = this.taskCategories.map((cat) => ({
                ...cat,
                sessions: cat.sessions.filter((s) => !idSet.has(s.sessionId)),
              }));
              for (const id of selectedIds) {
                this.sessionStreamStore.clearSession(id);
                this.workflowStreamStore.clearSession(id);
                this.chatState.emitTaskSessionRemoved(id);
              }
            } else {
              const sessions = this.chatState.getState().sessions;
              if (sessions) {
                this.chatState.setSessions(sessions.filter((s) => !idSet.has(s.sessionId)));
              }
              for (const id of selectedIds) {
                this.sessionStreamStore.clearSession(id);
                this.workflowStreamStore.clearSession(id);
              }
            }

            // 如果当前活动会话在删除列表中，进入新建空态
            if (currentSessionId && idSet.has(currentSessionId)) {
              this.newChat();
            }

            this.clearMultiSelect();
            this.message.success(`已删除 ${selectedIds.length} 个会话`);
            // recent tab 删除后列表可能不再撑满容器，回填以保证仍可滚动加载
            if (!isTaskTab) {
              this.backfillRecentSessions();
            }
          },
          error: (err) => {
            const errorMsg = err?.error?.message || err?.message || err?.statusText || '操作失败';
            this.message.error(`批量删除失败: ${errorMsg}`);
            if (isTaskTab) {
              this.loadTaskSessions();
            } else {
              this.loadSessions();
            }
          },
        });
    });
  }
}
