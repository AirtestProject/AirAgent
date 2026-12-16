import { Component, ViewChild, ElementRef, AfterViewInit, OnDestroy, Renderer2, HostBinding, ChangeDetectionStrategy, ChangeDetectorRef } from '@angular/core';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { InputSchemaFormStateService } from '../../../../services/chat/input-schema-form-state.service';
import { MultiAgentService } from '../../../../services/chat/multiAgentService';
import { AgentWsStreamService } from '../../../../services/chat/agent-ws-stream.service';
import { NzModalService } from 'ng-zorro-antd/modal';
import { Subject, Observable } from 'rxjs';
import { takeUntil, map, distinctUntilChanged } from 'rxjs/operators';
import { CreateImGroupModalComponent } from '../../../../modules/shared/components/create-im-group-modal/create-im-group-modal.component';
import { canOpenImClient, getImProductName, openImClient } from '@config/app.config.helpers';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';
import { DigitalWorkerStateService, WorkerPromptHintItem, WorkerPromptHintVm } from '../../../../services/digital-worker/digital-worker-state.service';
import { AgentChatInputRefService } from '../../../../services/chat/agent-chat-input-ref.service';
import { SessionAsyncTaskPanel, SessionAsyncTaskView, toSessionAsyncTaskPanel } from '@domain/session-async-task';


@Component({
  selector: 'app-agno-agent-chat-area',
  templateUrl: './agno-agent-chat-area.component.html',
  styleUrls: ['./agno-agent-chat-area.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush
})
export class AgnoAgentChatAreaComponent implements AfterViewInit, OnDestroy {
  @ViewChild('scrollBody') scrollBody!: ElementRef<HTMLElement>;
  @ViewChild('chatFooter') chatFooter!: ElementRef<HTMLElement>;
  @ViewChild('titleInput') titleInput?: ElementRef<HTMLInputElement>;
  @ViewChild('chatEditor') chatEditor?: ElementRef<HTMLElement>;
  @HostBinding('class.blank-state') isBlankState = true;
  state$ = this.chatState.state$;
  schemaFormActive$: Observable<boolean>;
  currentSessionTitle$: Observable<string | null>;
  /** 已进入有消息的会话时显示顶栏。没有标题时仍显示操作按钮 */
  showSessionHeader$: Observable<boolean>;
  imGroup$: Observable<{ imGroupId: string; groupName: string; status: string } | null>;
  redmineUrl$: Observable<string>;
  redmineTooltip$: Observable<string>;
  /** 当前 session trigger 为 Im_chat 且 triggerSource 非空时显示群号按钮 */
  imChatGroupNumber$: Observable<string>;
  readonly canOpenIm = canOpenImClient();
  readonly imName = getImProductName();
  /** 当前 session 无 running 任务时可 fork */
  canForkSession$: Observable<boolean>;
  /** 当前 session 关联的异步任务。空列表不显示标题栏入口 */
  sessionAsyncTasks$: Observable<SessionAsyncTaskPanel>;
  /** 最后一个已召唤员工的建议提问浮层 */
  promptHint$: Observable<WorkerPromptHintVm>;
  emptyFooterHeight = 0;
  emptyFooterTop = 0;
  isTitleEditing = false;
  titleEditValue = '';
  isTitleSaving = false;
  /** 手机端输入框是否展开（聚焦后显示工具栏与完整高度） */
  mobileComposerExpanded = false;
  isMobileLayout = false;
  private mobileMediaQuery?: MediaQueryList;
  private mobileMediaListener?: (event: MediaQueryListEvent) => void;
  private mobileComposerBlurTimer: ReturnType<typeof setTimeout> | null = null;
  private destroy$ = new Subject<void>();
  private footerResizeObserver: ResizeObserver | null = null;
  private bodyResizeObserver: ResizeObserver | null = null;
  /** 监听消息容器高度变化，驱动自动滚底（DOM 高度驱动 > 状态变化驱动） */
  private contentResizeObserver: ResizeObserver | null = null;
  private _lastContentHeight = 0;
  private resizeListener = () => this.scheduleSyncEmptyFooterLayout();
  private syncLayoutRafId: number | null = null;
  /** 布局同步请求在 rAF 合并期间被再次触发时，结束本轮后补一次，避免用到浮层卸下前的高度 */
  private layoutSyncDirty = false;
  private scrollRafId: number | null = null;
  private scrollToBottomRafId: number | null = null;
  private readonly autoScrollThreshold = 120;
  private readonly emptyFooterTopGap = 8;
  private readonly emptyFooterBottomGap = 20;
  private isEmptyState = true;
  private titleBrandEl: HTMLElement | null = null;
  userRoundIndices: number[] = [];
  currentRoundIndex = 0;
  private lastMessageCount = 0;
  private userNearBottom = true;
  /** 追踪上一次渲染的 sessionId，session 切换时强制滚底 */
  private lastSessionId: string | null = null;
  /**
   * 用户是否主动向上滚动过（wheel 事件检测）。
   * true = 用户滚开了，停止自动跟随；false = 应自动滚底。
   * 当 wheel 向下且到达底部、或 isNearBottom() 时重置为 false。
   */
  private userScrolledAway = false;
  /** 累计向上滚动量（px），超过阈值才确认用户有意滚开 */
  private _wheelUpAccum = 0;
  private readonly _wheelUpThreshold = 150;

  constructor(
    public chatState: AgentChatStateService,
    private schemaFormState: InputSchemaFormStateService,
    private renderer: Renderer2,
    private elementRef: ElementRef,
    private multiAgentService: MultiAgentService,
    private cdr: ChangeDetectorRef,
    private agentWsStream: AgentWsStreamService,
    private modal: NzModalService,
    private dwState: DigitalWorkerStateService,
    private inputRef: AgentChatInputRefService,
  ) {
    this.schemaFormActive$ = this.schemaFormState.isActive$;
    this.currentSessionTitle$ = this.chatState.state$.pipe(
      map((s) => {
        if (!s.sessionId || !s.messages?.length) return null;
        if (s.sessionTitle) return s.sessionTitle;
        if (!s.sessions) return null;
        const entry = s.sessions.find((sess) => sess.sessionId === s.sessionId);
        return entry?.sessionName ?? null;
      }),
      distinctUntilChanged()
    );
    this.showSessionHeader$ = this.chatState.state$.pipe(
      map((s) => !!s.sessionId && !!s.messages?.length),
      distinctUntilChanged()
    );
    this.imGroup$ = this.chatState.state$.pipe(
      map((s) => s.imGroup ?? null),
      distinctUntilChanged()
    );
    this.redmineUrl$ = this.chatState.state$.pipe(
      map((s) => (s.redmineUrl || '').trim()),
      distinctUntilChanged()
    );
    this.redmineTooltip$ = this.chatState.state$.pipe(
      map((s) => (s.redmineIssueId ? `跳转Redmine #${s.redmineIssueId}` : '跳转Redmine')),
      distinctUntilChanged()
    );
    this.imChatGroupNumber$ = this.chatState.state$.pipe(
      map((s) => (s.sessionTrigger === 'im_chat' && s.sessionTriggerSource) ? s.sessionTriggerSource : ''),
      distinctUntilChanged()
    );
    this.canForkSession$ = this.chatState.state$.pipe(
      map((s) => !!s.sessionId?.trim() && !s.isStreaming),
      distinctUntilChanged()
    );
    this.sessionAsyncTasks$ = this.chatState.state$.pipe(
      map((s) => s.sessionAsyncTasks),
      distinctUntilChanged(),
      map((tasks) => toSessionAsyncTaskPanel(tasks))
    );
    this.promptHint$ = this.dwState.promptHint$;
    this.initMobileComposerLayout();
  }

  trackPromptHintItem(_index: number, item: WorkerPromptHintItem): string {
    return `${item.ord}:${item.text}`;
  }

  trackAsyncTask(_index: number, task: SessionAsyncTaskView): string {
    return task.id;
  }

  onPromptHintClick(text: string): void {
    this.inputRef.applyPromptHint(text);
    this.dwState.dismissPromptHint();
  }

  onMobileComposerFocusIn(): void {
    if (!this.isMobileLayout) {
      return;
    }
    if (this.mobileComposerBlurTimer != null) {
      clearTimeout(this.mobileComposerBlurTimer);
      this.mobileComposerBlurTimer = null;
    }
    if (!this.mobileComposerExpanded) {
      this.mobileComposerExpanded = true;
      this.cdr.markForCheck();
      this.scheduleSyncEmptyFooterLayout();
    }
  }

  onMobileComposerFocusOut(): void {
    if (!this.isMobileLayout) {
      return;
    }
    if (this.mobileComposerBlurTimer != null) {
      clearTimeout(this.mobileComposerBlurTimer);
    }
    this.mobileComposerBlurTimer = setTimeout(() => {
      this.mobileComposerBlurTimer = null;
      if (this.isMobileComposerFocusRetained()) {
        return;
      }
      if (this.mobileComposerExpanded) {
        this.mobileComposerExpanded = false;
        this.cdr.markForCheck();
        this.scheduleSyncEmptyFooterLayout();
      }
    }, 180);
  }

  private isMobileComposerFocusRetained(): boolean {
    const root = this.chatEditor?.nativeElement;
    const active = document.activeElement;
    if (root && active instanceof Node && root.contains(active)) {
      return true;
    }
    // 技能 / @ / 模型等下拉挂到 overlay，失焦期间仍视为展开
    return !!document.querySelector(
      '.cdk-overlay-container .ant-dropdown:not(.ant-dropdown-hidden), .cdk-overlay-container .ant-select-dropdown:not(.ant-select-dropdown-hidden)'
    );
  }

  private initMobileComposerLayout(): void {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return;
    }
    this.mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
    this.applyMobileComposerLayout(this.mobileMediaQuery.matches);
    this.mobileMediaListener = (event: MediaQueryListEvent) => {
      this.applyMobileComposerLayout(event.matches);
      this.cdr.markForCheck();
    };
    if (typeof this.mobileMediaQuery.addEventListener === 'function') {
      this.mobileMediaQuery.addEventListener('change', this.mobileMediaListener);
    } else {
      this.mobileMediaQuery.addListener(this.mobileMediaListener);
    }
  }

  private teardownMobileComposerLayout(): void {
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

  private applyMobileComposerLayout(isMobile: boolean): void {
    this.isMobileLayout = isMobile;
    if (!isMobile) {
      this.mobileComposerExpanded = false;
    }
  }

  ngAfterViewInit(): void {
    this.scrollToBottom();
    this.userNearBottom = true;
    this.scheduleSyncEmptyFooterLayout();
    if (typeof ResizeObserver !== 'undefined' && this.chatFooter?.nativeElement) {
      this.footerResizeObserver = new ResizeObserver(() => this.scheduleSyncEmptyFooterLayout());
      this.footerResizeObserver.observe(this.chatFooter.nativeElement);
    }
    if (typeof ResizeObserver !== 'undefined' && this.scrollBody?.nativeElement) {
      this.bodyResizeObserver = new ResizeObserver(() => this.scheduleSyncEmptyFooterLayout());
      this.bodyResizeObserver.observe(this.scrollBody.nativeElement);
    }
    // DOM 高度驱动滚底：观察消息容器高度，任何内容增加（新消息/流式/HITL/图片等）
    // 都自动触发滚底，无需单独适配每种消息类型。
    // 仅在用户仍处于底部跟随态时滚底，避免展开 checkpoint/HITL 等局部 UI 把视口拽走。
    if (typeof ResizeObserver !== 'undefined' && this.scrollBody?.nativeElement) {
      const contentEl = this.scrollBody.nativeElement.querySelector('.agno-chat__body-inner');
      if (contentEl) {
        this._lastContentHeight = (contentEl as HTMLElement).offsetHeight;
        this.contentResizeObserver = new ResizeObserver((entries) => {
          for (const entry of entries) {
            const newHeight = entry.contentRect.height;
            if (newHeight > this._lastContentHeight && !this.userScrolledAway && this.userNearBottom) {
              this.scrollToBottom();
            }
            this._lastContentHeight = newHeight;
          }
        });
        this.contentResizeObserver.observe(contentEl);
      }
    }
    // wheel 事件：检测用户是否主动向上滚动，累计超过阈值才停止自动跟随
    const scrollEl = this.scrollBody?.nativeElement;
    if (scrollEl) {
      scrollEl.addEventListener(
        'wheel',
        (e: WheelEvent) => {
          if (e.deltaY < 0) {
            // 向上滚：累计计数
            this._wheelUpAccum += Math.abs(e.deltaY);
            if (this._wheelUpAccum >= this._wheelUpThreshold) {
              this.userScrolledAway = true;
            }
          } else {
            // 向下滚：清空累计；若已近底则恢复自动跟随
            this._wheelUpAccum = 0;
            if (this.isNearBottom()) {
              this.userScrolledAway = false;
            }
          }
        },
        { passive: true }
      );
    }
    window.addEventListener('resize', this.resizeListener);
    this.promptHint$.pipe(
      map((h) => h.visible),
      distinctUntilChanged(),
      takeUntil(this.destroy$)
    ).subscribe(() => {
      this.scheduleSyncEmptyFooterLayout();
    });
    // terminal 事件 / 明确要求滚底时的兜底（覆盖 userScrolledAway）
    this.chatState.scrollToBottom$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.userScrolledAway = false;
      this._wheelUpAccum = 0;
      this.scrollToBottom();
      this.userNearBottom = true;
    });
    this.chatState.state$.pipe(takeUntil(this.destroy$)).subscribe((s) => {
      const messages = s.messages ?? [];
      const count = messages.length;
      const prevMessageCount = this.lastMessageCount;
      const isEmpty = count === 0;
      const emptyStateChanged = this.isEmptyState !== isEmpty;
      this.isEmptyState = isEmpty;
      this.isBlankState = isEmpty;
      if (!this.isEmptyState) {
        this.titleBrandEl = null;
        this.emptyFooterTop = 0;
      }
      // Session 切换 → 重置 userScrolledAway，确保新 session 从底部开始
      // 滚底本身由 contentResizeObserver 驱动；这里只做标志重置 + 初始化兜底滚动
      const sessionChanged = s.sessionId !== this.lastSessionId && this.lastSessionId !== null;
      const isInitialLoad = prevMessageCount === 0 && count > 0;
      if (sessionChanged || isInitialLoad) {
        this.userScrolledAway = false;
        this._wheelUpAccum = 0;
        this._lastContentHeight = 0; // 重置高度基准，让 ResizeObserver 在新 session 触发
        setTimeout(() => {
          this.scrollToBottom();
        }, 0);
      }
      // 用户自己发消息时强制滚底
      // 注意：发送后常会紧跟一个 agent 占位消息，不能只看最后一条是否为 user。
      const hasNewUserMessage = count > prevMessageCount && messages.slice(prevMessageCount).some((m) => m.role === 'user');
      if (hasNewUserMessage) {
        this.forceScrollToBottom();
        this.userNearBottom = true;
        this.userScrolledAway = false;
      }
      this.lastSessionId = s.sessionId ?? null;
      this.lastMessageCount = count;
      if (this.isEmptyState || emptyStateChanged) {
        this.scheduleSyncEmptyFooterLayout();
      }
      this.cdr.markForCheck();
    });
  }

  ngOnDestroy(): void {
    this.teardownMobileComposerLayout();
    if (this.mobileComposerBlurTimer != null) {
      clearTimeout(this.mobileComposerBlurTimer);
      this.mobileComposerBlurTimer = null;
    }
    this.footerResizeObserver?.disconnect();
    this.footerResizeObserver = null;
    this.bodyResizeObserver?.disconnect();
    this.bodyResizeObserver = null;
    this.contentResizeObserver?.disconnect();
    this.contentResizeObserver = null;
    window.removeEventListener('resize', this.resizeListener);
    if (this.syncLayoutRafId != null) {
      cancelAnimationFrame(this.syncLayoutRafId);
      this.syncLayoutRafId = null;
    }
    if (this.scrollRafId != null) {
      cancelAnimationFrame(this.scrollRafId);
      this.scrollRafId = null;
    }
    if (this.scrollToBottomRafId != null) {
      cancelAnimationFrame(this.scrollToBottomRafId);
      this.scrollToBottomRafId = null;
    }
    this.destroy$.next();
    this.destroy$.complete();
  }

  onScroll(): void {
    this.userNearBottom = this.isNearBottom();
    // 滚到底部时重置 userScrolledAway（无论用户还是程序触发）
    if (this.userNearBottom) {
      this.userScrolledAway = false;
      this._wheelUpAccum = 0;
    } else {
      // 滚动条/触控板等方式离开底部时也标记离开，避免仅依赖 wheel 累计阈值
      this.userScrolledAway = true;
    }
    // 用 rAF 节流 updateCurrentRoundFromScroll，避免高频 scroll 时反复触发 reflow
    if (this.scrollRafId == null) {
      this.scrollRafId = requestAnimationFrame(() => {
        this.scrollRafId = null;
        this.updateCurrentRoundFromScroll();
      });
    }
  }

  onUserRoundIndicesChange(indices: number[]): void {
    this.userRoundIndices = indices;
    this.updateCurrentRoundFromScroll();
  }

  scrollToTop(): void {
    const el = this.scrollBody?.nativeElement;
    if (!el) return;
    el.scrollTo({ top: 0, behavior: 'smooth' });
    this.currentRoundIndex = 0;
    this.userNearBottom = false;
  }

  scrollToEnd(): void {
    const el = this.scrollBody?.nativeElement;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior: 'smooth' });
    this.currentRoundIndex = Math.max(0, this.userRoundIndices.length - 1);
    this.userNearBottom = true;
  }

  scrollToRound(roundIndex: number): void {
    if (roundIndex < 0) {
      this.scrollToTop();
      return;
    }
    if (roundIndex >= this.userRoundIndices.length) {
      this.scrollToEnd();
      return;
    }
    const messageIndex = this.userRoundIndices[roundIndex];
    const el = this.scrollBody?.nativeElement;
    if (!el) return;

    // 找到对应的 workflow-message DOM 节点（基于 0-based index）
    const messageEls = el.querySelectorAll('.workflow-message');
    const targetEl = messageEls[messageIndex] as HTMLElement | undefined;
    if (!targetEl) {
      this.scrollToTop();
      return;
    }

    // 滚动到该消息的 user input 部分
    const userMsgEl = targetEl.querySelector('.workflow-user-message-wrapper') ?? targetEl;
    (userMsgEl as HTMLElement).scrollIntoView({ behavior: 'smooth', block: 'start' });
    this.currentRoundIndex = roundIndex;
    this.userNearBottom = false;
  }

  private updateCurrentRoundFromScroll(): void {
    if (this.userRoundIndices.length === 0) {
      this.currentRoundIndex = 0;
      return;
    }
    const el = this.scrollBody?.nativeElement;
    if (!el) return;

    const messageEls = el.querySelectorAll('.workflow-message');
    const scrollTop = el.scrollTop;
    // 找出当前可见区域内最接近顶部的用户消息
    let bestIndex = 0;
    for (let i = 0; i < this.userRoundIndices.length; i++) {
      const msgIdx = this.userRoundIndices[i];
      const msgEl = messageEls[msgIdx] as HTMLElement | undefined;
      if (!msgEl) continue;
      const offsetTop = msgEl.offsetTop;
      if (offsetTop <= scrollTop + 80) {
        bestIndex = i;
      } else {
        break;
      }
    }
    this.currentRoundIndex = bestIndex;
  }

  private isNearBottom(): boolean {
    const el = this.scrollBody?.nativeElement;
    if (!el) return true;
    return el.scrollHeight - el.scrollTop - el.clientHeight <= this.autoScrollThreshold;
  }

  private forceScrollToBottom(): void {
    const el = this.scrollBody?.nativeElement;
    if (!el) return;
    el.scrollTop = el.scrollHeight;
  }

  private scrollToBottom(): void {
    // 合并多次 scrollToBottom 调用为单次 rAF，避免流式消息期间反复强制 reflow
    if (this.scrollToBottomRafId != null) return;
    this.scrollToBottomRafId = requestAnimationFrame(() => {
      this.scrollToBottomRafId = null;
      const el = this.scrollBody?.nativeElement;
      if (el) el.scrollTop = el.scrollHeight;
    });
  }

  private scheduleSyncEmptyFooterLayout(): void {
    if (!this.isEmptyState) {
      return;
    }
    this.layoutSyncDirty = true;
    if (this.syncLayoutRafId != null) {
      return;
    }
    // 双 rAF：先等 Angular 把建议浮层挂上/卸下，再量 footer 高度，避免 top 停在浮层展开时的值
    this.syncLayoutRafId = requestAnimationFrame(() => {
      this.syncLayoutRafId = requestAnimationFrame(() => {
        this.syncLayoutRafId = null;
        this.layoutSyncDirty = false;
        this.syncEmptyFooterLayout();
        if (this.layoutSyncDirty) {
          this.scheduleSyncEmptyFooterLayout();
        }
      });
    });
  }

  private syncEmptyFooterLayout(): void {
    if (!this.isEmptyState) {
      return;
    }

    const footerEl = this.chatFooter?.nativeElement;
    if (!footerEl) return;

    const footerHeight = Math.ceil(footerEl.getBoundingClientRect().height);
    // 空态欢迎区 padding-bottom / 快捷指令 margin 依赖 --agno-empty-footer-height。
    // 必须先写回高度并 flush，再量 anchor，否则浮层卸下后 top 会停在「内容仍被垫高」时的值。
    if (this.emptyFooterHeight !== footerHeight) {
      this.emptyFooterHeight = footerHeight;
      this.cdr.detectChanges();
    }

    const bodyEl = this.scrollBody?.nativeElement;
    if (!bodyEl) return;

    if (!this.titleBrandEl || !bodyEl.contains(this.titleBrandEl)) {
      this.titleBrandEl = bodyEl.querySelector('.agno-blank__title-brand') as HTMLElement | null;
    }
    const titleBrandEl = this.titleBrandEl;
    if (!titleBrandEl) {
      this.emptyFooterTop = 0;
      this.cdr.markForCheck();
      return;
    }

    const bodyRect = bodyEl.getBoundingClientRect();
    // 上方留 10% 视窗高度作为响应式 padding，与 CSS 中的 padding-top: 10vh 保持一致
    const topPadding = window.innerHeight * 0.1;
    const quickCommandsEl = bodyEl.querySelector('.agno-blank__quick-commands') as HTMLElement | null;
    const typeSwitchEl = bodyEl.querySelector('.agno-blank__type-switch') as HTMLElement | null;
    const anchorEl = quickCommandsEl ?? typeSwitchEl ?? titleBrandEl;
    const anchorRect = anchorEl.getBoundingClientRect();
    // anchor 内容底部距 body 顶部的距离，再加上 gap
    const contentBottom = anchorRect.bottom - bodyRect.top + this.emptyFooterTopGap;
    // 以 topPadding + 内容高度 作为 preferred，确保 footer 紧跟在内容下方
    const preferredTop = Math.max(contentBottom, topPadding);
    const maxTop = Math.max(bodyRect.height - footerHeight - this.emptyFooterBottomGap, 0);
    this.emptyFooterTop = Math.min(preferredTop, maxTop);
    this.cdr.markForCheck();
  }

  cancelRun(): void {
    this.agentWsStream.cancelRun();
  }

  startTitleEdit(currentTitle: string): void {
    if (this.isTitleSaving) return;
    this.titleEditValue = currentTitle;
    this.isTitleEditing = true;
    setTimeout(() => {
      this.titleInput?.nativeElement.select();
    });
  }

  saveTitleEdit(): void {
    const sessionId = this.chatState.getState().sessionId;
    const newTitle = this.titleEditValue.trim();
    const oldTitle = this.chatState.getState().sessions?.find((s) => s.sessionId === sessionId)?.sessionName ?? '';

    if (!sessionId || !newTitle || newTitle === oldTitle) {
      this.cancelTitleEdit();
      return;
    }

    this.isTitleSaving = true;
    this.multiAgentService
      .updateSessionTitle(sessionId, newTitle)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.chatState.setSessions((prev) => prev?.map((s) => (s.sessionId === sessionId ? { ...s, sessionName: newTitle } : s)) ?? null);
          this.isTitleEditing = false;
          this.isTitleSaving = false;
        },
        error: () => {
          this.isTitleEditing = false;
          this.isTitleSaving = false;
        },
      });
  }

  cancelTitleEdit(): void {
    this.isTitleEditing = false;
    this.titleEditValue = '';
  }

  onTitleInputKeydown(event: KeyboardEvent): void {
    if (event.key === 'Enter') {
      event.preventDefault();
      this.saveTitleEdit();
    } else if (event.key === 'Escape') {
      this.cancelTitleEdit();
    }
  }

  /** 打开"创建Im群"弹窗（弹窗内部统一按 Im-group → redmine-ticket → group_user 解析成员） */
  openImGroup(): void {
    const sessionId = this.chatState.getState().sessionId;
    if (!sessionId) return;
    this.modal.create({
      nzContent: CreateImGroupModalComponent,
      nzData: {
        sessionId,
        onImGroupResolved: (pg: { imGroupId: string; groupName: string; status: string }) => {
          this.chatState.update({ imGroup: pg });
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

  /** 跳转当前会话关联的需求管理系统工单 */
  openRedmineIssue(): void {
    const url = this.chatState.getState().redmineUrl?.trim();
    if (!url) return;
    window.open(url, '_blank', 'noopener');
  }

  /** 跳转到已关联的 Im 群 */
  openExistingImGroup(): void {
    const pg = this.chatState.getState().imGroup;
    if (!pg?.imGroupId) return;
    openImClient(pg.imGroupId);
  }

  /** Im_chat 类型会话：跳转到 triggerSource 对应的 Im 群 */
  openImChatGroup(): void {
    const groupNumber = this.chatState.getState().sessionTriggerSource;
    if (!groupNumber) return;
    openImClient(groupNumber);
  }

  /** Session 级 fork：复制当前会话创建新会话（需无 running 任务） */
  onForkSession(): void {
    const sessionId = this.chatState.getState().sessionId?.trim();
    if (!sessionId || this.chatState.getState().isStreaming) return;
    this.agentWsStream.sendForkSession(sessionId);
  }

}
