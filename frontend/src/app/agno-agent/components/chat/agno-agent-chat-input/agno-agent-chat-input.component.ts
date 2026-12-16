import { AfterViewInit, Component, ElementRef, HostListener, OnDestroy, OnInit, TemplateRef, ViewChild, inject } from '@angular/core';
import { Router } from '@angular/router';
import { Subject, Subscription } from 'rxjs';
import { distinctUntilChanged, map, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { AgentChatStateService, AvailableSkill } from '../../../../services/chat/agent-chat-state.service';
import { AgentChatInputRefService } from '../../../../services/chat/agent-chat-input-ref.service';
import { parseSkillPrefix, SkillPrefixSkill } from '../../../../services/chat/skill-prefix.util';
import { DigitalWorkerStateService, SummonedWorker, toSummonedWorker } from '../../../../services/digital-worker/digital-worker-state.service';
import { GlobalStateService } from '../../../../services/core/globalState.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { WorkflowStreamStore } from '../../../../agno-agent/store/workflow-stream.store';
import { SUGGEST_WORKERS_GLOBAL_KEY } from '@domain/mount';
import { DigitalWorker } from '@domain/digital-worker';
import { InputSchemaFormStateService } from '../../../../services/chat/input-schema-form-state.service';
import { UserPreferenceService } from '../../../../services/user-preference/user-preference.service';

interface SlashMenu {
  visible: boolean;
  query: string;
  activeIndex: number;
  top: number;
  left: number;
}

interface AtMenu {
  visible: boolean;
  query: string;
  activeIndex: number;
  top: number;
  left: number;
}

/** @ 建议列表项 */
export interface AtSuggestItem {
  id: number;
  name: string;
  displayName: string;
  description: string;
  avatar: string;
  agentUrl: string;
  samplePrompt: string;
  suggestedPrompts?: string[];
  isFavorited: boolean;
  isOnline: boolean;
  inputSchema?: Record<string, unknown>;
  section?: string;
}

@Component({
  selector: 'app-agno-agent-chat-input',
  templateUrl: './agno-agent-chat-input.component.html',
  styleUrls: ['./agno-agent-chat-input.component.less'],
})
export class AgnoAgentChatInputComponent implements OnInit, AfterViewInit, OnDestroy {
  private workflowStreamStore = inject(WorkflowStreamStore);
  @ViewChild('editor') editorRef: ElementRef<HTMLDivElement> | null = null;
  @ViewChild('fileInput') fileInputRef!: ElementRef<HTMLInputElement>;
  @ViewChild('slashMenuRef') slashMenuRef: ElementRef<HTMLDivElement> | null = null;
  @ViewChild('atMenuRef') atMenuRef: ElementRef<HTMLDivElement> | null = null;
  @ViewChild('workerUnavailableTpl') workerUnavailableTpl: TemplateRef<unknown> | null = null;
  state$ = this.chatState.state$;
  private sub: Subscription | null = null;
  private destroy$ = new Subject<void>();
  isDragOver = false;
  private isComposing = false;
  /** macOS Chrome: compositionend 先于 keydown(Enter) 触发，记录时间戳判断 Enter 是否为 IME 确认键 */
  private compositionEndTime = 0;

  /** 历史消息导航：-1 表示当前编辑草稿，≥0 表示正在浏览历史 */
  private historyIndex = -1;
  /** 保存用户切换历史前的草稿内容 */
  private historyDraft = '';

  slashMenu: SlashMenu = { visible: false, query: '', activeIndex: 0, top: 0, left: 0 };
  atMenu: AtMenu = { visible: false, query: '', activeIndex: 0, top: 0, left: 0 };
  /** 防止 insertWorkerToken 内部 summon 触发订阅回调的重复渲染 */
  private isRenderingWorkerToken = false;

  /** @ 建议列表（从 GlobalState 订阅获取） */
  atSuggestList: AtSuggestItem[] = [];
  private suggestWorkersSub: Subscription | null = null;

  private applyingPromptHint = false;

  get isBlankState(): boolean {
    const state = this.chatState.getState();
    return !state.messages || state.messages.length === 0;
  }

  get filteredSkills(): AvailableSkill[] {
    const available = this.chatState.getState().availableSkills ?? [];
    const q = this.slashMenu.query.toLowerCase();
    if (!q) return available;
    return available.filter((s) => s.skillName.toLowerCase().includes(q) || s.displayName.toLowerCase().includes(q));
  }

  /** 过滤后的 @ 建议列表：排除已召唤的 + 关键字过滤 */
  get filteredAtSuggest(): AtSuggestItem[] {
    const summoned = this.dwState.snapshot;
    const summonedIds = new Set(summoned.map((w) => w.id));
    let list = this.atSuggestList.filter((item) => !summonedIds.has(item.id) && item.isOnline !== false);
    const q = this.atMenu.query.trim().toLowerCase();
    if (q) {
      list = list.filter(
        (item) =>
          item.displayName.toLowerCase().includes(q) ||
          item.name.toLowerCase().includes(q) ||
          (item.description ?? '').toLowerCase().includes(q)
      );
    }
    return list;
  }

  /** 判断 @ 下拉列表中某项前是否需要显示分隔线（第一个 others section 之前） */
  showAtMenuDividerBefore(index: number): boolean {
    if (index === 0) return false;
    const list = this.filteredAtSuggest;
    const current = list[index];
    const prev = list[index - 1];
    return current?.section === 'others' && prev?.section !== 'others';
  }

  constructor(
    private chatState: AgentChatStateService,
    public inputRef: AgentChatInputRefService,
    private dwState: DigitalWorkerStateService,
    private globalState: GlobalStateService,
    private schemaFormState: InputSchemaFormStateService,
    private message: NzMessageService,
    private modal: NzModalService,
    private userRole: UserRoleService,
    private router: Router,
    private userPreference: UserPreferenceService,
  ) {}

  ngOnInit(): void {
    this.sub = this.inputRef.inputMessage$.subscribe((v) => {
      const el = this.editorRef?.nativeElement;
      if (!el) return;
      const currentText = this.getEditorText(el);
      if (currentText === v) return;
      // 聚焦时不覆盖用户正在编辑的内容；空编辑器允许外部写入（分享链接 / 去召唤填 @Tag）
      if (document.activeElement === el && v !== '' && currentText.replace(/\n+$/, '').trim() !== '') return;
      this.setEditorContent(v);
    });

    this.inputRef.workerUnavailableAlert$.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.openWorkerUnavailableModal();
    });

    // 监听 dwState 变化，同步输入框中的 @Tag，并刷新建议提问浮层（取最后一个召唤员工）
    this.dwState.summonedWorkers$.pipe(takeUntil(this.destroy$)).subscribe((workers) => {
      if (this.isRenderingWorkerToken) return; // 避免 insertWorkerToken 内部触发重复渲染
      if (this.dwState.suppressResync) return; // 外部 remove 操作期间跳过
      const el = this.editorRef?.nativeElement;
      if (!el) return;
      const text = this.getEditorText(el).replace(/\n+$/, '');
      if (workers.length > 0 && !text.trim()) {
        this.applySummonedPrefixToEmptyEditor(workers);
        return;
      }
      // 保留光标位置：编辑器聚焦时获取当前偏移，否则不设置
      const offset = document.activeElement === el ? this.getCursorOffset(el) : undefined;
      this.renderEditorWithPrefixStyles(text, offset);
    });

    // 切组/切会话/路由复用本组件时重新聚焦输入框
    // 组别真信号源是 UserRoleService.selectTeamChange；会话切换走 chatState.sessionId
    this.userRole.selectTeamChange
      .pipe(distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => this.focusEditor());
    this.chatState.state$
      .pipe(
        map((s) => s.sessionId),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe(() => this.focusEditor());

    // 订阅推荐数字员工列表（由 settings-modal 推送，切组自动刷新）
    this.suggestWorkersSub = this.globalState.subscribe(SUGGEST_WORKERS_GLOBAL_KEY, (workers: DigitalWorker[]) => {
      this.atSuggestList = (workers ?? []).map((w) => ({
        id: w.id,
        name: w.name,
        displayName: w.displayName,
        description: w.description || '',
        avatar: w.avatar || '',
        agentUrl: w.agentUrl || '',
        samplePrompt: w.samplePrompt || '',
        suggestedPrompts: Array.isArray(w.suggestedPrompts) ? w.suggestedPrompts : [],
        isFavorited: w.isFavorited,
        isOnline: w.isOnline !== false,
        inputSchema: w.agentDetail?.inputSchema || undefined,
        section: w.section || undefined,
      }));
      // 把候选 displayName 注册到全局白名单（用于历史气泡 chip 高亮 +
      // 跨组件共享识别），与 skill 的 availableSkills 起到等价作用。
      this.dwState.registerKnownDisplayNames(this.atSuggestList.map((w) => w.displayName).filter(Boolean));
      // 候选列表更新后回扫一遍当前编辑器文本：若用户已经粘贴/输入过 @worker，
      // 现在才能被识别为 chip 并自动 summon 进会话上下文（与 /skill 的全局
      // availableSkills 行为对齐）。
      const el = this.editorRef?.nativeElement;
      if (el) {
        const text = this.getEditorText(el);
        if (text) {
          const offset = document.activeElement === el ? this.getCursorOffset(el) : undefined;
          this.renderEditorWithPrefixStyles(text, offset);
        }
      }
    });

    this.inputRef.promptHintApply.pipe(takeUntil(this.destroy$)).subscribe((text) => {
      this.applyPromptHintText(text);
    });
  }

  ngOnDestroy(): void {
    this.sub?.unsubscribe();
    this.suggestWorkersSub?.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
  }

  ngAfterViewInit(): void {
    const initial = this.inputRef.inputMessage;
    console.log('[INPUT-DEBUG] ngAfterViewInit', { initial });
    if (initial && this.editorRef?.nativeElement) {
      this.setEditorContent(initial);
    }
    this.focusEditor();
  }

  /** 发送拦截：当前 @ 数字员工不在 suggest 列表 */
  private openWorkerUnavailableModal(): void {
    if (!this.workerUnavailableTpl) return;
    this.modal.create({
      nzContent: this.workerUnavailableTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  /** 进入页面自动聚焦输入框 */
  private focusEditor(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    if (document.activeElement === el) return;
    // rAF 保证 DOM 已稳定（contenteditable 初始渲染）
    requestAnimationFrame(() => {
      if (document.activeElement !== el) {
        el.focus({ preventScroll: true });
        this.setCaretAtOffset(el, this.getEditorText(el).length);
      }
    });
  }

  onEditorInput(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    const cursorOffset = this.getCursorOffset(el);
    const text = this.getEditorText(el);
    if (this.inputRef.inputMessage !== text) {
      this.inputRef.inputMessage = text;
    }

    if (!this.applyingPromptHint && !this.isRenderingWorkerToken && this.dwState.snapshot.length > 0 && !this.dwState.isPromptHintDismissed()) {
      this.dwState.dismissPromptHint();
    }

    // 用户手动输入时重置历史导航状态，保持草稿同步
    if (this.historyIndex !== -1) {
      this.historyIndex = -1;
    }
    this.historyDraft = text;

    // Do not rewrite DOM while IME composition is active, otherwise compositionend may be lost.
    // But still update menus so the filter responds to IME input in real time.
    if (this.isComposing) {
      this.inputRef.notifyUserInput(text);
      this.updateSlashMenu();
      this.updateAtMenu();
      return;
    }

    this.syncSummonedWorkersFromText(text);
    this.renderEditorWithPrefixStyles(text, cursorOffset);
    this.inputRef.notifyUserInput(text);
    this.updateSlashMenu();
    this.updateAtMenu();
  }

  onKeyDown(e: KeyboardEvent): void {
    const isPlainEnter = e.key === 'Enter' && !e.shiftKey && !e.ctrlKey && !e.metaKey && !e.altKey;
    const isCtrlEnter = e.key === 'Enter' && (e.ctrlKey || e.metaKey) && !e.shiftKey && !e.altKey;
    const shouldSubmit = this.inputRef.sendShortcut === 'ctrlEnter' ? isCtrlEnter : isPlainEnter;

    // IME 状态检测：
    // - macOS Safari:  compositionend 先于 keydown(Enter)，此时 isComposing=false 但 justEndedComposition=true
    // - macOS Chrome / Windows: keydown(Enter) 先于 compositionend，e.isComposing=true / keyCode=229
    const justEndedComposition = (Date.now() - this.compositionEndTime) < 50;
    const isImeComposing = this.isComposing || justEndedComposition || e.isComposing || (e as KeyboardEvent & { keyCode?: number }).keyCode === 229;

    if (isPlainEnter) {
      console.log('[IME-DEBUG] keydown Enter', {
        key: e.key,
        'e.isComposing': e.isComposing,
        keyCode: (e as KeyboardEvent & { keyCode?: number }).keyCode,
        isComposing: this.isComposing,
        compositionEndTime: this.compositionEndTime,
        msSinceCompositionEnd: Date.now() - this.compositionEndTime,
        justEndedComposition,
        isImeComposing,
        shouldSubmit,
      });
    }

    if (this.isComposing && !isImeComposing) {
      this.isComposing = false;
    }

    if (shouldSubmit && isImeComposing) {
      // 无论平台，IME 确认 Enter 只落字不发送：
      // - macOS Safari: compositionend 已先触发，preventDefault 阻止多余换行
      // - macOS Chrome / Windows: keydown 先于 compositionend，preventDefault 阻止换行，
      //   compositionend 后不自动提交，用户再按 Enter 发送
      console.log('[IME-DEBUG] → IME Enter: preventDefault only, not sending');
      e.preventDefault();
      return;
    }

    // 历史消息上下键导航（菜单未打开时生效）
    if (!this.atMenu.visible && !this.slashMenu.visible && !isImeComposing) {
      if (e.key === 'ArrowUp' && this.isCursorAtStart()) {
        e.preventDefault();
        this.navigateHistory('prev');
        return;
      }
      if (e.key === 'ArrowDown' && this.isCursorAtEnd()) {
        e.preventDefault();
        this.navigateHistory('next');
        return;
      }
    }

    // @ 菜单键盘导航
    if (this.atMenu.visible) {
      if (e.key === 'ArrowDown') {
        e.preventDefault();
        this.atMenu.activeIndex = Math.min(this.atMenu.activeIndex + 1, this.filteredAtSuggest.length - 1);
        this.scrollMenuActiveItem(this.atMenuRef, this.atMenu.activeIndex, 'at-menu__item');
        return;
      }
      if (e.key === 'ArrowUp') {
        e.preventDefault();
        this.atMenu.activeIndex = Math.max(this.atMenu.activeIndex - 1, 0);
        this.scrollMenuActiveItem(this.atMenuRef, this.atMenu.activeIndex, 'at-menu__item');
        return;
      }
      if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        const item = this.filteredAtSuggest[this.atMenu.activeIndex];
        if (item) this.onAtMenuClick(item);
        return;
      }
      if (e.key === 'Escape') {
        e.preventDefault();
        this.closeAtMenu();
        return;
      }
    }

    // / 菜单键盘导航
    if (this.slashMenu.visible) {
      if (e.key === 'ArrowDown') {
        e.preventDefault();
        this.slashMenu.activeIndex = Math.min(this.slashMenu.activeIndex + 1, this.filteredSkills.length - 1);
        this.scrollMenuActiveItem(this.slashMenuRef, this.slashMenu.activeIndex, 'slash-menu__item');
        return;
      }
      if (e.key === 'ArrowUp') {
        e.preventDefault();
        this.slashMenu.activeIndex = Math.max(this.slashMenu.activeIndex - 1, 0);
        this.scrollMenuActiveItem(this.slashMenuRef, this.slashMenu.activeIndex, 'slash-menu__item');
        return;
      }
      if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        const skill = this.filteredSkills[this.slashMenu.activeIndex];
        if (skill) this.insertSkillToken(skill);
        return;
      }
      if (e.key === 'Escape') {
        e.preventDefault();
        this.closeSlashMenu();
        return;
      }
    }

    if (this.inputRef.sendShortcut === 'ctrlEnter' && isPlainEnter && !isImeComposing) {
      e.preventDefault();
      this.insertTextAtCursor('\n');
      return;
    }

    if (shouldSubmit && !isImeComposing && this.inputRef.getCanSend()) {
      e.preventDefault();
      this.inputRef.submit();
    }
  }

  onCompositionStart(): void {
    this.isComposing = true;
    this.compositionEndTime = 0;
    console.log('[IME-DEBUG] compositionstart');
  }

  /** 全局快捷键：由用户偏好服务动态决定按键与启用状态 */
  @HostListener('document:keydown', ['$event'])
  onGlobalKeydown(e: KeyboardEvent): void {
    if (!this.userPreference.matchShortcut('new_chat', e)) return;
    e.preventDefault();
    if (this.isBlankState) {
      this.focusEditor();
    } else {
      this.startNewChat();
    }
  }

  /** 触发新建会话（等价于点击「新建会话」按钮） */
  private startNewChat(): void {
    this.chatState.setSessionId(null);
    this.chatState.setMessages([]);
    this.workflowStreamStore.setActiveSession(null);
    this.inputRef.resetForNewChat();
    this.inputRef.inputMessage = '';
    const currentParams = { ...this.router.routerState.snapshot.root.queryParams };
    delete currentParams['session'];
    this.router.navigate(['/'], {
      queryParams: currentParams,
      replaceUrl: true,
    });
    this.focusEditor();
  }

  onCompositionEnd(): void {
    this.isComposing = false;
    this.compositionEndTime = Date.now();
    console.log('[IME-DEBUG] compositionend, time=', this.compositionEndTime);
    this.onEditorInput();
    // 统一不在此处提交：要求用户再按 Enter 发送，与各平台 IME 行为对齐。
  }

  onEditorBlur(): void {
    this.isComposing = false;
    this.compositionEndTime = 0;
  }

  onSlashMenuClick(skill: AvailableSkill): void {
    this.insertSkillToken(skill);
  }

  onAtMenuClick(item: AtSuggestItem): void {
    this.closeAtMenu();

    // 从列表中已获取的 inputSchema 判断是否为 schema 类型
    const inputSchema = item.inputSchema;
    if (inputSchema && typeof inputSchema === 'object' && Object.keys(inputSchema).length > 0) {
      // schema 类型员工，前置校验
      if (this.dwState.snapshot.length > 0) {
        this.message.warning('该数字员工只能单独召唤');
        return;
      }

      this.schemaFormState.activate(
        { id: item.id, name: item.name, displayName: item.displayName, avatar: item.avatar },
        inputSchema
      );
      const el = this.editorRef?.nativeElement;
      if (el) {
        el.innerText = '';
        this.inputRef.inputMessage = '';
      }
    } else {
      // 普通员工，正常插入 token
      this.insertWorkerToken(item);
    }
  }

  onPaste(e: ClipboardEvent): void {
    // 处理粘贴的文件（截图、文件管理器复制的图片/文件等），与拖拽/点击附件按钮共用 addFiles 通道
    const pastedFiles = this.extractClipboardFiles(e.clipboardData);
    if (pastedFiles.length > 0) {
      e.preventDefault();
      this.inputRef.addFiles(pastedFiles);
      return;
    }

    e.preventDefault();
    const text = e.clipboardData?.getData('text/plain') ?? '';
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    const sel = window.getSelection();
    const range = sel?.rangeCount ? sel.getRangeAt(0) : null;
    if (range && el.contains(range.commonAncestorContainer)) {
      range.deleteContents();
      range.insertNode(document.createTextNode(text));
      range.collapse(false);
    } else {
      el.innerText = this.getEditorText(el) + text;
    }
    this.onEditorInput();
  }

  /**
   * 从剪贴板中提取所有文件。优先使用 `DataTransfer.files`，回退到扫描 `items` 中
   * kind === 'file' 的条目，兼容部分浏览器（图片粘贴）只在 items 中暴露文件的情况。
   */
  private extractClipboardFiles(cd: DataTransfer | null): File[] {
    if (!cd) return [];
    if (cd.files && cd.files.length > 0) {
      return Array.from(cd.files);
    }
    const out: File[] = [];
    if (cd.items) {
      for (let i = 0; i < cd.items.length; i++) {
        const item = cd.items[i];
        if (item.kind === 'file') {
          const f = item.getAsFile();
          if (f) out.push(f);
        }
      }
    }
    return out;
  }

  private insertTextAtCursor(text: string): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;

    el.focus();
    const sel = window.getSelection();
    const range = sel?.rangeCount ? sel.getRangeAt(0) : null;
    if (range && el.contains(range.commonAncestorContainer)) {
      range.deleteContents();
      const textNode = document.createTextNode(text);
      range.insertNode(textNode);
      range.setStart(textNode, textNode.length);
      range.collapse(true);
      sel?.removeAllRanges();
      sel?.addRange(range);
    } else {
      el.appendChild(document.createTextNode(text));
      this.setCaretAtOffset(el, this.getEditorText(el).length);
    }

    this.onEditorInput();
    this.renderEditorWithPrefixStyles(this.inputRef.inputMessage, this.inputRef.inputMessage.length);
  }

  onDragOver(e: DragEvent): void {
    e.preventDefault();
    e.stopPropagation();
    if (e.dataTransfer?.types.includes('Files')) {
      this.isDragOver = true;
    }
  }

  onDragLeave(e: DragEvent): void {
    e.preventDefault();
    e.stopPropagation();
    const container = e.currentTarget as HTMLElement;
    const relatedTarget = e.relatedTarget as Node | null;
    if (!relatedTarget || !container.contains(relatedTarget)) {
      this.isDragOver = false;
    }
  }

  onDrop(e: DragEvent): void {
    e.preventDefault();
    e.stopPropagation();
    this.isDragOver = false;
    const files = e.dataTransfer?.files;
    if (files && files.length > 0) {
      this.inputRef.addFiles(files);
    }
  }

  onFileSelected(event: Event): void {
    const input = event.target as HTMLInputElement;
    if (input.files && input.files.length > 0) {
      this.inputRef.addFiles(input.files);
      input.value = '';
    }
  }

  onContainerClick(event: MouseEvent): void {
    const editor = this.editorRef?.nativeElement;
    if (!editor) return;

    const target = event.target as Node | null;
    if (target && editor.contains(target)) {
      return;
    }

    this.focusEditorToEnd();
  }

  triggerFileSelect(): void {
    this.fileInputRef?.nativeElement.click();
  }

  closeSlashMenu(): void {
    if (this.slashMenu.visible) {
      this.slashMenu = { ...this.slashMenu, visible: false };
    }
  }

  closeAtMenu(): void {
    if (this.atMenu.visible) {
      this.atMenu = { ...this.atMenu, visible: false };
    }
  }

  /** 外部召唤（分享链接 / 广场去召唤）时，空输入框补上 @Tag，且不关掉建议浮层 */
  private applySummonedPrefixToEmptyEditor(workers: SummonedWorker[]): void {
    const prefix = workers.map((w) => `@${w.displayName} `).join('');
    if (!prefix) return;
    this.isRenderingWorkerToken = true;
    if (this.inputRef.inputMessage !== prefix) {
      this.inputRef.inputMessage = prefix;
    }
    this.renderEditorWithPrefixStyles(prefix, prefix.length);
    this.isRenderingWorkerToken = false;
  }

  private applyPromptHintText(text: string): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    this.applyingPromptHint = true;
    const current = this.getEditorText(el);
    const body = this.stripCompletedPrefixTokens(current);
    const prefix = current.slice(0, current.length - body.length);
    const newText = prefix + text;
    if (this.inputRef.inputMessage !== newText) {
      this.inputRef.inputMessage = newText;
    }
    this.renderEditorWithPrefixStyles(newText, newText.length);
    this.inputRef.notifyUserInput(newText);
    this.applyingPromptHint = false;
    this.focusEditorToEnd();
  }

  /** 外部调用：打开 @ 菜单（工具栏按钮触发） */
  openAtMenuFromToolbar(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;

    // 在编辑器末尾插入 @ 字符（使用 Selection API 避免破坏已有 DOM 结构）
    el.focus();
    const text = this.getEditorText(el);
    const needsSpace = text.length > 0 && !text.endsWith(' ') && !text.endsWith('\n');
    const insertText = needsSpace ? ' @' : '@';
    const sel = window.getSelection();
    if (sel) {
      sel.selectAllChildren(el);
      sel.collapseToEnd();
      document.execCommand('insertText', false, insertText);
    }
    const updatedText = el.innerText ?? '';
    this.inputRef.inputMessage = updatedText;
    this.inputRef.notifyUserInput(updatedText);

    const rect = this.getCaretRect();
    if (rect) {
      const position = this.getMenuPosition(rect);
      this.atMenu = {
        visible: true,
        query: '',
        activeIndex: 0,
        top: position.top,
        left: position.left,
      };
    }
  }

  // ─── Menu Scroll ───

  /**
   * 滚动菜单容器，使第 index 个子元素进入可视区域
   */
  private scrollMenuActiveItem(menuRef: ElementRef<HTMLDivElement> | null, index: number, itemClass?: string): void {
    if (!menuRef?.nativeElement) return;
    requestAnimationFrame(() => {
      const container = menuRef.nativeElement;
      const selector = itemClass ? `.${itemClass}` : '[class*="__item"]:not([class*="__item-"])';
      const items = container.querySelectorAll<HTMLElement>(selector);
      const target = items[index];
      if (!target) return;
      target.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    });
  }

  // ─── History Navigation ───

  /** 判断光标是否在输入框起始位置（offset === 0） */
  private isCursorAtStart(): boolean {
    const el = this.editorRef?.nativeElement;
    if (!el) return false;
    return this.getCursorOffset(el) === 0;
  }

  /** 判断光标是否在输入框末尾 */
  private isCursorAtEnd(): boolean {
    const el = this.editorRef?.nativeElement;
    if (!el) return false;
    const text = el.innerText ?? '';
    return this.getCursorOffset(el) >= text.length;
  }

  /** 获取当前 session 内所有用户消息（按时间升序） */
  private getUserHistoryMessages(): string[] {
    const messages = this.chatState.getState().messages ?? [];
    return messages.filter((m) => m.role === 'user' && (m.content ?? '').trim().length > 0).map((m) => (m.content ?? '').trim());
  }

  /**
   * 导航历史消息
   * @param dir 'prev' 向上（更早的消息）| 'next' 向下（更新的消息）
   */
  private navigateHistory(dir: 'prev' | 'next'): void {
    const history = this.getUserHistoryMessages();
    if (history.length === 0) return;

    const el = this.editorRef?.nativeElement;
    if (!el) return;

    if (dir === 'prev') {
      // 第一次按上键时保存当前草稿
      if (this.historyIndex === -1) {
        this.historyDraft = this.getEditorText(el);
      }
      // 向更早的历史导航（index 从 history.length-1 递减到 0）
      if (this.historyIndex === -1) {
        this.historyIndex = history.length - 1;
      } else if (this.historyIndex > 0) {
        this.historyIndex--;
      } else {
        // 已到最早，不再移动
        return;
      }
      this.setEditorContent(history[this.historyIndex]);
      this.inputRef.inputMessage = history[this.historyIndex];
      this.inputRef.notifyUserInput(history[this.historyIndex]);
      // 光标移到开头，方便继续按上键
      this.moveCursorToStart(el);
    } else {
      // 向更新的历史导航
      if (this.historyIndex === -1) return; // 已在草稿状态，无需向下
      if (this.historyIndex < history.length - 1) {
        this.historyIndex++;
        this.setEditorContent(history[this.historyIndex]);
      this.inputRef.inputMessage = history[this.historyIndex];
      this.inputRef.notifyUserInput(history[this.historyIndex]);
        // 光标移到末尾，方便继续按下键
        this.moveCursorToEnd(el);
      } else {
        // 回到草稿
        this.historyIndex = -1;
        this.setEditorContent(this.historyDraft);
        this.inputRef.inputMessage = this.historyDraft;
        this.inputRef.notifyUserInput(this.historyDraft);
        this.moveCursorToEnd(el);
      }
    }
  }

  /** 将光标移动到编辑器起始位置 */
  private moveCursorToStart(el: HTMLDivElement): void {
    const sel = window.getSelection();
    if (!sel) return;
    const range = document.createRange();
    const firstChild = el.firstChild;
    if (firstChild) {
      range.setStart(firstChild, 0);
    } else {
      range.setStart(el, 0);
    }
    range.collapse(true);
    sel.removeAllRanges();
    sel.addRange(range);
  }

  /** 将光标移动到编辑器末尾 */
  private moveCursorToEnd(el: HTMLDivElement): void {
    const sel = window.getSelection();
    if (!sel) return;
    const range = document.createRange();
    range.selectNodeContents(el);
    range.collapse(false);
    sel.removeAllRanges();
    sel.addRange(range);
  }

  // ─── Private ───

  /**
   * 合并的"已知 worker 白名单"数据：
   * - `names` —— 当前已召唤 ∪ atSuggestList ∪ knownDisplayNames，按字符串长度降序，
   *   贪心匹配时优先匹配较长的 displayName，避免 `@张三` 误把 `@张三丰` 截短。
   * - `candidateMap` —— displayName → 完整 AtSuggestItem，用于对粘贴/输入识别出的
   *   合法 token 自动 `dwState.summon(...)`，让 chip 持久化进会话上下文。
   * - `nameSet` —— displayName 全集，供 fallback 分支判定 token.valid。
   *
   * 之所以三个 set 合并：
   * - dwState.snapshot：当前会话已召唤（最权威，含完整元数据）
   * - atSuggestList：本组件已加载的候选列表（含完整元数据，可用于 summon）
   * - knownDisplayNames：跨会话/页面刷新持久化的曾用名（仅有 name，没有完整对象，
   *   只用于"识别成 chip"，无法 summon）
   */
  private getKnownWorkerLookup(): {
    names: string[];
    candidateMap: Map<string, AtSuggestItem>;
    nameSet: Set<string>;
  } {
    const candidateMap = new Map<string, AtSuggestItem>();
    for (const item of this.atSuggestList) {
      if (item?.displayName) candidateMap.set(item.displayName, item);
    }
    const nameSet = new Set<string>();
    for (const w of this.dwState.snapshot) {
      if (w.displayName) nameSet.add(w.displayName);
    }
    candidateMap.forEach((_, name) => nameSet.add(name));
    const known = this.dwState.knownDisplayNamesSnapshot;
    if (known) known.forEach((name) => nameSet.add(name));
    const names = [...nameSet].sort((a, b) => b.length - a.length);
    return { names, candidateMap, nameSet };
  }

  /**
   * 从当前文本前缀中解析 @workerName Token（基于已知 worker 列表贪心匹配），
   * 与已召唤列表对比，释放文本中已不存在的 worker。
   */
  private syncSummonedWorkersFromText(text: string): void {
    const summoned = this.dwState.snapshot;
    if (summoned.length === 0) return;

    // 用合并白名单做贪心匹配（含 atSuggestList / knownDisplayNames），
    // 避免长 displayName 被截断为短前缀后误判 worker 已被删除。
    const { names: workerNames } = this.getKnownWorkerLookup();
    const presentNames = new Set<string>();
    let remaining = text ?? '';
    let matched = true;
    while (matched && remaining.length > 0) {
      matched = false;
      // 跳过 /skill（允许末尾无空格）
      const skillMatch = /^\/[^\s@\/]+\s*/.exec(remaining);
      if (skillMatch) {
        remaining = remaining.slice(skillMatch[0].length);
        matched = true;
        continue;
      }
      // @worker 贪心匹配
      if (remaining.startsWith('@')) {
        const afterAt = remaining.slice(1);
        for (const name of workerNames) {
          if (afterAt.startsWith(name)) {
            const afterName = afterAt.slice(name.length);
            if (afterName.length === 0 || /^\s/.test(afterName)) {
              const wsMatch = afterName.match(/^\s+/);
              const ws = wsMatch ? wsMatch[0] : '';
              remaining = afterName.slice(ws.length);
              presentNames.add(name);
              matched = true;
              break;
            }
          }
        }
        if (matched) continue;
        // 兜底：不含空格的 @Token（允许末尾无空格）
        const fallback = /^@([^\s@\/]+)\s*/.exec(remaining);
        if (fallback) {
          presentNames.add(fallback[1]);
          remaining = remaining.slice(fallback[0].length);
          matched = true;
          continue;
        }
      }
    }

    // 移除不在前缀中的已召唤 worker
    this.isRenderingWorkerToken = true;
    for (const worker of summoned) {
      if (!presentNames.has(worker.displayName)) {
        this.dwState.remove(worker.id);
      }
    }
    this.isRenderingWorkerToken = false;
  }

  /**
   * 剥离文本前部所有已完成的前缀 Token（@worker / /skill），
   * 基于合并白名单做贪心匹配，支持含空格的 displayName。
   * 返回剥离后的剩余文本。
   *
   * 注意：只有 Token 后面**跟着空格**才视为"已完成"；
   * 末尾不带空格的 @xxx 或 /xxx 视为用户正在输入的 query，不会被剥离。
   */
  private stripCompletedPrefixTokens(text: string): string {
    const { names: workerNames } = this.getKnownWorkerLookup();
    let remaining = text;
    let matched = true;
    while (matched && remaining.length > 0) {
      matched = false;
      // 尝试匹配 /skill —— 必须后跟至少一个空格才视为已完成
      const skillMatch = /^\/[^\s@\/]+\s+/.exec(remaining);
      if (skillMatch) {
        remaining = remaining.slice(skillMatch[0].length);
        matched = true;
        continue;
      }
      // 尝试匹配 @worker（含空格的已知 worker 优先贪心匹配）
      if (remaining.startsWith('@')) {
        const afterAt = remaining.slice(1);
        for (const name of workerNames) {
          if (afterAt.startsWith(name)) {
            const afterName = afterAt.slice(name.length);
            // 已知 worker 必须后跟空格或到文本末尾才视为已完成
            if (/^\s/.test(afterName)) {
              const wsMatch = afterName.match(/^\s+/);
              const ws = wsMatch ? wsMatch[0] : '';
              remaining = afterName.slice(ws.length);
              matched = true;
              break;
            }
            // worker name 正好在末尾（无后续字符）——也视为已完成（用户可能正在光标末尾再输入新 Token）
            if (afterName.length === 0) {
              remaining = '';
              matched = true;
              break;
            }
          }
        }
        if (matched) continue;
        // 兜底：不含空格的未知 @Token —— 必须后跟至少一个空格才视为已完成
        const fallback = /^@([^\s@\/]+)\s+/.exec(remaining);
        if (fallback) {
          remaining = remaining.slice(fallback[0].length);
          matched = true;
          continue;
        }
      }
    }
    return remaining;
  }

  private updateSlashMenu(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) {
      this.closeSlashMenu();
      return;
    }

    const text = this.getEditorText(el);
    const cursorOffset = this.getCursorOffset(el);
    const textUpToCursor = text.substring(0, cursorOffset);

    // 剥离已完成前缀后，检查剩余部分是否是 /query
    const afterPrefix = this.stripCompletedPrefixTokens(textUpToCursor);
    const match = /^\/([\w\-]*)$/.exec(afterPrefix);
    if (!match) {
      this.closeSlashMenu();
      return;
    }

    const query = match[1];
    this.slashMenu = { ...this.slashMenu, query };
    if (this.filteredSkills.length === 0) {
      this.closeSlashMenu();
      return;
    }

    const rect = this.getCaretRect();
    if (!rect) {
      this.closeSlashMenu();
      return;
    }

    const position = this.getMenuPosition(rect);

    this.slashMenu = {
      visible: true,
      query,
      activeIndex: 0,
      top: position.top,
      left: position.left,
    };
  }

  private updateAtMenu(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) {
      this.closeAtMenu();
      return;
    }

    const text = this.getEditorText(el);
    const cursorOffset = this.getCursorOffset(el);
    const textUpToCursor = text.substring(0, cursorOffset);

    // 剥离已完成前缀后，检查剩余部分是否是 @query
    const afterPrefix = this.stripCompletedPrefixTokens(textUpToCursor);
    const match = /^@([^\s@\/]*)$/.exec(afterPrefix);
    if (!match) {
      this.closeAtMenu();
      return;
    }

    const query = match[1];
    this.atMenu = { ...this.atMenu, query };

    if (this.filteredAtSuggest.length === 0) {
      this.closeAtMenu();
      return;
    }

    const rect = this.getCaretRect();
    if (!rect) {
      this.closeAtMenu();
      return;
    }

    const position = this.getMenuPosition(rect);

    this.atMenu = {
      visible: true,
      query,
      activeIndex: 0,
      top: position.top,
      left: position.left,
    };
  }

  private insertSkillToken(skill: AvailableSkill): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;

    const cursorOffset = this.getCursorOffset(el);
    const text = this.getEditorText(el);
    const textUpToCursor = text.substring(0, cursorOffset);

    const stripped = this.stripCompletedPrefixTokens(textUpToCursor);
    const slashMatch = /^\/([\w\-]*)$/.exec(stripped);
    if (!slashMatch) {
      this.closeSlashMenu();
      return;
    }

    const slashPos = textUpToCursor.length - stripped.length;
    const afterCursor = text.substring(cursorOffset);

    const newToken = `/${skill.skillName} `;
    const newText = text.substring(0, slashPos) + newToken + afterCursor;

    el.innerText = newText;
    this.setCaretAtOffset(el, slashPos + newToken.length);

    this.onEditorInput();
    this.closeSlashMenu();
  }

  private insertWorkerToken(item: AtSuggestItem): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;

    // 先获取光标位置和文本（在 DOM 被任何副作用修改之前）
    // 注意：剥离零宽字符 \u200B 与尾部换行 \n（contenteditable div 的默认产物），
    // 否则它们会污染 newText，使 chip 后追加的 suffix 含 \n，导致光标视觉换行。
    const cursorOffset = this.getCursorOffset(el);
    const text = (el.innerText ?? '').replace(/\u200B/g, '').replace(/\n+$/, '');
    const textUpToCursor = text.substring(0, Math.min(cursorOffset, text.length));

    // 找到 @ 触发位置：剥离已完成前缀后定位 @
    const stripped = this.stripCompletedPrefixTokens(textUpToCursor);
    const atMatch = /^@([^\s@\/]*)$/.exec(stripped);
    if (!atMatch) {
      this.closeAtMenu();
      return;
    }

    const atPos = textUpToCursor.length - stripped.length;
    const afterCursor = text.substring(cursorOffset);

    const newToken = `@${item.displayName} `;
    const newText = text.substring(0, atPos) + newToken + afterCursor;

    // 先写入 DOM，再注册 summon（防止订阅回调覆盖 DOM + 光标）
    this.isRenderingWorkerToken = true;
    el.innerText = newText;
    if (this.inputRef.inputMessage !== newText) {
      this.inputRef.inputMessage = newText;
    }

    // 注册到已召唤列表（此时 isRenderingWorkerToken=true，订阅回调跳过）
    this.dwState.summon(toSummonedWorker(item));
    this.isRenderingWorkerToken = false;

    // 渲染 chip 样式 + 定位光标到末尾
    this.renderEditorWithPrefixStyles(newText, newText.length);
    this.inputRef.notifyUserInput(newText);
    this.closeAtMenu();
  }

  private getCursorOffset(el: HTMLElement): number {
    const sel = window.getSelection();
    if (!sel || sel.rangeCount === 0) return 0;
    const range = sel.getRangeAt(0);
    const preRange = range.cloneRange();
    preRange.selectNodeContents(el);
    preRange.setEnd(range.startContainer, range.startOffset);
    return preRange.toString().length;
  }

  private getCaretRect(): DOMRect | null {
    const sel = window.getSelection();
    if (!sel || sel.rangeCount === 0) return null;
    const range = sel.getRangeAt(0).cloneRange();
    range.collapse(true);
    const rect = range.getBoundingClientRect();
    if (!rect || (rect.top === 0 && rect.left === 0 && rect.width === 0)) return null;
    return rect;
  }

  private getMenuPosition(rect: DOMRect): { top: number; left: number } {
    const containingRect = this.getFixedContainingBlockRect();
    return {
      top: rect.top - containingRect.top,
      left: rect.left - containingRect.left,
    };
  }

  private getFixedContainingBlockRect(): { top: number; left: number } {
    let node = this.editorRef?.nativeElement?.parentElement ?? null;
    while (node) {
      const style = window.getComputedStyle(node);
      if (this.createsFixedContainingBlock(style)) {
        const rect = node.getBoundingClientRect();
        return { top: rect.top, left: rect.left };
      }
      node = node.parentElement;
    }
    return { top: 0, left: 0 };
  }

  private createsFixedContainingBlock(style: CSSStyleDeclaration): boolean {
    const extendedStyle = style as CSSStyleDeclaration & {
      backdropFilter?: string;
      webkitBackdropFilter?: string;
    };
    const contain = style.contain ?? '';
    const willChange = style.willChange ?? '';
    const backdropFilter = extendedStyle.backdropFilter ?? 'none';
    const webkitBackdropFilter = extendedStyle.webkitBackdropFilter ?? 'none';
    return (
      style.transform !== 'none' ||
      style.filter !== 'none' ||
      backdropFilter !== 'none' ||
      webkitBackdropFilter !== 'none' ||
      style.perspective !== 'none' ||
      /(layout|paint|strict|content)/.test(contain) ||
      /(transform|filter|backdrop-filter|perspective)/.test(willChange)
    );
  }

  private setCaretAtOffset(el: HTMLElement, offset: number): void {
    const sel = window.getSelection();
    if (!sel) return;
    const range = document.createRange();
    const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT, null);
    let remaining = offset;
    let textNode = walker.nextNode() as Text | null;
    while (textNode) {
      if (remaining <= textNode.length) {
        range.setStart(textNode, remaining);
        range.collapse(true);
        sel.removeAllRanges();
        sel.addRange(range);
        return;
      }
      remaining -= textNode.length;
      textNode = walker.nextNode() as Text | null;
    }
    range.selectNodeContents(el);
    range.collapse(false);
    sel.removeAllRanges();
    sel.addRange(range);
  }

  private setEditorContent(text: string): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    this.renderEditorWithPrefixStyles(text);
  }

  /**
   * 统一渲染 @worker 和 /skill 前缀为可视 Chip。
   * 同时处理纯文本 body 部分。
   */
  private renderEditorWithPrefixStyles(text: string, cursorOffset?: number): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    const scopedAttrName = this.getNgContentAttrName(el);

    // 构建 skill 查找表
    const skills: SkillPrefixSkill[] = (this.chatState.getState().availableSkills ?? []).map((s) => ({
      skillId: s.skillId,
      skillName: s.skillName,
    }));
    const skillMap = new Map(skills.map((s) => [s.skillName.toLowerCase(), s]));

    // 构建 worker 查找表
    const { names: workerNamesSorted, candidateMap: workerCandidateMap, nameSet: workerNameSet } = this.getKnownWorkerLookup();

    // 状态驱动前缀解析：基于已知 worker 列表做贪心匹配，支持含空格 displayName
    interface PToken {
      type: 'worker' | 'skill';
      raw: string;
      name: string;
      valid: boolean;
    }
    const tokens: PToken[] = [];
    let remaining = text ?? '';
    let tokenMatched = true;
    while (tokenMatched && remaining.length > 0) {
      tokenMatched = false;
      // 尝试匹配 /skill（允许末尾无空格）
      // 注意：chip 的"贴附空白"只吃一个普通空格 ' '，避免把用户主动输入的 \n、\t、
      // 第二个空格也算作 chip 后缀（否则换行/排版会被吃掉）。
      const skillMatch = /^\/([^\s@\/]+)( ?)/.exec(remaining);
      if (skillMatch) {
        const raw = skillMatch[0];
        const name = skillMatch[1];
        tokens.push({ type: 'skill', raw, name, valid: !!skillMap.get(name.toLowerCase()) });
        remaining = remaining.slice(raw.length);
        tokenMatched = true;
        continue;
      }
      // 尝试匹配 @worker（贪心匹配已知含空格名称）
      if (remaining.startsWith('@')) {
        const afterAt = remaining.slice(1);
        let found = false;
        for (const wName of workerNamesSorted) {
          if (afterAt.startsWith(wName)) {
            const afterName = afterAt.slice(wName.length);
            if (afterName.length === 0 || /^\s/.test(afterName)) {
              // 只吃一个紧贴的普通空格作 chip 粘附；其它空白（\n/\t/续后空格）留给 remaining。
              const ws = afterName.startsWith(' ') ? ' ' : '';
              const raw = `@${wName}${ws}`;
              tokens.push({ type: 'worker', raw, name: wName, valid: true });
              remaining = remaining.slice(raw.length);
              tokenMatched = true;
              found = true;
              break;
            }
          }
        }
        if (found) continue;
        // 兜底：不含空格的 @Token（同上，仅贴附一个空格）
        const fallback = /^@([^\s@\/]+)( ?)/.exec(remaining);
        if (fallback) {
          const raw = fallback[0];
          const name = fallback[1];
          tokens.push({ type: 'worker', raw, name, valid: workerNameSet.has(name) });
          remaining = remaining.slice(raw.length);
          tokenMatched = true;
          continue;
        }
      }
    }

    const hasValidToken = tokens.some((t) => t.valid);

    // 自动 summon：粘贴或直接输入识别出的 @worker token
    // 仅 atSuggestList 中存在的 worker 才能 summon（needs id/avatar/agentUrl 等元数据）；
    // 仅在 knownDisplayNames 中的曾用名只渲染 chip，不进入会话上下文。
    const toSummon: AtSuggestItem[] = [];
    for (const token of tokens) {
      if (token.type !== 'worker' || !token.valid) continue;
      if (this.dwState.findByDisplayName(token.name)) continue;
      const candidate = workerCandidateMap.get(token.name);
      if (candidate) toSummon.push(candidate);
    }
    if (toSummon.length > 0) {
      // 用 isRenderingWorkerToken 屏蔽 dwState.summonedWorkers$ 的同步回调，
      // 避免触发外部订阅再次 render（本函数自己就在 render，重复一次纯属浪费）。
      this.isRenderingWorkerToken = true;
      for (const c of toSummon) {
        this.dwState.summon(toSummonedWorker(c), { showHint: false });
      }
      this.isRenderingWorkerToken = false;
    }

    if (!hasValidToken) {
      const displayText = text.endsWith('\n') ? `${text}\u200B` : text;
      // 残留 chip 检测：当浏览器原生 backspace 删掉 chip 内字符时，
      // innerText 已与目标 text 一致，但 chip 元素仍在 DOM 中（背景色残留）。
      // 此时必须强制重建为纯文本节点，避免出现"绿色包裹但已不是召唤"的视觉假象。
      const hasStaleChip = !!el.querySelector('.workflow-user-message__worker, .workflow-user-message__skill');
      if (hasStaleChip || this.getEditorText(el) !== text || el.textContent !== displayText) {
        el.textContent = displayText;
      }
      if (typeof cursorOffset === 'number') {
        this.setCaretAtOffset(el, cursorOffset);
      }
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const token of tokens) {
      if (!token.valid) {
        fragment.appendChild(document.createTextNode(token.raw));
        continue;
      }

      const chip = document.createElement('span');
      chip.className = token.type === 'worker' ? 'workflow-user-message__worker' : 'workflow-user-message__skill';
      if (scopedAttrName) {
        chip.setAttribute(scopedAttrName, '');
      }
      const sigil = token.type === 'worker' ? '@' : '/';
      chip.textContent = `${sigil}${token.name}`;
      fragment.appendChild(chip);

      // 从 raw 中提取 chip 之后的空白后缀（最多一个普通空格）
      const suffix = token.raw.slice(`${sigil}${token.name}`.length);
      if (suffix) {
        fragment.appendChild(document.createTextNode(suffix));
      }
    }

    if (remaining) {
      fragment.appendChild(document.createTextNode(remaining));
    }

    // 末尾若是孤立换行，contenteditable 不会渲染出可视的下一行；
    // 追加一个零宽字符 \u200B 作"换行占位"，让光标显式跳到下一行。
    // getEditorText 已剔除 \u200B，不会污染发送内容。
    if (text.endsWith('\n')) {
      fragment.appendChild(document.createTextNode('\u200B'));
    }

    el.textContent = '';
    el.appendChild(fragment);

    if (typeof cursorOffset === 'number') {
      this.setCaretAtOffset(el, cursorOffset);
    }
  }

  private getNgContentAttrName(el: HTMLElement): string | null {
    const names = el.getAttributeNames?.() ?? [];
    return names.find((name) => name.startsWith('_ngcontent-')) ?? null;
  }

  private getEditorText(el: HTMLElement): string {
    return (el.innerText ?? '').replace(/\u200B/g, '');
  }

  private focusEditorToEnd(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;

    el.focus();
    this.setCaretAtOffset(el, this.getEditorText(el).length);
  }
}
