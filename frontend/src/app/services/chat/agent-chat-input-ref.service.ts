import { Injectable, inject } from '@angular/core';
import { BehaviorSubject, combineLatest, Observable, Subject } from 'rxjs';
import { distinctUntilChanged, map } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentChatStateService } from './agent-chat-state.service';
import { parseSkillPrefix } from './skill-prefix.util';
import { AgentWsStreamService, WsUploadedFile } from './agent-ws-stream.service';
import { FileUploadService } from './file-upload.service';
import { ResourcePreviewService } from '../preview/resource-preview.service';
import { DigitalWorkerStateService, SummonedWorker } from '../digital-worker/digital-worker-state.service';
import { isVideoFile, extractVideoFrame } from '../../agno-agent/utils/file-type.util';
import { InputSchemaFormStateService } from './input-schema-form-state.service';
import { ContextQueueStore } from '../../agno-agent/store/context-queue.store';
import { ContextMessageService } from './context-message.service';
import { SessionStreamStore } from '../../agno-agent/store/session-stream.store';
import { GlobalStateService } from '../core/globalState.service';
import { SUGGEST_WORKERS_GLOBAL_KEY } from '@domain/mount';
import { DigitalWorker } from '@domain/digital-worker';

export interface FileAttachment {
  file: File;
  id: string;
  preview?: string;
  /** 0–100，上传中更新；完成后为 100 或不再展示 */
  uploadProgress?: number;
  uploadState?: 'uploading' | 'uploaded' | 'failed';
  uploadedFile?: WsUploadedFile;
  uploadDebug?: unknown;
  uploadError?: string;
}

/**
 * 已 @ 的数字员工组（多选）。
 * 输入框只插入 `@组名`，发送时写入 WS `expert_team`（teamId 数组）。
 */
export interface ExpertTeamRef {
  id: number;
  teamId: string;
  title: string;
}

@Injectable({
  providedIn: 'root',
})
export class AgentChatInputRefService {
  private input$ = new BehaviorSubject('');
  private filesSubject$ = new BehaviorSubject<FileAttachment[]>([]);
  private injectedUploadedFiles: WsUploadedFile[] = [];
  private userInput$ = new Subject<string>();
  private sendShortcutSubject$ = new BehaviorSubject<'enter' | 'ctrlEnter'>(this.readSendShortcut());
  private contextQueueStore = inject(ContextQueueStore);
  private contextMessageService = inject(ContextMessageService);
  private sessionStreamStore = inject(SessionStreamStore);
  private globalState = inject(GlobalStateService);

  /** 发送前拦截：@ 的数字员工不在当前 suggest 列表时通知 UI 弹窗 */
  readonly workerUnavailableAlert$ = new Subject<void>();

  /**
   * PostHook 选中的数字员工（单选）。
   * 普通发送时写入 WS `post_hook.digital_worker`（值为 worker.name）。
   */
  postHookWorker: { id: number; name: string; displayName: string } | null = null;

  /**
   * 已 @ 的数字员工组（多选）：输入框写 `@组名`，发送时写入 WS `expert_team`。
   */
  expertTeams: ExpertTeamRef[] = [];

  constructor(
    private chatState: AgentChatStateService,
    private agentWsStream: AgentWsStreamService,
    private fileUpload: FileUploadService,
    private resourcePreview: ResourcePreviewService,
    private dwState: DigitalWorkerStateService,
    private schemaFormState: InputSchemaFormStateService,
    private message: NzMessageService
  ) {
    // 切会话时清空 PostHook 与已 @ 员工组（@ 数字员工由 DigitalWorkerStateService 监听 sessionId 清空）
    this.chatState.state$
      .pipe(
        map((s) => s.sessionId),
        distinctUntilChanged()
      )
      .subscribe(() => {
        this.clearPostHookWorker();
        this.expertTeams = [];
        this.schemaFormState.deactivate();
      });
  }

  get inputMessage(): string {
    return this.input$.value;
  }
  set inputMessage(v: string) {
    this.input$.next(v ?? '');
  }

  get inputMessage$(): Observable<string> {
    return this.input$.asObservable();
  }

  get userInputChange$(): Observable<string> {
    return this.userInput$.asObservable();
  }

  get sendShortcut$(): Observable<'enter' | 'ctrlEnter'> {
    return this.sendShortcutSubject$.asObservable();
  }

  get sendShortcut(): 'enter' | 'ctrlEnter' {
    return this.sendShortcutSubject$.value;
  }

  setSendShortcut(shortcut: 'enter' | 'ctrlEnter'): void {
    if (this.sendShortcutSubject$.value === shortcut) return;
    this.sendShortcutSubject$.next(shortcut);
    try {
      localStorage.setItem('agno.sendShortcut', shortcut);
    } catch (error) {
      // localStorage may be unavailable in privacy mode; keep in-memory setting.
    }
  }

  notifyUserInput(text: string): void {
    this.userInput$.next(text);
  }

  private promptHintApply$ = new Subject<string>();

  /** 点击建议提问浮层时，把文案填到 @chip 之后 */
  get promptHintApply(): Observable<string> {
    return this.promptHintApply$.asObservable();
  }

  applyPromptHint(text: string): void {
    this.promptHintApply$.next(text);
  }

  get files(): FileAttachment[] {
    return this.filesSubject$.value;
  }

  get files$(): Observable<FileAttachment[]> {
    return this.filesSubject$.asObservable();
  }

  get canSend$(): Observable<boolean> {
    return combineLatest([this.chatState.state$, this.input$, this.filesSubject$, this.schemaFormState.schemaFormState$]).pipe(
      map(([s, text, _files, schemaState]) => {
        const isStreaming = s.isStreaming;
        const isQueueMode = this.isActiveQueueMode();
        // 流式中且无 active run（初始 setup 阶段），不允许发送
        if (isStreaming && !isQueueMode) return false;
        // schema form 模式（非流式、非队列模式中）：表单合法即可发送
        if (!isStreaming && !isQueueMode && schemaState.active) {
          return schemaState.formValid;
        }
        // 有内容即可发送（无论是入队还是发起新 run）
        const hasActualContent = this.hasActualContent(String(text).trim());
        return hasActualContent;
      })
    );
  }

  getCanSend(): boolean {
    const s = this.chatState.getState();
    const schemaState = this.schemaFormState.snapshot;
    const isStreaming = s.isStreaming;
    const isQueueMode = this.isActiveQueueMode();
    // 流式中且无 active run（初始 setup 阶段），不允许发送
    if (isStreaming && !isQueueMode) return false;
    if (!isStreaming && !isQueueMode && schemaState.active) {
      return schemaState.formValid;
    }
    const hasActualContent = this.hasActualContent(this.input$.value.trim());
    return hasActualContent;
  }

  /**
   * 是否处于「上下文入队模式」：当前 session 有 active workflowRunId。
   * 使用 activeRunBySession 直接查找，不依赖 store 的 currentSessionId（避免异步延迟）。
   * 刷新后通过 WS replay 恢复 activeRunBySession，无需依赖 isStreaming。
   */
  private isActiveQueueMode(): boolean {
    const currentSessionId = this.chatState.getState().sessionId;
    if (!currentSessionId) return false;
    const activeRunId = this.contextQueueStore.activeRunBySession()[currentSessionId];
    if (!activeRunId) return false;

    // 若 session-stream 已给出 running run，则必须与 queue active run 严格一致
    const runningRunId = this.sessionStreamStore.historyRunningRunIdBySession()[currentSessionId];
    if (runningRunId) {
      return runningRunId === activeRunId;
    }

    // run 启动早期允许走队列；若已非流式且无 running run，则判定为非队列模式（防脏 active run）
    return this.chatState.getState().isStreaming;
  }

  private readSendShortcut(): 'enter' | 'ctrlEnter' {
    try {
      return localStorage.getItem('agno.sendShortcut') === 'ctrlEnter' ? 'ctrlEnter' : 'enter';
    } catch (error) {
      return 'enter';
    }
  }

  /**
   * 剥离已知 @worker / @员工组 和 /skill 前缀后，判断是否还有实际文字内容。
   * 只剥离已召唤的 worker、已选员工组和已知的 skill，未知的 @xxx 视为普通文字。
   */
  private hasActualContent(text: string): boolean {
    if (!text) return false;
    const workerNames = this.getPrefixWorkerNames();
    const skillNames = new Set((this.chatState.getState().availableSkills ?? []).map((s) => s.skillName.toLowerCase()));
    let remaining = text;
    let matched = true;
    while (matched && remaining.length > 0) {
      matched = false;
      // 只跳过已知的 /skill
      const skillMatch = /^\/([^\s@\/]+)\s*/.exec(remaining);
      if (skillMatch && skillNames.has(skillMatch[1].toLowerCase())) {
        remaining = remaining.slice(skillMatch[0].length);
        matched = true;
        continue;
      }
      // 只跳过已知的 @worker（贪心匹配）
      if (remaining.startsWith('@')) {
        const afterAt = remaining.slice(1);
        for (const name of workerNames) {
          if (afterAt.startsWith(name)) {
            const afterName = afterAt.slice(name.length);
            if (afterName.length === 0 || /^\s/.test(afterName)) {
              const wsMatch = afterName.match(/^\s+/);
              const ws = wsMatch ? wsMatch[0] : '';
              remaining = afterName.slice(ws.length);
              matched = true;
              break;
            }
          }
        }
      }
    }
    return !!remaining.trim();
  }

  /** 前缀匹配用的名字集合：已召唤 worker 的 displayName ∪ 已选员工组标题（按长度降序） */
  private getPrefixWorkerNames(): string[] {
    return [
      ...this.dwState.snapshot.map((worker) => worker.displayName),
      ...this.expertTeams.map((team) => team.title),
    ]
      .filter((name) => !!name)
      .sort((a, b) => b.length - a.length);
  }

  addFiles(files: FileList | File[]): void {
    const currentFiles = this.filesSubject$.value;
    const newFiles: FileAttachment[] = [];

    const fileArray = Array.from(files);
    for (const file of fileArray) {
      console.log('Adding file:', file.type, file);
      const id = `${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
      const attachment: FileAttachment = { file, id, uploadState: 'uploading', uploadProgress: 0 };

      // 如果是图片，生成预览
      if (file.type.startsWith('image/')) {
        const reader = new FileReader();
        reader.onload = (e) => {
          attachment.preview = e.target?.result as string;
          this.filesSubject$.next([...this.filesSubject$.value]);
        };
        reader.readAsDataURL(file);
      } else if (isVideoFile(file.type, file.name)) {
        // 如果是视频，提取第一帧作为预览
        extractVideoFrame(file).then((preview) => {
          if (preview) {
            attachment.preview = preview;
            this.filesSubject$.next([...this.filesSubject$.value]);
          }
        });
      }

      newFiles.push(attachment);
      console.log('Added file attachment:', newFiles);
    }

    this.filesSubject$.next([...currentFiles, ...newFiles]);

    for (const attachment of newFiles) {
      this.startFileUpload(attachment);
    }
  }

  private startFileUpload(attachment: FileAttachment): void {
    this.uploadFileToFile(attachment).catch(() => {
      // Error state is handled in uploadFileToFile.
    });
  }

  private async uploadFileToFile(attachment: FileAttachment): Promise<void> {
    try {
      const uploadResult = await this.fileUpload.uploadFile(attachment.file, (pct) => {
        attachment.uploadProgress = pct;
        this.filesSubject$.next([...this.filesSubject$.value]);
      });
      attachment.uploadState = 'uploaded';
      attachment.uploadProgress = 100;
      attachment.uploadDebug = uploadResult;

      if (uploadResult.uploadBody?.url) {
        attachment.uploadedFile = {
          url: uploadResult.uploadBody.url,
          name: attachment.file.name,
          type: attachment.file.type || uploadResult.uploadBody.mime || 'application/octet-stream',
          size: uploadResult.uploadBody.fsize ?? attachment.file.size,
        };
      }
    } catch (error) {
      attachment.uploadState = 'failed';
      attachment.uploadProgress = undefined;
      attachment.uploadError = error instanceof Error ? error.message : String(error);
      console.error('[file] upload failed:', {
        fileName: attachment.file.name,
        error,
      });
    } finally {
      this.filesSubject$.next([...this.filesSubject$.value]);
    }
  }

  removeFile(id: string): void {
    const currentFiles = this.filesSubject$.value;
    this.filesSubject$.next(currentFiles.filter((f) => f.id !== id));
  }

  clearFiles(): void {
    this.filesSubject$.next([]);
  }

  setInjectedUploadedFiles(files: WsUploadedFile[]): void {
    this.injectedUploadedFiles = (files ?? []).filter((file) => !!file?.url);
  }

  submit(): void {
    if (!this.getCanSend()) return;

    // 入队模式：当前 session 有 active workflowRunId → 消息进入上下文队列
    // 不依赖 isStreaming，刷新后通过 WS replay 恢复 activeRunBySession 即可入队
    const currentSessionId = this.chatState.getState().sessionId;
    const activeWorkflowRunId = currentSessionId
      ? this.contextQueueStore.activeRunBySession()[currentSessionId]
      : null;
    if (this.isActiveQueueMode() && activeWorkflowRunId) {
      this.submitToQueue(activeWorkflowRunId);
      return;
    }

    // Schema form 模式：表单数据转 JSON 字符串作为 task_description 发送
    const schemaState = this.schemaFormState.snapshot;
    if (schemaState.active && schemaState.formValid && schemaState.worker) {
      if (this.blockIfWorkersUnavailable([schemaState.worker], `@${schemaState.worker.displayName}`)) {
        return;
      }
      const msg = JSON.stringify(schemaState.formData);
      const digitalWorkers = [{
        name: schemaState.worker.name,
        display_name: schemaState.worker.displayName,
        description: '',
        agent_url: '',
      }];

      // 收集附件（如果有）
      const attachments = this.filesSubject$.value;
      const uploadedOk = attachments.filter((f) => !!f.uploadedFile?.url);
      const uploadedFiles: WsUploadedFile[] = uploadedOk
        .map((f) => ({
          url: f.uploadedFile!.url,
          name: f.uploadedFile!.name,
          type: f.uploadedFile!.type,
          size: f.uploadedFile!.size ?? f.file.size,
        }))
        .concat(this.injectedUploadedFiles);
      const files = uploadedOk.map((f) => f.file);

      const rawMsgForDisplay = `@${schemaState.worker.displayName} ${msg}`;
      const postHook = this.buildPostHookPayload();
      this.agentWsStream.sendMessage(msg, files, uploadedFiles, rawMsgForDisplay, digitalWorkers, postHook).catch(() => {});
      this.resourcePreview.closePreview();
      this.chatState.setSelectedSkillIds([]);
      this.schemaFormState.deactivate();
      this.clearPostHookWorker();
      this.injectedUploadedFiles = [];
      this.input$.next('');
      this.clearFiles();
      return;
    }

    const rawMsg = this.input$.value;
    const attachments = this.filesSubject$.value;
    /** 仅已拿到远端 URL 的附件参与发送；未传完的不进入消息 */
    const uploadedOk = attachments.filter((f) => !!f.uploadedFile?.url);
    const files = uploadedOk.map((f) => f.file);
    const uploadedFiles: WsUploadedFile[] = uploadedOk
      .map((f) => ({
        url: f.uploadedFile!.url,
        name: f.uploadedFile!.name,
        type: f.uploadedFile!.type,
        size: f.uploadedFile!.size ?? f.file.size,
      }))
      .concat(this.injectedUploadedFiles);
    const availableSkills = this.chatState.getState().availableSkills ?? [];
    const rawMsgTrimmed = (rawMsg ?? '').trim();

    // 状态驱动：用已召唤 worker 列表做贪心匹配，剥离 @worker 前缀
    // 注意：这里只剥离"已召唤"的 worker，与 hasActualContent 保持一致；
    // 未召唤的 @Token 视为普通文字保留，避免按钮可点但 submit 静默吞掉的发送黑洞。
    const summonedWorkers = this.dwState.snapshot;
    if (this.blockIfWorkersUnavailable(summonedWorkers, rawMsgTrimmed)) {
      return;
    }
    const workerNamesSorted = this.getPrefixWorkerNames();
    let textAfterWorkers = rawMsgTrimmed;
    let wMatched = true;
    while (wMatched && textAfterWorkers.length > 0) {
      wMatched = false;
      if (textAfterWorkers.startsWith('@')) {
        const afterAt = textAfterWorkers.slice(1);
        for (const name of workerNamesSorted) {
          if (afterAt.startsWith(name)) {
            const afterName = afterAt.slice(name.length);
            if (afterName.length === 0 || /^\s/.test(afterName)) {
              const wsMatch = afterName.match(/^\s+/);
              const ws = wsMatch ? wsMatch[0] : '';
              textAfterWorkers = afterName.slice(ws.length);
              wMatched = true;
              break;
            }
          }
        }
      }
    }

    // 解析 /skill 前缀：从去掉 @worker 后的文本中继续提取
    const parsedPrefix = parseSkillPrefix(textAfterWorkers, availableSkills);
    const msg = parsedPrefix.selectedSkillIds.length > 0 ? (parsedPrefix.messageText ?? '').trim() : textAfterWorkers;
    this.chatState.setSelectedSkillIds(parsedPrefix.selectedSkillIds);

    // 收集已召唤的 digital_workers 信息（用于 WS 发送）
    const digitalWorkers = summonedWorkers.map((w) => ({
      name: w.name,
      display_name: w.displayName,
      description: w.description,
      agent_url: w.agentUrl,
    }));
    // 已 @ 的员工组：传 team_id 数组
    const expertTeamIds = this.expertTeams.map((team) => team.teamId);

    if (!msg) {
      this.message.warning('请输入内容');
      return;
    }

    // msg：WS task_description；rawMsgTrimmed：气泡展示（可含 @worker /skill）
    const postHook = this.buildPostHookPayload();
    this.agentWsStream
      .sendMessage(msg, files, uploadedFiles, rawMsgTrimmed, digitalWorkers, postHook, expertTeamIds)
      .catch(() => {});
    this.resourcePreview.closePreview();
    this.chatState.setSelectedSkillIds([]);
    this.dwState.clear();
    this.expertTeams = [];
    this.clearPostHookWorker();
    this.injectedUploadedFiles = [];
    this.input$.next('');
    this.clearFiles();
  }

  private buildPostHookPayload(): { digital_worker: string } | undefined {
    const name = this.postHookWorker?.name?.trim();
    return name ? { digital_worker: name } : undefined;
  }

  clearPostHookWorker(): void {
    this.postHookWorker = null;
  }

  /** 新建会话：清空 PostHook、@ 数字员工 / 员工组与 schema 表单 */
  resetForNewChat(): void {
    this.clearPostHookWorker();
    this.expertTeams = [];
    this.dwState.clear();
    this.schemaFormState.deactivate();
  }

  /**
   * 发送前校验：已识别的 @ 数字员工必须仍在当前 suggest 列表中。
   * suggest 尚未加载（undefined）时不拦截，避免误伤。
   */
  private blockIfWorkersUnavailable(
    workers: Array<Pick<SummonedWorker, 'id' | 'displayName' | 'name'>>,
    rawMsg: string
  ): boolean {
    const suggest = this.globalState.getValue<DigitalWorker[] | undefined>(SUGGEST_WORKERS_GLOBAL_KEY);
    if (!Array.isArray(suggest)) {
      return false;
    }

    const suggestIds = new Set(suggest.map((w) => w.id));
    const suggestDisplayNames = new Set(
      suggest.map((w) => w.displayName).filter((name): name is string => typeof name === 'string' && !!name)
    );

    const unavailable = new Set<string>();

    for (const worker of workers) {
      const inSuggestById = typeof worker.id === 'number' && worker.id > 0 && suggestIds.has(worker.id);
      const inSuggestByName = !!worker.displayName && suggestDisplayNames.has(worker.displayName);
      if (!inSuggestById && !inSuggestByName) {
        unavailable.add(worker.displayName || worker.name || '数字员工');
      }
    }

    // 文本前缀中已识别为 chip 的 @worker（含仅白名单命中、未 summon 的）同样校验；
    // 已选员工组的 @组名 不是数字员工，跳过校验
    const teamTitles = new Set(this.expertTeams.map((team) => team.title));
    for (const name of this.extractRecognizedWorkerNames(rawMsg)) {
      if (teamTitles.has(name)) continue;
      if (!suggestDisplayNames.has(name)) {
        unavailable.add(name);
      }
    }

    if (unavailable.size === 0) {
      return false;
    }

    this.workerUnavailableAlert$.next();
    return true;
  }

  /** 从消息前缀贪心提取已识别的 @worker displayName（对齐输入框 chip 识别） */
  private extractRecognizedWorkerNames(text: string): string[] {
    const nameSet = new Set<string>();
    for (const w of this.dwState.snapshot) {
      if (w.displayName) nameSet.add(w.displayName);
    }
    const known = this.dwState.knownDisplayNamesSnapshot;
    if (known) known.forEach((name) => nameSet.add(name));
    const suggest = this.globalState.getValue<DigitalWorker[] | undefined>(SUGGEST_WORKERS_GLOBAL_KEY);
    if (Array.isArray(suggest)) {
      for (const w of suggest) {
        if (w?.displayName) nameSet.add(w.displayName);
      }
    }
    const workerNames = [...nameSet].sort((a, b) => b.length - a.length);
    if (workerNames.length === 0) return [];

    const found: string[] = [];
    let remaining = text ?? '';
    let matched = true;
    while (matched && remaining.length > 0) {
      matched = false;
      const skillMatch = /^\/[^\s@\/]+\s*/.exec(remaining);
      if (skillMatch) {
        remaining = remaining.slice(skillMatch[0].length);
        matched = true;
        continue;
      }
      if (remaining.startsWith('@')) {
        const afterAt = remaining.slice(1);
        for (const name of workerNames) {
          if (afterAt.startsWith(name)) {
            const afterName = afterAt.slice(name.length);
            if (afterName.length === 0 || /^\s/.test(afterName)) {
              const wsMatch = afterName.match(/^\s+/);
              const ws = wsMatch ? wsMatch[0] : '';
              remaining = afterName.slice(ws.length);
              found.push(name);
              matched = true;
              break;
            }
          }
        }
        if (matched) continue;
        break;
      }
      break;
    }
    return found;
  }

  /**
   * 流式中的发送分支：将当前输入作为 Context Queue Item 入队。
   * - 不走 start-workflow，不调用 beginDraft
   * - 不收集 @worker（流式中已隐藏 @ 按钮）
   * - 不处理 schema form（流式中 schema form 不可触发）
   * - 附件只含已传完的（与主链路保持一致）
   */
  private submitToQueue(workflowRunId: string): void {
    const sessionId = this.chatState.getState().sessionId ?? '';
    const rawMsg = this.input$.value;
    const rawMsgTrimmed = (rawMsg ?? '').trim();

    if (!rawMsgTrimmed) return;

    // 立即清空输入框（不等待 HTTP 响应，状态由 WS ContextMessageCreated 驱动）
    // queue 发送不应影响侧边资源预览窗口
    this.injectedUploadedFiles = [];
    this.input$.next('');
    this.clearFiles();

    // HTTP POST：仅检查状态码，数据状态由 WS 事件驱动
    this.contextMessageService.createContextMessage({
      sessionId,
      runId: workflowRunId,
      content: rawMsgTrimmed,
      messageType: 'text',
    }).catch(() => {
      // createContextMessage 内部已处理 toast，此处静默
    });
  }
}
