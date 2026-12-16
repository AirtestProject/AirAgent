import { Injectable } from '@angular/core';
import { Subject, Subscription } from 'rxjs';
import { WebSocketService } from '../core/web-socket.service';
import { isToolExecutionRequiresConfirmation, parseMainAgentConfirmations, resolveHitlOptionLabel } from '@domain/workflow';
import {
  AgentNodeStatus,
  ExecutorRequirement,
  LastActivity,
  ReviewActivity,
  StepRequirement,
  TaskStatus,
  ToolExecution,
  TriggerSource,
  UserConfirmationRequest,
  UserFeedbackOption,
  UserFeedbackSchema,
  UserInputField,
  UserOutputReviewRequest,
  normalizeRelatedPerson,
} from '@domain/task-dashboard';


/** 新任务开始事件 */
export interface NewTaskStartedEvent {
  event: 'NewTaskStarted';
  sessionId: string;
  title: string;
  status: TaskStatus;
  trigger: string;
  triggerSource: TriggerSource;
  scope: string;
  userDisplayName: string;
  relatedPerson?: string[] | null;
  createdAt: string;
  lastActivity: LastActivity;
}

/** 任务状态更新事件 */
export interface SessionUpdatedEvent {
  event: 'SessionUpdated';
  sessionId: string;
  status: TaskStatus;
  endAt: string | null;
  lastActivity: LastActivity;
}

/** 任务移除事件 */
export interface TaskRemovedEvent {
  event: 'TaskRemoved';
  sessionId: string;
}

/**
 * HITL 续跑失败事件
 *
 * 注意：WS 是广播，所有在 dashboard 的客户端都会收到这条事件。
 * 组件侧需要通过「是否 submitting === true && sessionId 匹配」来确保
 * 只有真正发起过本次提交的客户端实例才弹错，其他人无感知。
 */
export interface HitlResumeErrorEvent {
  event: 'HitlResumeError';
  /** 原始报错文本（通常含 HTTP status + detail） */
  content: string;
  /** 从 content 或顶层字段中尽力解析出的 sessionId（可能为空） */
  sessionId: string;
  /** 从 content 或顶层字段中尽力解析出的 hitlId（可能为空） */
  hitlId: string;
}

/** WS 原始消息格式 */
interface TaskWsRawMessage {
  event: string;
  session_id?: string;
  title?: string;
  status?: string;
  trigger?: string;
  trigger_source?: string;
  scope?: string;
  user_display_name?: string;
  related_person?: string[] | null;
  created_at?: string;
  end_at?: string | null;
  last_activity?: Record<string, unknown>;
  /** HitlResumeError 承载错误文本 */
  content?: string;
  /** HitlResumeError 可能携带的 hitl_id */
  hitl_id?: string;
}

export type TaskSubscribeMode = 'mine' | 'all' | 'none';

/**
 * 监听 chat 通道中任务大盘相关事件：
 * - NewTaskStarted：新任务创建
 * - SessionUpdated：任务状态/信息更新
 * - TaskRemoved：任务移除
 * - HitlResumeError：HITL 续跑失败
 *
 * 并负责向服务端声明推送范围（subscribe-tasks）：
 * - mine：仅我的任务
 * - all：全部任务
 * - none：离开任务大盘，取消推送
 *
 * 订阅 WebSocketService 的 chat 通道消息流（ws/agent/{group}/chat/）。
 */
@Injectable({ providedIn: 'root' })
export class TaskDashboardWsService {
  /** 新任务事件 */
  readonly newTask$ = new Subject<NewTaskStartedEvent>();
  /** 任务更新事件 */
  readonly sessionUpdated$ = new Subject<SessionUpdatedEvent>();
  /** 任务移除事件 */
  readonly taskRemoved$ = new Subject<TaskRemovedEvent>();
  /** HITL 续跑失败事件 */
  readonly hitlResumeError$ = new Subject<HitlResumeErrorEvent>();

  /** 页面活跃期间的消息监听 */
  private messageSubscriptions = new Subscription();
  /** 服务级订阅（重连监听），与 start/stop 解耦 */
  private readonly serviceSubscriptions = new Subscription();
  private isStarted = false;
  /** 当前向服务端声明的推送范围；默认 none，进入页面后再切到 mine/all */
  private currentMode: TaskSubscribeMode = 'none';

  constructor(private webSocketService: WebSocketService) {
    // 重连后若仍停留在任务大盘，自动重发当前订阅范围
    this.serviceSubscriptions.add(
      this.webSocketService.connected('chat').subscribe(() => {
        if (this.isStarted && this.currentMode !== 'none') {
          this.sendSubscribeIfReady();
        }
      })
    );
  }

  /** 开始监听 WS 消息 */
  start(): void {
    if (this.isStarted) return;
    this.isStarted = true;

    this.messageSubscriptions.add(
      this.webSocketService.messages('chat').subscribe((message: unknown) => this.handleMessage(message))
    );
  }

  /**
   * 切换任务推送订阅范围。
   * - 进入「我的任务」：mine
   * - 进入「全部任务」：all
   * - 离开任务大盘：none
   */
  subscribeTasks(mode: TaskSubscribeMode): void {
    this.currentMode = mode;
    this.sendSubscribeIfReady();
  }

  /** 当前订阅模式（供页面侧幂等判断） */
  getSubscribeMode(): TaskSubscribeMode {
    return this.currentMode;
  }

  /** 停止监听；若仍处于 mine/all，先向服务端声明 none */
  stop(): void {
    if (!this.isStarted) return;

    if (this.currentMode !== 'none') {
      this.currentMode = 'none';
      this.sendSubscribeIfReady();
    } else {
      this.currentMode = 'none';
    }
    this.isStarted = false;

    this.messageSubscriptions.unsubscribe();
    this.messageSubscriptions = new Subscription();
  }

  private sendSubscribeIfReady(): void {
    if (!this.webSocketService.isConnected('chat')) {
      return;
    }
    try {
      this.webSocketService.sendMessage(
        'chat',
        JSON.stringify({
          action: 'subscribe-tasks',
          mode: this.currentMode,
        })
      );
    } catch (err) {
      console.warn('[TaskDashboardWs] subscribe-tasks 发送失败', err);
    }
  }

  private handleMessage(message: unknown): void {
    if (!message || typeof message !== 'object') return;

    const raw = message as TaskWsRawMessage;

    switch (raw.event) {
      case 'NewTaskStarted':
        this.handleNewTask(raw);
        break;
      case 'SessionUpdated':
        this.handleSessionUpdated(raw);
        break;
      case 'TaskRemoved':
        this.handleTaskRemoved(raw);
        break;
      case 'HitlResumeError':
        this.handleHitlResumeError(raw);
        break;
    }
  }

  private handleNewTask(raw: TaskWsRawMessage): void {
    const lastActivity = this.parseLastActivity(raw.last_activity);

    this.newTask$.next({
      event: 'NewTaskStarted',
      sessionId: raw.session_id || '',
      title: raw.title || '',
      status: (raw.status as TaskStatus) || 'running',
      trigger: raw.trigger || '',
      triggerSource: (raw.trigger_source as TriggerSource) || '',
      scope: raw.scope || '',
      userDisplayName: raw.user_display_name || '',
      relatedPerson: normalizeRelatedPerson(raw.related_person),
      createdAt: raw.created_at || '',
      lastActivity,
    });
  }

  private handleSessionUpdated(raw: TaskWsRawMessage): void {
    const lastActivity = this.parseLastActivity(raw.last_activity);

    this.sessionUpdated$.next({
      event: 'SessionUpdated',
      sessionId: raw.session_id || '',
      status: (raw.status as TaskStatus) || 'running',
      endAt: raw.end_at || null,
      lastActivity,
    });
  }

  private handleTaskRemoved(raw: TaskWsRawMessage): void {
    this.taskRemoved$.next({
      event: 'TaskRemoved',
      sessionId: raw.session_id || '',
    });
  }

  private handleHitlResumeError(raw: TaskWsRawMessage): void {
    const content = String(raw.content ?? '');
    // 顶层没带时，尽力从 content 中提取 session_id / hitl_id，用于匹配对应面板
    const fallbackSessionId = this.extractIdFromContent(content, 'session_id');
    const fallbackHitlId = this.extractIdFromContent(content, 'hitl_id');

    this.hitlResumeError$.next({
      event: 'HitlResumeError',
      content,
      sessionId: raw.session_id || fallbackSessionId || '',
      hitlId: raw.hitl_id || fallbackHitlId || '',
    });
  }

  /**
   * 从错误文本里提取形如 "session_id=xxx" / "hitl_id xxx" 的 ID。
   * 后端实际文本：
   *   "hitl resume 请求失败: HTTP 404, {\"detail\":\"hitl_id hitl_xxx
   *    not found or expired (session_id=yyy)\"}"
   */
  private extractIdFromContent(content: string, key: 'session_id' | 'hitl_id'): string {
    if (!content) return '';
    // session_id 在文本里多用 "session_id=xxx"；hitl_id 在 detail 里多用 "hitl_id hitl_xxx"
    const patterns = key === 'session_id' ? [/session_id\s*[=:]\s*([\w-]+)/i] : [/hitl_id\s*[=:]\s*([\w-]+)/i, /hitl_id\s+([\w-]+)/i];
    for (const re of patterns) {
      const m = content.match(re);
      if (m && m[1]) return m[1];
    }
    return '';
  }

  /**
   * 解析 last_activity（后端 snake_case → camelCase）
   *
   * WS 原生推送本身就是 snake_case，直接按 snake 键读取即可。
   * HTTP 列表接口会被 HttpClientService 深度递归成 camelCase，需要调用方
   * 先 deep-snake 回来再传入（见 TaskDashboardService.getTaskSessions）。
   */
  parseLastActivity(raw: Record<string, unknown> | undefined): LastActivity {
    if (!raw) return {};

    const result: LastActivity = {};

    if (Array.isArray(raw.agents)) {
      result.agents = raw.agents.map((a: Record<string, unknown>) => ({
        name: String(a.name || ''),
        order: Number(a.order) || 0,
        status: (['completed', 'running', 'failed', 'pending', 'review'].includes(String(a.status))
          ? String(a.status)
          : 'pending') as AgentNodeStatus,
      }));
    }

    const runningAgents = raw.running_agents as Array<Record<string, unknown>> | undefined;
    if (Array.isArray(runningAgents)) {
      result.runningAgents = runningAgents.map((a) => ({
        name: String(a.name || ''),
        message: String(a.message || ''),
      }));
    }

    // review 子对象：status === 'review' 时后端附带的 HITL 所需数据
    const reviewRaw = raw.review;
    if (reviewRaw && typeof reviewRaw === 'object' && !Array.isArray(reviewRaw)) {
      const review = this.parseReviewActivity(reviewRaw as Record<string, unknown>);
      if (review) result.review = review;
    }

    return result;
  }

  /**
   * 解析 last_activity.review 子对象
   *
   * 两种后端协议并存：
   * 1. hitl_id 存在：传统 HITL 回话，提交走 hitl-resume
   * 2. hitl_id === null 且 step_requirements 存在：workflow 交互点，
   *    schema 内嵌在 step_requirements[*].executor_requirements[*].tool_execution 里，
   *    此时从中抽取 userInputSchema / userFeedbackSchema 供前端面板复用，
   *    同时保留原始 stepRequirements 以便提交时原样回传。
   */
  private parseReviewActivity(raw: Record<string, unknown>): ReviewActivity | null {
    const review: ReviewActivity = {};

    // 外部审核标识
    if (raw.external_execution === true) {
      review.externalExecution = true;
    }

    const hitlId = this.pickString(raw.hitl_id);
    if (hitlId) {
      // 后端可能带首尾空白，统一去除避免 hitl-resume 拼错
      review.hitlId = hitlId.trim();
    }

    // 顶层 user_input_schema / user_feedback_schema / confirmation_requests（hitl-resume 分支）
    let userInputSchema = this.parseUserInputSchema(raw.user_input_schema ?? raw.userInputSchema);
    let userFeedbackSchema = this.parseUserFeedbackSchema(raw.user_feedback_schema ?? raw.userFeedbackSchema);
    let userConfirmationRequests = this.parseUserConfirmationRequests(raw.confirmation_requests ?? raw.confirmationRequests);
    let userOutputReviewRequests = this.parseUserOutputReviewRequests(raw.output_review_requests ?? raw.outputReviewRequests);

    // step_requirements：continue-workflow 分支数据承载体
    const stepRequirements = this.parseStepRequirements(raw.step_requirements);
    if (stepRequirements && stepRequirements.length > 0) {
      review.stepRequirements = stepRequirements;

      // run_id：优先顶层，其次从 step_requirements[0] 取
      const topRunId = this.pickString(raw.run_id);
      const firstRunId = this.pickString(stepRequirements[0].run_id);
      const runId = topRunId ?? firstRunId;
      if (runId) review.runId = runId;

      // 同 schema 路径，找出"未答 + 带可交互内容"的 executor_requirement，
      // 顶层 confirmation_requests / tool_execution 镜像都尝试取。
      const interactive = this.findInteractiveRequirement(stepRequirements);
      if (interactive) {
        const { execReq, toolExec } = interactive;
        userInputSchema = this.parseUserInputSchema((toolExec?.user_input_schema ?? toolExec?.userInputSchema) ?? (execReq?.user_input_schema ?? execReq?.userInputSchema));
        userFeedbackSchema = this.parseUserFeedbackSchema((toolExec?.user_feedback_schema ?? toolExec?.userFeedbackSchema) ?? (execReq?.user_feedback_schema ?? execReq?.userFeedbackSchema));
        const parsedConfirms = parseMainAgentConfirmations(execReq as Record<string, unknown>);
        userConfirmationRequests = parsedConfirms.length > 0 ? parsedConfirms : null;
        const reviewRaw = execReq['output_review_requests'] ?? execReq['outputReviewRequests']
          ?? toolExec?.['output_review_requests'] ?? toolExec?.['outputReviewRequests'];
        userOutputReviewRequests = this.parseUserOutputReviewRequests(reviewRaw as unknown);
      }
    }

    // 解析 tools 数组，注入 sourceToolName + toolArgs
    const rawTools = raw.tools;
    if (Array.isArray(rawTools)) {
      const toolsMap = new Map<string, { name: string; args?: unknown }>();
      for (const t of rawTools as Record<string, unknown>[]) {
        const tid = String(t['tool_call_id'] ?? t['toolCallId'] ?? '');
        const tname = String(t['tool_name'] ?? t['toolName'] ?? '');
        if (tid) toolsMap.set(tid, { name: tname, args: t['tool_args'] ?? t['toolArgs'] });
      }
      if (userInputSchema) this.applySourceToolNames(userInputSchema, toolsMap);
      if (userFeedbackSchema) this.applySourceToolNames(userFeedbackSchema, toolsMap);
      if (userConfirmationRequests) this.applyConfirmToolsInfo(userConfirmationRequests, toolsMap);
    }

    if (userInputSchema) {
      review.userInputSchema = userInputSchema;
    }
    if (userFeedbackSchema) {
      review.userFeedbackSchema = userFeedbackSchema;
    }
    if (userConfirmationRequests) {
      review.userConfirmationRequests = userConfirmationRequests;
    }
    if (userOutputReviewRequests) {
      review.userOutputReviewRequests = userOutputReviewRequests;
    }

    return Object.keys(review).length > 0 ? review : null;
  }

  /**
   * 深拷贝 step_requirements（后端返回任意嵌套 POJO，不含 Date/函数，JSON
   * 克隆足够）。保留全量原始字段，提交时只回写必要处并整体回传给后端。
   */
  private parseStepRequirements(raw: unknown): StepRequirement[] | null {
    if (!Array.isArray(raw) || raw.length === 0) return null;
    try {
      return JSON.parse(JSON.stringify(raw)) as StepRequirement[];
    } catch {
      return null;
    }
  }

  /**
   * 在所有 step / executor_requirement 中找出"当前待交互"的 tool_execution。
   *
   * 多 requirement 场景下，前面的项是已处理过的历史轮次（answered === true，
   * selected_options 是上一轮答案需保留），最后一个未答的才是当前轮次。
   * 因此从后往前遍历，命中第一个满足以下条件的 toolExec：
   * 1. answered !== true（未答）
   * 2. 带有可交互 schema（user_input_schema 或 user_feedback_schema 非空）
   */
  private findInteractiveToolExecution(steps: StepRequirement[]): ToolExecution | null {
    for (let s = steps.length - 1; s >= 0; s--) {
      const step = steps[s];
      const reqs = Array.isArray(step.executor_requirements) ? step.executor_requirements : [];
      for (let r = reqs.length - 1; r >= 0; r--) {
        const toolExec = reqs[r]?.tool_execution;
        if (!toolExec) continue;
        if (toolExec.answered === true) continue;
        const hasInput = Array.isArray(toolExec.user_input_schema) && toolExec.user_input_schema.length > 0;
        const hasFeedback = Array.isArray(toolExec.user_feedback_schema) && toolExec.user_feedback_schema.length > 0;
        if (hasInput || hasFeedback) return toolExec;
      }
    }
    return null;
  }

  /**
   * 在所有 step / executor_requirement 中找出"当前待交互"的 executor_requirement。
   * 与 findInteractiveToolExecution 类似，但额外返回 execReq 本体（用于读取
   * 顶层 confirmation_requests 等只在 executor_requirement 顶层存在的字段）。
   *
   * 命中条件：tool_execution.answered !== true 且包含可交互内容
   * （user_input_schema / user_feedback_schema / confirmation_requests 任一非空）。
   */
  private findInteractiveRequirement(
    steps: StepRequirement[]
  ): { execReq: ExecutorRequirement; toolExec: ToolExecution | null } | null {
    for (let s = steps.length - 1; s >= 0; s--) {
      const step = steps[s];
      const reqs = Array.isArray(step.executor_requirements) ? step.executor_requirements : [];
      for (let r = reqs.length - 1; r >= 0; r--) {
        const execReq = reqs[r];
        if (!execReq) continue;
        const toolExec = execReq.tool_execution ?? null;
        if (toolExec?.answered === true) continue;
        const hasInput = Array.isArray(toolExec?.user_input_schema) && (toolExec!.user_input_schema as unknown[]).length > 0;
        const hasFeedback = Array.isArray(toolExec?.user_feedback_schema) && (toolExec!.user_feedback_schema as unknown[]).length > 0;
        const hasConfirm = isToolExecutionRequiresConfirmation(toolExec as Record<string, unknown> | undefined);
        const hasReview = (
          (Array.isArray((execReq as Record<string, unknown>)['output_review_requests']) && ((execReq as Record<string, unknown>)['output_review_requests'] as unknown[]).length > 0)
          || (Array.isArray((execReq as Record<string, unknown>)['outputReviewRequests']) && ((execReq as Record<string, unknown>)['outputReviewRequests'] as unknown[]).length > 0)
        );
        if (hasInput || hasFeedback || hasConfirm || hasReview) return { execReq, toolExec };
      }
    }
    return null;
  }

  private parseUserInputSchema(raw: unknown): UserInputField[] | null {
    if (!Array.isArray(raw)) return null;
    const fields: UserInputField[] = raw.map((f: Record<string, unknown>) => ({
      name: String(f?.name ?? ''),
      fieldType: String(f?.field_type ?? 'str'),
      description: String(f?.description ?? ''),
      value: f?.value == null ? null : String(f.value),
      id: f?.id != null ? String(f.id) : undefined,
    }));
    return fields.length > 0 ? fields : null;
  }

  private parseUserFeedbackSchema(raw: unknown): UserFeedbackSchema[] | null {
    if (!Array.isArray(raw)) return null;
    const list: UserFeedbackSchema[] = raw.map((s: Record<string, unknown>) => {
      const optionsRaw = Array.isArray(s?.options) ? (s.options as Array<Record<string, unknown>>) : [];
      const options: UserFeedbackOption[] = optionsRaw.map((o) => ({
        ...resolveHitlOptionLabel(o?.label, o?.description),
        selected: Boolean(o?.selected),
      }));
      const selectedOptionsRaw = s?.selected_options;
      const selectedOptions = Array.isArray(selectedOptionsRaw) ? selectedOptionsRaw.map((v) => String(v)) : null;
      return {
        header: String(s?.header ?? ''),
        question: String(s?.question ?? ''),
        multiSelect: Boolean(s?.multi_select),
        selectedOptions,
        allowFreeText: !!(s?.allow_free_text ?? s?.allowFreeText),
        options,
        id: s?.id != null ? String(s.id) : undefined,
      };
    });
    return list.length > 0 ? list : null;
  }

  private parseUserConfirmationRequests(raw: unknown): UserConfirmationRequest[] | null {
    if (!Array.isArray(raw)) return null;
    const list: UserConfirmationRequest[] = (raw as Array<Record<string, unknown>>).map((c) => ({
      id: String(c?.id ?? ''),
      toolName: String(c?.tool_name ?? c?.toolName ?? ''),
      message: c?.message != null ? String(c.message) : null,
      note: c?.note != null ? String(c.note) : null,
      confirmed: null,
      rejectNote: '',
    }));
    return list.length > 0 ? list : null;
  }

  private parseUserOutputReviewRequests(raw: unknown): UserOutputReviewRequest[] | null {
    if (!Array.isArray(raw)) return null;
    const list: UserOutputReviewRequest[] = (raw as Array<Record<string, unknown>>).map((r) => ({
      id: String(r?.id ?? ''),
      message: String(r?.message ?? ''),
      isPostExecution: !!(r?.is_post_execution ?? r?.isPostExecution),
      approved: null,
    }));
    return list.length > 0 ? list : null;
  }

  private pickString(value: unknown): string | undefined {
    return typeof value === 'string' && value.length > 0 ? value : undefined;
  }

  private applySourceToolNames(
    schemas: Array<{ id?: string; sourceToolName?: string }>,
    toolsMap: Map<string, { name: string; args?: unknown }>
  ): void {
    for (const s of schemas) {
      if (s.id && toolsMap.has(s.id)) {
        s.sourceToolName = toolsMap.get(s.id)!.name;
      }
    }
  }

  private applyConfirmToolsInfo(
    confirmations: Array<{ id: string; sourceToolName?: string; toolArgs?: unknown }>,
    toolsMap: Map<string, { name: string; args?: unknown }>
  ): void {
    for (const c of confirmations) {
      const info = toolsMap.get(c.id);
      if (info) {
        c.sourceToolName = info.name;
        c.toolArgs = info.args;
      }
    }
  }
}
