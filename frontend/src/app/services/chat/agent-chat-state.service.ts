import { Injectable } from '@angular/core';
import { SessionAsyncTask } from '@domain/session-async-task';
import { BehaviorSubject, Observable, Subject } from 'rxjs';
import { AgentDetails, SessionEntry, TeamDetails } from '../core/agent-os.types';
import type { ChatMessageFile } from '@domain/chat-file';
import type { WorkflowTimelineMessage } from '@domain/workflow';

/** 与某次 workflow run 绑定的 skill（如历史接口 /agent/session-function 回填） */
export interface SessionRunSkillRef {
  skillId: string;
  skillName?: string;
  /** 是否为默认挂载的 skill，true 时不在用户消息气泡中显示 */
  defaultMount?: boolean;
}

/** 与某次 workflow run 绑定的数字员工或员工组展示引用 */
export interface SessionRunWorkerRef {
  /** 数字员工 name，或数字员工组 team_id */
  name: string;
  teamId?: string;
  /** 展示名，用于渲染 @chip 文案；缺省时回退到 name */
  displayName?: string;
  agentUrl?: string;
  description?: string;
}

/** 知识库审核卡片数据（由 content_type: 'knowledge-review' 的 run 生成） */
export interface KnowledgeReviewStats {
  added: number;
  modified: number;
  deleted: number;
  approved: number;
  rejected: number;
  pending: number;
  total: number;
}

export interface KnowledgeReviewAdmin {
  email?: string;
  username?: string;
  lastName?: string;
}

export interface KnowledgeReviewData {
  sessionId: string;
  title: string;
  sessionStatus?: string;
  adminsSnapshot: KnowledgeReviewAdmin[];
  stats: KnowledgeReviewStats;
  createdAt: number;
  /** 触发方式：manual 手动触发 / celery 定时触发 */
  kbTrigger?: string;
  /** 手动触发人 */
  kbTriggerBy?: string;
  /** 该审核任务所属的组 */
  groupName?: string;
  /** 有审核权限的用户列表（email 前缀） */
  sharedUsernames?: string[];
  /** 审核是否有效（false 表示已过期） */
  active?: boolean;
  /** 原始审核条目（用于审核面板展示） */
  reviews: any[];
}

export interface ChatMessage {
  role: 'user' | 'agent' | 'system' | 'tool';
  content: string;
  messageType?: 'workflow';
  workflowTimeline?: WorkflowTimelineMessage;
  sessionId?: string;
  runId?: string;
  streamingError?: boolean;
  streamingCancelled?: boolean;
  streamingCompleted?: boolean;
  createdAt: number;
  files?: ChatMessageFile[];
  /** 历史按 run 合并的 skill 列表，用于气泡展示（可与 content 中 /skill 前缀并存） */
  runSkills?: SessionRunSkillRef[];
  /** 历史按 run 合并的 digital worker 列表，用于气泡展示 @worker chip */
  runWorkers?: SessionRunWorkerRef[];
  /** 本次 run 的发起者用户名（协同会话下由 session-function 接口返回） */
  createdByUsername?: string;
  /** 由异步任务（mailbox / SessionRunTriggered）拉起的用户输入，气泡下方展示「异步任务」 */
  asyncTaskTriggered?: boolean;
  parentRunId?: string;
  subMessages?: ChatMessage[];
  collapsed?: boolean;
  /** 知识库审核卡片数据（content_type: 'knowledge-review'） */
  knowledgeReview?: KnowledgeReviewData;
}

export interface AvailableSkill {
  skillId: string;
  skillName: string;
  displayName: string;
}

export interface SelectedBmDocset {
  env: string;
  name: string;
  docsetId: string;
  hierarchicalLabels: string[];
}

export interface AgentChatState {
  agentId: string | null;
  sessionId: string | null;
  teamId: string | null;
  dbId: string | null;
  mode: 'agent' | 'team';
  messages: ChatMessage[];
  sessions: SessionEntry[] | null;
  agents: AgentDetails[];
  teams: TeamDetails[];
  isStreaming: boolean;
  runId: string | null;
  isSessionsLoading: boolean;
  isSessionHistoryLoading: boolean;
  selectedEndpoint: string;
  authToken: string;
  selectedSkillIds: string[];
  availableSkills: AvailableSkill[];
  selectedBmDocsets: SelectedBmDocset[];
  /** 用户选择的大模型 ID，null 表示使用Auto */
  selectedLlmModel: string | null;
  /** 用户选择的大模型名称，null 表示使用Auto */
  selectedLlmModelName: string | null;
  /** WS 意外断开后正在重连，UI 显示"重连中..."横幅 */
  isWsReconnecting: boolean;
  /** 当前会话列表激活的 tab：'recent' 或 'task' */
  activeTab: 'recent' | 'task';
  /** 只读会话提示信息，非 null 时屏蔽输入框并显示提示 */
  readonlySessionHint: string | null;
  /** 当前会话标题（协同会话或无 sessions 列表时的兜底），null 表示从 sessions 列表读取 */
  sessionTitle: string | null;
  /** 当前会话所属的工作区组名，用于工作区图片解析等场景 */
  activeSessionGroup: string | null;
  /** 当前会话关联的 Im 群信息（来自 session detail），null 表示未建群 */
  imGroup: { imGroupId: string; groupName: string; status: string } | null;
  /** 当前会话关联需求管理系统工单 URL（session-meta.redmine_url），空串表示无 */
  redmineUrl: string;
  /** 当前会话关联需求管理系统工单号（session-meta.redmine_issue_id），空串表示无 */
  redmineIssueId: string;
  /** 当前会话的触发类型（如 Im_chat），空字符串表示无 */
  sessionTrigger: string;
  /** 当前会话的触发来源（如 Im_chat 场景下的群号），空字符串表示无 */
  sessionTriggerSource: string;
  /** 当前会话关联的异步任务（session-meta.async_jobs）。空数组表示没有，标题栏不显示入口 */
  sessionAsyncTasks: SessionAsyncTask[];
}

/** 新建 task session 的轻量通知结构 */
export interface NewTaskSessionEvent {
  sessionId: string;
  sessionName: string;
  createdAt: string | number;
}

/** fork_session 成功：刷新列表并跳转新 session */
export interface SessionForkedEvent {
  sessionId: string;
  forkedFromSessionId?: string;
}

const initialState: AgentChatState = {
  agentId: null,
  sessionId: null,
  teamId: null,
  dbId: null,
  mode: 'agent',
  messages: [],
  sessions: null,
  agents: [],
  teams: [],
  isStreaming: false,
  runId: null,
  isSessionsLoading: false,
  isSessionHistoryLoading: false,
  selectedEndpoint: '',
  authToken: '',
  selectedSkillIds: [],
  availableSkills: [],
  selectedBmDocsets: [],
  selectedLlmModel: null,
  selectedLlmModelName: null,
  isWsReconnecting: false,
  activeTab: 'recent',
  readonlySessionHint: null,
  sessionTitle: null,
  activeSessionGroup: null,
  imGroup: null,
  redmineUrl: '',
  redmineIssueId: '',
  sessionTrigger: '',
  sessionTriggerSource: '',
  sessionAsyncTasks: [],
};

@Injectable({
  providedIn: 'root',
})
export class AgentChatStateService {
  private state = new BehaviorSubject<AgentChatState>(initialState);
  readonly state$ = this.state.asObservable();

  /** 新建协同会话事件，由 WS 触发，sessions 组件订阅后插入本地 taskSessions */
  private _taskSessionAdded$ = new Subject<NewTaskSessionEvent>();
  readonly taskSessionAdded$ = this._taskSessionAdded$.asObservable();

  /** 协同会话移除事件（如 workflow error 时），sessions 组件订阅后从本地 taskSessions 移除 */
  private _taskSessionRemoved$ = new Subject<string>();
  readonly taskSessionRemoved$ = this._taskSessionRemoved$.asObservable();

  /** 插件侧发起的 openSession 请求，sessions 组件订阅后调用 selectSession */
  private _pluginOpenSession$ = new Subject<{ sessionId: string; tab?: string }>();
  readonly pluginOpenSession$ = this._pluginOpenSession$.asObservable();

  emitPluginOpenSession(sessionId: string, tab?: string): void {
    this._pluginOpenSession$.next({ sessionId, tab });
  }

  /** 请求重载当前会话历史（如超时操作后刷新 runs 状态），sessions 组件订阅后重新拉取详情 */
  private _reloadSessionHistory$ = new Subject<string>();
  readonly reloadSessionHistory$ = this._reloadSessionHistory$.asObservable();

  emitReloadSessionHistory(sessionId: string): void {
    this._reloadSessionHistory$.next(sessionId);
  }

  private _scrollToBottom$ = new Subject<void>();
  readonly scrollToBottom$ = this._scrollToBottom$.asObservable();

  emitScrollToBottom(): void {
    this._scrollToBottom$.next();
  }

  emitTaskSessionAdded(event: NewTaskSessionEvent): void {
    this._taskSessionAdded$.next(event);
  }

  private _sessionForked$ = new Subject<SessionForkedEvent>();
  readonly sessionForked$ = this._sessionForked$.asObservable();

  emitSessionForked(event: SessionForkedEvent): void {
    this._sessionForked$.next(event);
  }

  emitTaskSessionRemoved(sessionId: string): void {
    this._taskSessionRemoved$.next(sessionId);
  }

  getState(): AgentChatState {
    return this.state.value;
  }

  get agentId(): string | null {
    return this.state.value.agentId;
  }
  get sessionId(): string | null {
    return this.state.value.sessionId;
  }
  get teamId(): string | null {
    return this.state.value.teamId;
  }
  get dbId(): string | null {
    return this.state.value.dbId;
  }
  get mode(): 'agent' | 'team' {
    return this.state.value.mode;
  }
  get messages(): ChatMessage[] {
    return this.state.value.messages;
  }
  get isStreaming(): boolean {
    return this.state.value.isStreaming;
  }
  get runId(): string | null {
    return this.state.value.runId;
  }

  /** 当前 session 是否为通过分享链接加载的会话 */
  get isSharedSession(): boolean {
    const { sessionId, sessions } = this.state.value;
    if (!sessionId || !sessions) return false;
    return !!sessions.find((s) => s.sessionId === sessionId)?.shareToken;
  }

  /** 当前 session 是否为只读（分享会话 或 他人/跨组会话） */
  get isReadonlySession(): boolean {
    return this.isSharedSession || !!this.state.value.readonlySessionHint;
  }

  /** 只读会话的提示文案 */
  get readonlySessionHint(): string {
    if (this.state.value.readonlySessionHint) return this.state.value.readonlySessionHint;
    if (this.isSharedSession) return '此为分享的会话，仅供查看';
    return '';
  }

  setReadonlySessionHint(v: string | null): void {
    this.update({ readonlySessionHint: v });
  }

  setAgentId(v: string | null): void {
    this.update({ agentId: v });
  }
  setSessionId(v: string | null): void {
    if (v === null) {
      this.update({ sessionId: v, selectedSkillIds: [], selectedBmDocsets: [], readonlySessionHint: null, activeSessionGroup: null, imGroup: null, redmineUrl: '', redmineIssueId: '', sessionAsyncTasks: [] });
    } else {
      // 切换 session 时先清掉上一会话的异步任务，待 rundetail 返回后再写入
      this.update({ sessionId: v, readonlySessionHint: null, imGroup: null, redmineUrl: '', redmineIssueId: '', sessionAsyncTasks: [] });
    }
  }
  setActiveSessionGroup(v: string | null): void {
    this.update({ activeSessionGroup: v });
  }
  setTeamId(v: string | null): void {
    this.update({ teamId: v });
  }
  setDbId(v: string | null): void {
    this.update({ dbId: v });
  }
  setMode(v: 'agent' | 'team'): void {
    this.update({ mode: v });
  }
  setMessages(v: ChatMessage[] | ((prev: ChatMessage[]) => ChatMessage[])): void {
    const next = typeof v === 'function' ? v(this.state.value.messages) : v;
    this.update({ messages: next });
  }
  setSessions(v: SessionEntry[] | null | ((prev: SessionEntry[] | null) => SessionEntry[] | null)): void {
    const next = typeof v === 'function' ? v(this.state.value.sessions) : v;
    this.update({ sessions: next });
  }
  setAgents(v: AgentDetails[]): void {
    this.update({ agents: v });
  }
  setTeams(v: TeamDetails[]): void {
    this.update({ teams: v });
  }
  setIsStreaming(v: boolean): void {
    this.update({ isStreaming: v });
  }
  setRunId(v: string | null): void {
    this.update({ runId: v });
  }
  setIsSessionsLoading(v: boolean): void {
    this.update({ isSessionsLoading: v });
  }
  setIsSessionHistoryLoading(v: boolean): void {
    this.update({ isSessionHistoryLoading: v });
  }
  setAuthToken(v: string): void {
    this.update({ authToken: v });
  }
  setSelectedEndpoint(v: string): void {
    this.update({ selectedEndpoint: v });
  }
  setSelectedSkillIds(v: string[]): void {
    this.update({ selectedSkillIds: v });
  }
  setAvailableSkills(v: AvailableSkill[]): void {
    this.update({ availableSkills: v });
  }
  setSelectedBmDocsets(v: SelectedBmDocset[]): void {
    this.update({ selectedBmDocsets: v });
  }
  setSelectedLlmModel(id: string | null, name: string | null = null): void {
    this.update({ selectedLlmModel: id, selectedLlmModelName: name });
  }
  setIsWsReconnecting(v: boolean): void {
    this.update({ isWsReconnecting: v });
  }

  update(partial: Partial<AgentChatState>): void {
    this.state.next({ ...this.state.value, ...partial });
  }

  getQueryParams(): { agent?: string; session?: string; team?: string; db_id?: string; tab?: string } {
    const s = this.state.value;
    const q: { agent?: string; session?: string; team?: string; db_id?: string; tab?: string } = {};
    if (s.agentId) q.agent = s.agentId;
    if (s.sessionId) q.session = s.sessionId;
    if (s.teamId) q.team = s.teamId;
    if (s.dbId) q.db_id = s.dbId;
    if (s.activeTab === 'task') q.tab = 'task';
    else q.tab = undefined;
    return q;
  }

  syncFromQueryParams(params: { agent?: string; session?: string; team?: string; db_id?: string; tab?: string }): void {
    this.update({
      agentId: params.agent ?? null,
      sessionId: params.session ?? null,
      teamId: params.team ?? null,
      dbId: params.db_id ?? null,
      activeTab: (params.tab === 'task' ? 'task' : 'recent') as 'recent' | 'task',
    });
  }
}
