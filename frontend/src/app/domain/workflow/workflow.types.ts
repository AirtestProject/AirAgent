export type WorkflowStatus = 'running' | 'completed' | 'error' | 'cancelled';
export type WorkflowTaskStatus = 'running' | 'completed' | 'error' | 'cancelled';

export interface WorkflowToolCallImage {
  id: string;
  /** 老格式：二次 base64 编码的图片数据 */
  content?: string;
  mimeType: string;
  /** 新格式：完整 URL（source='url' 时使用） */
  url?: string;
  /** 新格式：工作区相对路径（source='workspace' 时使用） */
  filepath?: string;
  /** 新格式：标识图片来源；缺省时按 url/filepath 格式自动推断 */
  source?: 'workspace' | 'url';
  /** 工作区子类型：'workspace_group'（组目录，默认）或 'workspace_personal'（个人目录） */
  altText?: string;
  /** 运行时字段：workspace 图片解析后的签名 URL，由渲染层懒加载写入 */
  resolvedUrl?: string;
  /** 运行时字段：解析失败标记 */
  resolveError?: boolean;
  /** 回放降载：base64 已从时间线剥离，按需从 ReplayImageCache 取 */
  contentOmitted?: boolean;
  contentBytes?: number;
}


export interface WorkflowToolCallItem {
  toolCallId: string;
  taskRunId: string;
  toolName: string;
  toolArgs: string;
  metricsDuration: string;
  result: string;
  images?: WorkflowToolCallImage[];
  status: 'running' | 'completed';
  createdAt: number;
  updatedAt: number;
}

/** 子任务 tab 动态上下文批次 */
export interface WorkflowTaskSteerBlock {
  messages: string[];
  startIndex: number;
  createdAt: number;
}

/** 子任务 tab 有序展示片段 */
export type WorkflowTaskTabReplySegment =
  | { type: 'run_content'; text: string }
  | { type: 'reasoning'; text: string }
  | { type: 'tool_call'; toolCallId: string }
  | { type: 'steer'; steer: WorkflowTaskSteerBlock };

export interface WorkflowTaskTabItem {
  tabId: string;
  runId: string;
  runType: 'run' | 'team';
  title: string;
  /** 副标题，展示 stepName */
  subtitle?: string;
  status: WorkflowTaskStatus;
  createdAt: number;
  updatedAt: number;
  summaryText: string;
  /** RunContent / ToolCall / UserSteerMessage 时序片段 */
  replySegments?: WorkflowTaskTabReplySegment[];
  /** RunIntermediateContent 累加内容（MD 格式） */
  intermediateContent?: string;
  stepId: string;
  stepName: string;
}

export interface WorkflowStepTaskBundle {
  stepId: string;
  totalCount: number;
  runningCount: number;
  completedCount: number;
  failedCount: number;
  cancelledCount: number;
  latestActiveAt: number;
  summaryText: string;
  tabs: WorkflowTaskTabItem[];
}

export interface WorkflowPlanTaskCard {
  planBindingKey: string;
  planWorkflowId: string;
  planDescription: string;
  createdAt: number;
  updatedAt: number;
  taskBundle: WorkflowStepTaskBundle;
  /** 子 workflow 内部 step 执行流程（线性流程图数据） */
  subWorkflowSteps?: SubWorkflowStepNode[];
  /** main-agent task_execute_tool 调用信息（与此 plan 绑定，可能多条，表示重试） */
  mainAgentToolCalls?: WorkflowToolCallItem[];
}

export interface PlanUpdatedStepItem {
  plan_id: string;
  agent_id: string;
  description: string;
  status: string;
  depends_on: string;
}

export type WorkflowStepRenderContent =
  | { type: 'orchestrate'; goal: string }
  | {
      type: 'flatten_plan';
      steps: Array<{ step_number: number; task_description: string; status?: 'pending' | 'retry' | 'succeeded' | 'error' | null }>;
    }
  | { type: 'execute_plan'; text: string }
  | { type: 'format_result'; text: string }
  | { type: 'raw'; content: unknown };

/** file_download 事件中的下载文件条目 */
export interface WorkflowDownloadFile {
  url: string;
  name: string;
  /** 文件过期时间戳（秒级 unix timestamp） */
  expiresAt?: number;
}

export interface WorkflowStepViewModel {
  stepId: string;
  stepName: string;
  stepIndex: number;
  displayName: string;
  iconKey: string;
  status: WorkflowStatus;
  createdAt: number;
  updatedAt: number;
  rawContent?: unknown;
  renderContent?: WorkflowStepRenderContent;
  /** 计划版本号，每次 PlanUpdated 覆盖更新时 +1，用于驱动 UI 变更动画 */
  planVersion?: number;
  taskBundle?: WorkflowStepTaskBundle;
  planTaskCards?: WorkflowPlanTaskCard[];
  toolCalls?: WorkflowToolCallItem[];
  /** file_download 事件附带的可下载文件列表 */
  downloadFiles?: WorkflowDownloadFile[];
}

export interface WorkflowThinking {
  event: string;
  content: string;
}

/** Loop 模式下 PlanUpdated 之前的顶层 step 事件，用于任务理解 thinking panel */
export interface PrePlanStepEntry {
  stepName: string;
  status: 'running' | 'completed';
  createdAt: number;
}

/** 子 workflow 内部 step 节点（用于 plan 卡片详情的线性流程图） */
export interface SubWorkflowStepNode {
  stepId: string;
  stepName: string;
  status: 'running' | 'completed' | 'error' | 'cancelled';
  createdAt: number;
}

/** HITL 选择题选项 */
export interface WorkflowHitlOption {
  label: string;
  description: string;
  selected: boolean;
}

/**
 * 选择题选项的选中键是 label。Agno 允许 label 为空，此时若 description 有内容，用它补上 label。
 * 补过之后 description 置空，避免同一段文字在标题和说明里各显示一次。
 */
export function resolveHitlOptionLabel(label: unknown, description: unknown): { label: string; description: string } {
  const rawLabel = typeof label === 'string' ? label : '';
  const rawDescription = typeof description === 'string' ? description : '';
  if (rawLabel.trim()) {
    return { label: rawLabel, description: rawDescription };
  }
  const filled = rawDescription.trim();
  if (!filled) {
    return { label: '', description: rawDescription };
  }
  return { label: filled, description: '' };
}

/** HITL 选择题 schema */
export interface WorkflowHitlFeedbackSchema {
  question: string;
  header: string;
  multiSelect: boolean;
  selectedOptions: string[] | null;
  options: WorkflowHitlOption[];
  /** 是否允许自由输入"其他"选项（后端 allow_free_text，缺省按 false 处理） */
  allowFreeText: boolean;
  /** 后端 item.id，用于匹配 tools 数组中的 tool_call_id */
  id?: string;
  /** 匹配 tools[tool_call_id].tool_name，用作"由{xxx}发起"副标题 */
  sourceToolName?: string;
}

/** HITL 填空题 schema（user_input_schema item） */
export interface WorkflowHitlInputSchema {
  name: string;
  fieldType: string;
  description: string;
  value: string | null;
  /** 后端 item.id，用于匹配 tools 数组中的 tool_call_id */
  id?: string;
  /** 匹配 tools[tool_call_id].tool_name，用作"由{xxx}发起"副标题 */
  sourceToolName?: string;
}

/**
 * HITL 二次确认 schema。
 * 主 Agent：StepExecutorPaused.executor_requirements[].tool_execution.requires_confirmation === true 时渲染；
 * 条目可来自 confirmation_requests，缺省则从 tool_execution 补一条。
 * 子 Agent：仍读 RemoteAgentHITLRequest.confirmation_requests。
 * 用户提交时回传：{ id, confirmed: boolean, note: string|null }
 */
export interface WorkflowHitlConfirmation {
  /** tool_call_id，作为提交时的 id */
  id: string;
  /** 工具名（item.tool_name），用于标题展示，缺失则降级 */
  toolName: string;
  /** 后端附带的提示文案，作为副文本 */
  message: string | null;
  /** 后端附带的额外说明，作为副文本（与 message 分行） */
  note: string | null;
  /** 用户决策：null=未选, true=确认, false=拒绝 */
  confirmed: boolean | null;
  /** 用户填写的拒绝理由（仅 confirmed === false 时有意义，可空） */
  rejectNote: string;
  /** 匹配 tools[tool_call_id].tool_name，用作"由{xxx}发起"副标题 */
  sourceToolName?: string;
  /** 匹配 tools[tool_call_id].toolArgs，用于展示执行参数 */
  toolArgs?: unknown;
}

/**
 * HITL 输出审核（output_review_requests item）。
 * 用户提交时回传：{ id, approved: boolean }
 */
export interface WorkflowHitlOutputReview {
  id: string;
  message: string;
  isPostExecution: boolean;
  /** null=未选, true=批准, false=拒绝 */
  approved: boolean | null;
}

/** StepExecutorPaused 事件中的单个 executor requirement */
export interface WorkflowHitlRequirement {
  /** executor requirement 的唯一标识（后端 id 字段） */
  executorId: string;
  /** 原始事件数据，提交时需回传 */
  raw: Record<string, unknown>;
  /** 解析后的选择题 schema 列表（user_feedback_schema 数组，一个 requirement 可包含多个问题） */
  feedbackSchemas: WorkflowHitlFeedbackSchema[];
  /** 解析后的填空题 schema 列表（user_input_schema 数组，一个 requirement 可包含多个输入框） */
  inputSchemas: WorkflowHitlInputSchema[];
  /** 解析后的二次确认列表（confirmation_requests 数组，可与 feedback/input 共存） */
  confirmationRequests?: WorkflowHitlConfirmation[];
  /** 解析后的输出审核列表（output_review_requests 数组） */
  outputReviewRequests?: WorkflowHitlOutputReview[];
  /** tool_execution.answered — true 表示已回答，无需用户操作 */
  answered: boolean;
  /** 在原始 executor_requirements 数组中的索引，提交时用于精确定位回填位置 */
  originalIndex: number;
}

/** HITL 来源类型 */
export type WorkflowHitlType = 'main' | 'remote';

/** 主 agent / 子 agent HITL 状态 */
export interface WorkflowHitlState {
  sessionId: string;
  runId: string;
  /** HITL 来源：main=主agent(StepExecutorPaused), remote=子agent(RemoteAgentHITLRequest) */
  hitlType: WorkflowHitlType;
  /** 子 agent HITL 的唯一标识（hitl_id），主 agent 无此字段 */
  remoteHitlId?: string;
  /** executor_requirements 解析结果 */
  requirements: WorkflowHitlRequirement[];
  /** 原始事件中的 step_requirements 数据，提交时作为基础模板（仅主 agent） */
  rawStepRequirements: unknown[];
  /** 是否已提交 */
  submitted: boolean;
  /** 服务端外部执行审核（external_execution=true），前端仅展示等待提示，不可交互 */
  externalExecution?: boolean;
}

/** HITL 在 timeline 中的插入位置 */
export type WorkflowHitlPlacement =
  | 'before_steps' // PlanUpdated 之前收到，在所有 steps 前面
  | 'in_execute_plan' // execute_plan step 存在期间收到，和 plan card 同级
  | 'after_steps'; // 其他时机收到，在 steps 后面

/** 带位置信息的 HITL 条目 */
export interface WorkflowHitlItem {
  id: string;
  placement: WorkflowHitlPlacement;
  state: WorkflowHitlState;
  /**
   * 流程图时序。主 agent 取 StepExecutorPaused 的时间，
   * 子 agent 取 RemoteAgentHITLRequest 的时间。
   */
  createdAt?: number;
}

/** Checkpoint 卡片数据（WorkflowCheckpointCreated 事件，write-once） */
export interface WorkflowCheckpointItem {
  /** 身份 key = checkpoint_key，全局唯一 */
  checkpointKey: string;
  /** per-run 自增序号（1-based，按到达顺序） */
  index: number;
  /** 创建时间（unix 秒） */
  createdAt: number;
  /** 事件 message_index */
  messageIndex: number;
  /** 事件 continue_from */
  continueFrom: number;
  /** 事件 checkpoint_status（RUNNING 等，仅回显） */
  status: string;
  /** 源子 run（loop 等），仅元数据 */
  sourceAgentRunId?: string;
  stepId?: string;
}

export interface WorkflowRunMetrics {
  cacheReadTokens: number;
  cacheWriteTokens: number;
  inputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  totalTokens: number;
  cost?: number;
}

/** UserSteerMessage 动态上下文批次 */
export interface WorkflowMainAgentSteerBlock {
  messages: string[];
  /** 本批次首条消息的全局序号（从 1 起） */
  startIndex: number;
  createdAt: number;
}

/** main-agent 结果区有序片段 */
export type WorkflowMainAgentReplySegment =
  | { type: 'run_content'; text: string }
  | { type: 'reasoning'; text: string }
  | { type: 'steer'; steer: WorkflowMainAgentSteerBlock }
  | { type: 'hitl'; hitlId: string }
  | { type: 'checkpoint'; checkpointKey: string };

export interface WorkflowTimelineMessage {
  sessionId: string;
  runId: string;
  workflowId: string;
  workflowName: string;
  status: WorkflowStatus;
  /** 平台状态：timeout 表示该 run 超时关闭 */
  platformStatus?: string;
  createdAt: number;
  updatedAt: number;
  finalContent?: string;
  /** main-agent 结果区有序片段（RunContent 与 UserSteerMessage 动态上下文） */
  mainAgentReplySegments?: WorkflowMainAgentReplySegment[];
  thinking?: WorkflowThinking | null;
  /** RunIntermediateContent 累加内容（MD 格式），按 runId 归属 */
  intermediateContent?: string;
  steps: WorkflowStepViewModel[];
  /** 主 agent HITL 列表（可出现多次，按收到时机记录位置） */
  hitlItems?: WorkflowHitlItem[];
  /** 主 agent Checkpoint 列表（按到达顺序，write-once） */
  checkpointItems?: WorkflowCheckpointItem[];
  /** 该 workflow run 最后收到的 event_index（per-run 递增），用于断线恢复时定位进度 */
  lastEventIndex?: number;
  /** Loop 模式：PlanUpdated 之前收到的顶层 step 事件列表（用于任务理解 thinking panel） */
  prePlanSteps?: PrePlanStepEntry[];
  /** Loop 模式：是否已收到 PlanUpdated（用于判断是否收起 thinking panel） */
  hasPlanUpdated?: boolean;
  /** 该 workflow run 的 token 消耗统计（从 completion 事件的 step_results 聚合） */
  runMetrics?: WorkflowRunMetrics;
  /** Loop 模式：execute_plan step 建立前收到的 main-agent toolCalls 暂存区 */
  pendingMainAgentToolCalls?: WorkflowToolCallItem[];
  /** Loop 模式：plan 卡片建立前收到的 task_execute_tool 暂存，key 为 planId */
  pendingPlanToolCalls?: Record<string, WorkflowToolCallItem[]>;
}

export interface WorkflowHistoryRunEvent {
  event?: string;
  custom_event?: string;
  customEvent?: string;
  run_id?: string;
  runId?: string;
  step_id?: string;
  stepId?: string;
  step_name?: string;
  stepName?: string;
  step_index?: number;
  stepIndex?: number;
  workflow_id?: string;
  workflowId?: string;
  workflow_name?: string;
  workflowName?: string;
  session_id?: string;
  sessionId?: string;
  created_at?: number;
  createdAt?: number;
  content?: unknown;
  reasoning_content?: unknown;
  reasoningContent?: unknown;
  plan_description?: string;
  planDescription?: string;
  parent_run_id?: string;
  parentRunId?: string;
  agent_id?: string;
  agentId?: string;
  agent_name?: string;
  agentName?: string;
  tool?: unknown;
  user_display_name?: string;
  userDisplayName?: string;
  payload?: unknown;
  metadata?: unknown;
}

export interface WorkflowHistoryRun {
  run_id?: string;
  runId?: string;
  run_input?: string;
  runInput?: string;
  workflow_id?: string;
  workflowId?: string;
  workflow_name?: string;
  workflowName?: string;
  session_id?: string;
  sessionId?: string;
  created_at?: string | number;
  createdAt?: string | number;
  status?: string;
  content_type?: string;
  contentType?: string;
  content?: unknown;
  /** 平台状态：timeout 表示该 run 超时关闭 */
  platform_status?: string;
  platformStatus?: string;
  events?: WorkflowHistoryRunEvent[];
  step_results?: unknown[];
  stepResults?: unknown[];
  step_executor_runs?: unknown[];
  stepExecutorRuns?: unknown[];
}

export interface WorkflowStreamState {
  activeSessionId: string | null;
  workflowBySession: Record<string, WorkflowTimelineMessage[]>;
  runToStepMap: Record<string, string>;
  runToPlanWorkflowMap: Record<string, string>;
  planWorkflowToStepMap: Record<string, string>;
  stepToSessionMap: Record<string, string>;
  /**
   * Plan 归属查找映射表。同时存两种格式的 key，都指向同一个卡片的主 planBindingKey：
   * - `${stepId}::${planId}` → planBindingKey（供 runId 含 ":" 时使用）
   * - `${stepId}::${workflowId}` → planBindingKey（供 runId 不含 ":" 时使用）
   */
  planBindingLookupMap: Record<string, string>;
}
