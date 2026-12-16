/** 任务状态 */
export type TaskStatus = 'running' | 'review' | 'completed' | 'timeout';

/** 触发来源 */
export type TriggerSource = 'redmine' | 'ci/cd' | 'test-agent' | 'manual' | '';

/** Agent 节点状态 */
export type AgentNodeStatus = 'completed' | 'running' | 'failed' | 'pending' | 'review';

/** Agent 流水线节点 */
export interface AgentNode {
  name: string;
  order: number;
  status: AgentNodeStatus;
}

/** 运行中 Agent 消息 */
export interface RunningAgent {
  name: string;
  message: string;
}

/**
 * HITL 填空题字段
 * 对应后端 user_input_schema 元素：{ name, field_type, description, value, id? }
 */
export interface UserInputField {
  /** 字段 key，用于回填到提交体 */
  name: string;
  /** 字段类型（如 'str' / 'int' 等），目前主要用于提示 */
  fieldType: string;
  /** 面向用户的问题描述 */
  description: string;
  /** 当前值（后端初始给 null，用户填写后写入） */
  value: string | null;
  /** 后端 item.id，用于匹配 tools 数组中的 tool_call_id */
  id?: string;
  /** 匹配 tools[tool_call_id].tool_name，用作"由{xxx}发起"副标题 */
  sourceToolName?: string;
}

/** HITL 选择题单个选项 */
export interface UserFeedbackOption {
  label: string;
  description: string;
  selected: boolean;
}

/**
 * HITL 选择题
 * 对应后端 user_feedback_schema 元素：{ header, question, multi_select, selected_options, options, id? }
 */
export interface UserFeedbackSchema {
  /** 问题类型头部（如"查询类型"） */
  header: string;
  /** 具体问题（如"您想查询什么内容？"） */
  question: string;
  /** 是否多选 */
  multiSelect: boolean;
  /** 后端回显的已选项（通常初始为 null） */
  selectedOptions: string[] | null;
  /** 选项列表 */
  options: UserFeedbackOption[];
  /** 是否允许自由输入"其他"选项（后端 allow_free_text，缺省按 false 处理） */
  allowFreeText: boolean;
  /** 后端 item.id，用于匹配 tools 数组中的 tool_call_id */
  id?: string;
  /** 匹配 tools[tool_call_id].tool_name，用作"由{xxx}发起"副标题 */
  sourceToolName?: string;
}

/**
 * HITL 二次确认
 * 对应后端 confirmation_requests 元素：{ id, tool_name?, message?, note? }
 * 用户提交时回传：{ id, confirmed: boolean, note: string|null }
 */
export interface UserConfirmationRequest {
  /** tool_call_id，作为提交时的 id */
  id: string;
  /** 工具名（item.tool_name），用于标题展示，缺失则降级 */
  toolName: string;
  /** 后端附带的提示文案 */
  message: string | null;
  /** 后端附带的额外说明 */
  note: string | null;
  /** 用户决策：null=未选, true=确认, false=拒绝 */
  confirmed: boolean | null;
  /** 用户填写的拒绝理由 */
  rejectNote: string;
  /** 匹配 tools[tool_call_id].tool_name，用作"由{xxx}发起"副标题 */
  sourceToolName?: string;
  /** 匹配 tools[tool_call_id].toolArgs，用于展示执行参数 */
  toolArgs?: unknown;
}

/**
 * HITL 输出审核（output_review_requests item）
 */
export interface UserOutputReviewRequest {
  id: string;
  message: string;
  isPostExecution: boolean;
  /** null=未选, true=批准, false=拒绝 */
  approved: boolean | null;
}

/**
 * 工具执行体，对应 step_requirements[].executor_requirements[].tool_execution。
 */
export type ToolExecution = Record<string, unknown> & {
  answered?: boolean | null;
  requires_confirmation?: boolean | null;
  user_input_schema?: Record<string, unknown>[] | null;
  user_feedback_schema?: Record<string, unknown>[] | null;
  confirmation_requests?: Record<string, unknown>[] | null;
};

/**
 * 单个 executor 待填信息，对应 step_requirements[].executor_requirements[]。
 *
 * schema 在 `tool_execution` 内部 + 外层镜像各有一份，回写时两处都要改。
 */
export type ExecutorRequirement = Record<string, unknown> & {
  id?: string;
  tool_execution?: ToolExecution;
  user_input_schema?: Record<string, unknown>[] | null;
  user_feedback_schema?: Record<string, unknown>[] | null;
  confirmation_requests?: Record<string, unknown>[] | null;
};

/**
 * 流程 step 待填信息，对应 step_requirements[]。
 *
 * `hitl_id === null` 分支下由 step_requirements 承载交互，提交时走
 * `continue-workflow`，需要把本对象深拷贝 + 回写后整体回传。
 */
export type StepRequirement = Record<string, unknown> & {
  run_id?: string;
  step_id?: string;
  executor_requirements?: ExecutorRequirement[];
};

/**
 * 人工审批 / HITL 相关数据，对应后端 last_activity.review。
 * 填空与选择两种形态互斥：
 * - userInputSchema：填空题
 * - userFeedbackSchema：选择题
 *
 * 两种后端协议：
 * 1. `hitlId` 存在：走 `hitl-resume`，user_inputs / user_selections 精简回传
 * 2. `hitlId === null` 且 `stepRequirements` 存在：走 `continue-workflow`，
 *    原样回传 step_requirements（内部字段被回写）
 */
export interface ReviewActivity {
  /** HITL 交互回话 ID，用于 hitl-resume 提交；为空则走 continue-workflow */
  hitlId?: string;
  /** continue-workflow 需要的 run_id（从 step_requirements[0].run_id 推导） */
  runId?: string;
  /** 后端原始 step_requirements，提交时原样回传 */
  stepRequirements?: StepRequirement[];
  /** HITL 填空题（与其他类型互斥） */
  userInputSchema?: UserInputField[];
  /** HITL 选择题（与其他类型互斥） */
  userFeedbackSchema?: UserFeedbackSchema[];
  /** HITL 二次确认（与其他类型互斥） */
  userConfirmationRequests?: UserConfirmationRequest[];
  /** HITL 输出审核（与其他类型互斥） */
  userOutputReviewRequests?: UserOutputReviewRequest[];
  /** 服务端外部执行审核，前端仅展示等待提示，不可交互 */
  externalExecution?: boolean;
}

/** 最近活动 */
export interface LastActivity {
  agents?: AgentNode[];
  runningAgents?: RunningAgent[];
  /** 仅当 session.status === 'review' 时存在 */
  review?: ReviewActivity;
}

/**
 * 把后端 related_person / notifier 字段归一化为 string[]。
 * 兼容后端双重 JSON 序列化产生的脏数据：
 *   "[\"金陶威\"]"  →  ["金陶威"]
 * - null/undefined → []
 * - 数组 → 过滤出字符串元素
 * - JSON 字符串（解析后为数组）→ 解析结果
 * - 其他 → []
 */
export function normalizeStringArray(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value.filter((v): v is string => typeof v === 'string');
  }
  if (typeof value === 'string' && value.trim()) {
    try {
      const parsed = JSON.parse(value);
      if (Array.isArray(parsed)) {
        return parsed.filter((v): v is string => typeof v === 'string');
      }
    } catch {
      // 非合法 JSON，忽略
    }
  }
  return [];
}

/** 协同会话 */
export interface TaskSession {
  id: number;
  userDisplayName: string;
  relatedPerson?: string[] | null;
  /** 任务通知人（更新相关人时需原样回传） */
  notifier?: string[] | null;
  sessionId: string;
  runId: string | null;
  firstMessage: string;
  title: string;
  agent: string | null;
  createdAt: string;
  updatedAt: string;
  deleted: boolean;
  taskType: string;
  sessionType: string;
  trigger: string;
  model: string;
  scope: string;
  status: TaskStatus;
  lastActivity: LastActivity;
  triggerSource: TriggerSource;
  endAt: string | null;
  user: number;
  group: number;
  /** 是否置顶（来自列表接口 is_pinned 字段，转驼峰为 isPinned） */
  isPinned?: boolean;
  /** 关联的需求管理系统工单地址（来自列表接口 redmine_url 字段），空表示无 */
  redmineUrl?: string;
  /** 关联的 Im 群信息（来自列表接口 Im_group 字段，转驼峰），null 表示未建群 */
  imGroup?: { imGroupId: string; groupName: string; status: string } | null;
}

/**
 * 将 relatedPerson 归一化为 string[]。
 * 兼容后端可能返回的数组、JSON 字符串、纯字符串等情况：
 * - 数组：过滤掉非字符串/空字符串后返回
 * - 字符串：先尝试 JSON.parse，若解析结果为数组则走数组逻辑；
 *   解析失败或结果非数组时，整体当作单个字符串返回
 * - 其他类型：返回 []
 */
export function normalizeRelatedPerson(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value.filter((item): item is string => typeof item === 'string' && item.trim().length > 0);
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (!trimmed) return [];
    try {
      const parsed = JSON.parse(trimmed);
      if (Array.isArray(parsed)) {
        return parsed.filter((item): item is string => typeof item === 'string' && item.trim().length > 0);
      }
    } catch {
      // 非合法 JSON，整体当作单个字符串
    }
    return [trimmed];
  }
  return [];
}

/** 分页列表响应 */
export interface TaskSessionListResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: TaskSession[];
}

/** 单人统计（看板视图 person_stats 元素） */
export interface PersonStat {
  /** 人员显示名 */
  person: string;
  /** 待人工确认数 */
  review: number;
  /** 超时关闭数 */
  timeout: number;
  /** 未完成数（进行中 + 待人工确认） */
  incomplete: number;
  /** 已完成数 */
  completed: number;
  /** 完成率（0–1 浮点） */
  completionRate: number;
}

/** 状态统计 */
export interface TaskSessionStats {
  running: number;
  review: number;
  completed: number;
  /** 超时关闭数 */
  timeout: number;
  total: number;
  /** 按人员维度统计（看板视图用，stats 接口返回 person_stats） */
  personStats?: PersonStat[];
}

/** 筛选参数 */
export interface TaskDashboardFilters {
  updatedAfter?: string;
  updatedBefore?: string;
  username?: string;
  triggerSource?: string;
  trigger?: string;
  statusIn?: string;
  /** 关联人筛选（后端 related_person） */
  relatedPerson?: string;
  /** 执行 Agent 筛选（后端 agent，值为数字员工 name） */
  agent?: string;
  /** 标题关键词筛选（后端 title） */
  title?: string;
  /** 全文搜索（后端 search，匹配任务标题 / Agent 等） */
  search?: string;
  /** 仅看与我相关（后端 related_me，传 'true'） */
  relatedMe?: string;
  /** 置顶项前置（后端 pin_first，传 'true'） */
  pinFirst?: string;
  /** 会话范围（侧栏协同会话传 'project'；任务大盘不传） */
  scope?: string;
}

/** 每个状态分组的分页状态 */
export interface StatusGroupPagination {
  pageIndex: number;
  pageSize: number;
  total: number;
  loading: boolean;
  /** 滚动加载更多中（追加模式，独立于全量 loading） */
  loadingMore: boolean;
}

/** 状态分组配置 */
export interface StatusGroup {
  key: TaskStatus;
  label: string;
  color: string;
  dotColor: string;
  sessions: TaskSession[];
  pagination: StatusGroupPagination;
}

/** 状态标签映射 */
export const STATUS_LABEL_MAP: Record<TaskStatus, string> = {
  running: '运行中',
  review: '待处理',
  completed: '已完成',
  timeout: '超时关闭',
} as const;

/** 看板视图状态标签映射（与处理视图用词略有不同） */
export const KANBAN_STATUS_LABEL_MAP: Record<TaskStatus, string> = {
  running: '进行中',
  review: '待人工确认',
  completed: '已完成',
  timeout: '超时关闭',
} as const;

/** 状态颜色映射 */
export const STATUS_COLOR_MAP: Record<TaskStatus, string> = {
  running: '#1677ff',
  review: '#fa541c',
  completed: '#52c41a',
  timeout: '#EFBF00',
} as const;

/** 状态标签颜色映射 (nz-tag 颜色) */
export const STATUS_TAG_COLOR_MAP: Record<TaskStatus, string> = {
  running: 'processing',
  review: 'warning',
  completed: 'success',
  timeout: 'warning',
} as const;

/** 任务大盘缓存快照（跨路由保持状态） */
export interface TaskDashboardSnapshot {
  groupName: string;
  statusGroups: StatusGroup[];
  stats: TaskSessionStats;
  dateRange: Date[];
  selectedUsername: string;
  selectedTriggerSource: string;
  selectedTrigger: string;
  selectedRelatedPerson: string;
  selectedAgent: string;
  /** 搜索关键词（后端 search）；切回大盘时需带回并参与重拉 */
  searchKeyword: string;
  collapsedGroups: TaskStatus[];
  teamMembers: { username: string; displayName: string }[];
  relatedMe: boolean;
  activeTab: 'inProgress' | 'completed';
  /** 顶层视图：处理视图 / 看板视图 */
  viewMode?: 'process' | 'kanban';
  /** 看板视图子视图：看板 / 列表 */
  kanbanSubView?: 'board' | 'list';
}

/** 触发来源标签映射 */
export const TRIGGER_SOURCE_LABEL_MAP: Record<string, string> = {
  redmine: 'Redmine',
  'ci/cd': 'CI/CD',
  'test-agent': '测试 Agent',
  manual: '手动',
} as const;

/** 发起方式标签映射 */
export const TRIGGER_LABEL_MAP: Record<string, string> = {
  api: '管线触发',
  celery: '定时任务',
  manual: '手动触发',
  webhook: 'Webhook触发',
} as const;
