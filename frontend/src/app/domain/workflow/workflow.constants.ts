export const WORKFLOW_EVENTS = {
  WorkflowStarted: 'WorkflowStarted',
  WorkflowCompleted: 'WorkflowCompleted',
  WorkflowError: 'WorkflowError',
  WorkflowCancelled: 'WorkflowCancelled',
  StepStarted: 'StepStarted',
  StepCompleted: 'StepCompleted',
} as const;

export const STEP_TASK_RUN_EVENTS = {
  RunStarted: 'RunStarted',
  TeamRunStarted: 'TeamRunStarted',
  RunContent: 'RunContent',
  TeamRunContent: 'TeamRunContent',
  RunCompleted: 'RunCompleted',
  TeamRunCompleted: 'TeamRunCompleted',
  RunError: 'RunError',
  TeamRunError: 'TeamRunError',
  RunCancelled: 'RunCancelled',
  TeamRunCancelled: 'TeamRunCancelled',
} as const;

/** 工具调用相关事件 */
export const TOOL_CALL_EVENTS = {
  ToolCallStarted: 'ToolCallStarted',
  ToolCallCompleted: 'ToolCallCompleted',
  TeamToolCallStarted: 'TeamToolCallStarted',
  TeamToolCallCompleted: 'TeamToolCallCompleted',
} as const;

/** 错误/异常事件 */
export const ERROR_EVENTS = {
  Error: 'error',
  ReconnectError: 'ReconnectError',
  /** continue-from-checkpoint / HITL 等请求失败 */
  HILError: 'HILError',
} as const;

/**
 * 所有 WS run 事件的合集（用于 guard 判断某事件名是否属于已知 run 事件）。
 * 等同于原 agent-ws-stream.service.ts 中的 RUN_EVENTS。
 */
export const ALL_RUN_EVENTS = {
  ...WORKFLOW_EVENTS,
  ...STEP_TASK_RUN_EVENTS,
  ...TOOL_CALL_EVENTS,
  ...ERROR_EVENTS,
} as const;

export type AllRunEventName = (typeof ALL_RUN_EVENTS)[keyof typeof ALL_RUN_EVENTS];

export const CUSTOM_RUN_EVENTS = {
  RunCancelled: 'RunCancelled',
} as const;

export type CustomRunEventName = (typeof CUSTOM_RUN_EVENTS)[keyof typeof CUSTOM_RUN_EVENTS];

export const STEP_TITLE_MAP: Record<string, string> = {
  orchestrate: '任务理解',
  flatten_plan: '计划',
  execute_plan: '任务执行',
  format_result: '结果摘要',
};

export const STEP_ICON_MAP: Record<string, string> = {
  orchestrate: 'bulb',
  flatten_plan: 'plan',
  execute_plan: 'rocket',
  format_result: 'summary',
};

export const DISPLAY_STEP_NAMES = new Set<string>(['orchestrate', 'flatten_plan', 'execute_plan', 'format_result']);

/** 主 timeline 展示顺序（与事件到达先后无关；PlanUpdated 晚于 execute start 时也保持此序） */
export const DISPLAY_STEP_ORDER: Record<string, number> = {
  orchestrate: 0,
  flatten_plan: 1,
  execute_plan: 2,
  format_result: 3,
};

export type WorkflowEventName = (typeof WORKFLOW_EVENTS)[keyof typeof WORKFLOW_EVENTS];
export type StepTaskRunEventName = (typeof STEP_TASK_RUN_EVENTS)[keyof typeof STEP_TASK_RUN_EVENTS];
