/**
 * 设备执行计划弹窗 - 类型定义
 *
 * 数据形状以本文件为准。后端 snake_case 字段经 HttpClientService 自动转 camelCase；
 * WebSocket 推送由 mapper 手动处理（不经过 HttpClientService）。
 */

/** 测试用例执行状态（前端枚举） */
export type CaseStatus = 'pending' | 'running' | 'passed' | 'failed';

/** 设备平台（与后端 dev_info.platform / 顶层 platform 字段对齐） */
export type DevicePlatform = 'android' | 'ios' | 'unknown';

/** 单个设备的执行计划 */
export interface DeviceTestPlan {
  /** 设备唯一 ID（platform + device_id 组合） */
  deviceId: string;
  /** 设备显示名 */
  deviceName: string;
  /** 设备平台（用于图标区分，未识别时为 'unknown'） */
  platform: DevicePlatform;
  /** 该设备下所有测试用例（一次执行 = 一个 case） */
  testCases: TestCase[];
}

/** 测试用例（对应后端一条 TestAgentExecution 记录） */
export interface TestCase {
  /**
   * 用例唯一 ID（前端主键，等于后端 testagent_session_id —— 用例子 ID）
   * - WS 事件用 testagent_session_id 路由到具体 case
   * - 列表 / TestAgentStart 推送均可获得，永不缺失
   */
  id: string;
  /**
   * 主会话 ID（后端 session_id）—— 用例所属的 chat session
   * 用作 step / end 事件的二次匹配，防止跨 session 污染
   */
  sessionId?: string;
  /** 数据库主键 id（仅列表接口可获得；HTTP 详情接口用此参数） */
  dbId?: number;
  /** 用例名称（来自后端 case_name） */
  name: string;
  /** 当前执行状态 */
  status: CaseStatus;
  /** 详情思维导图根节点；为空时详情视图显示空态（按需通过详情接口拉取） */
  detail?: MindNode;
  /** 统计信息（来自 TestAgentEnd.statistics 或列表接口 statistics） */
  statistics?: TestAgentStatistics;
  /** 设备分组 key（serialno）— 内部使用 */
  deviceKey?: string;
  /** 设备平台（android / ios / unknown）— 内部使用，分组时取首条 */
  platform?: DevicePlatform;
}

/**
 * 思维导图节点层级（与后端 node_kind_key.key 一一对应）
 *
 * - root              对应 normal_node（xmind 根节点容器）
 * - functionPoint     对应 function_point_node（功能点）
 * - testPoint         对应 test_point_node（测试点）
 * - precondition      对应 precondition_node（前置条件）
 * - step              对应 operation_step_node（操作步骤）
 * - expectation       对应 expected_result_node（预期结果）
 * - remark            对应 remark_node（备注）
 * - table             对应 table_node（表格）
 */
export type MindNodeLevel = 'root' | 'functionPoint' | 'testPoint' | 'precondition' | 'step' | 'expectation' | 'remark' | 'table';

/** 思维导图节点（递归结构） */
export interface MindNode {
  /** 节点唯一 ID（后端 xmind 节点的 id；TestAgentStep.xmind_node_id 即此值） */
  id: string;
  /** 节点显示文本（后端 topic） */
  label: string;
  /** 视觉层级 */
  level: MindNodeLevel;
  /** 节点状态（用于叶子节点变色 / 显示 ✓✗，由 TestAgentStep 推送回填） */
  status?: CaseStatus;
  /** 节点左侧 nz-icon 名（不传则不显示） */
  icon?: string;
  /** 默认是否展开（不传按 true 处理；前端实际使用本地 Map 管理） */
  expanded?: boolean;
  /** 子节点 */
  children?: MindNode[];
  /** 步骤描述（来自 TestAgentStep.description；Tooltip 展示） */
  description?: string;
  /** 断言内容（来自 TestAgentStep.assertion；Tooltip 展示） */
  assertion?: string;
  /** 截图链接（来自 xmind 节点 image 字段；当前未渲染，预留） */
  image?: string;
}

/** 视图状态 */
export type DevicePlanView = 'list' | 'detail';

/** 缩放范围（xmind 习惯：25% – 400%） */
export const ZOOM_MIN = 0.25;
export const ZOOM_MAX = 4.0;
/** 按钮 / 键盘快捷键缩放步长（每次 25% 增减，xmind 同步） */
export const ZOOM_STEP_BUTTON = 1.25;
/** 滚轮缩放步长（细粒度） */
export const ZOOM_STEP_WHEEL = 1.1;

/** 测试统计 */
export interface TestAgentStatistics {
  total?: number;
  passed?: number;
  failed?: number;
  [key: string]: number | undefined;
}

/** 后端原始字段名 → 步骤结果（用于跨树查找） */
export interface StepResult {
  status: CaseStatus;
  description?: string;
  assertion?: string;
}
