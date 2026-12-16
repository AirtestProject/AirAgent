/**
 * TestAgent 执行记录的后端原始形状（snake_case）。
 * 列表 / TestAgentStart / 详情接口共用；mapper 负责转成前端视图模型。
 */

export interface RawDevInfo {
  type?: string;
  uuid?: string;
  serialno?: string;
  platform?: string;
}

export interface RawNodeKindObj {
  key?: string;
  name?: string;
  icon?: string;
  default_next?: string;
  default_prev?: string;
  prev?: string[];
  next?: string[];
  allow_switch_node?: string[];
  init_extral_data?: Record<string, unknown>;
}

export interface RawXmindNode {
  topic?: string;
  image?: string | null;
  id: string;
  parentid?: string | null;
  /** 字符串（仅根节点 normal_node）或对象（其他节点） */
  node_kind_key: string | RawNodeKindObj;
  children?: RawXmindNode[];
  /** 节点本体可能携带执行结果（详情接口返回的 xmind 已含这些字段） */
  success?: boolean;
  description?: string;
  assertion?: string;
}

export interface RawXmindWrapper {
  id?: number;
  filename?: string;
  content?: Array<{ sheet?: string; data?: { id?: string; data?: RawXmindNode } }>;
}

/** 列表接口 / TestAgentStart 共用的执行记录形状 */
export interface RawTestAgentExecution {
  /** 数据库主键 */
  id?: number;
  session_id?: string;
  testagent_session_id: string;
  timestamp?: number;
  case_name?: string;
  dev_info?: RawDevInfo;
  platform?: string;
  device_id?: string;
  status?: string;
  statistics?: Record<string, number>;
  started_at?: string | null;
  ended_at?: string | null;
  /** 详情接口 / TestAgentStart 才有 */
  xmind?: RawXmindWrapper[];
}
