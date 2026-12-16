export interface AgentDetails {
  id: string;
  name?: string;
  dbId?: string;
  model?: { name: string; model: string; provider: string };
}

export interface TeamDetails {
  id: string;
  name?: string;
  dbId?: string;
  model?: { name: string; model: string; provider: string };
}

export interface SessionEntry {
  sessionId: string;
  sessionName: string;
  createdAt: number;
  updatedAt?: number;
  scope?: 'private' | 'project';
  /** 是否置顶（来自列表接口 pinned 字段） */
  pinned?: boolean;
  /** 分享 token，仅通过分享链接加载的会话才有值，后续切换回该会话时需携带 */
  shareToken?: string;
  /** 触发来源，如 Im_chat */
  trigger?: string;
  /** 触发源标识（如 Im_chat 场景下的群号） */
  triggerSource?: string;
}

export interface SessionsResponse {
  data: SessionEntry[];
  meta?: { page: number; limit: number; totalPages: number; totalCount: number };
}
