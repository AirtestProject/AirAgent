import { resolveSessionAsyncTasks, SessionAsyncTask } from '@domain/session-async-task';

/** 会话关联的 Im 讨论群。share_token 访问时后端固定为 null。 */
export interface SessionImGroup {
  imGroupId: string;
  groupName: string;
  status: string;
}

/**
 * GET /agent/chat-session/session-meta 的响应。
 * HttpClient 会把键转成 camelCase，解析时同时兼容 snake_case。
 */
export interface SessionMeta {
  sessionId: string;
  title: string;
  /** private / project */
  scope: string;
  groupName: string;
  /** pending / running / completed / failed / review / cancelled / timeout */
  platformStatus: string;
  imGroup: SessionImGroup | null;
  /** 关联需求管理系统工单地址；无关联时为空串 */
  redmineUrl: string;
  /** 关联需求管理系统工单号；无关联时为空串 */
  redmineIssueId: string;
  asyncJobs: SessionAsyncTask[];
}

export function parseSessionMeta(raw: unknown): SessionMeta | null {
  if (!raw || typeof raw !== 'object') return null;
  const record = raw as Record<string, unknown>;
  return {
    sessionId: readString(record, ['sessionId', 'session_id']),
    title: readString(record, ['title']),
    scope: readString(record, ['scope']).toLowerCase(),
    groupName: readString(record, ['groupName', 'group_name']),
    platformStatus: readString(record, ['platformStatus', 'platform_status']).toLowerCase(),
    imGroup: parseImGroup(record['imGroup'] ?? record['im_group']),
    redmineUrl: readString(record, ['redmineUrl', 'redmine_url']),
    redmineIssueId: readId(record, ['redmineIssueId', 'redmine_issue_id']),
    asyncJobs: resolveSessionAsyncTasks(record),
  };
}

/** private → 个人会话，project → 协同会话 */
export function scopeToSessionTab(scope: string | undefined): 'recent' | 'task' | undefined {
  const value = (scope ?? '').trim().toLowerCase();
  if (value === 'private') return 'recent';
  if (value === 'project') return 'task';
  return undefined;
}

/**
 * platform_status 现在是会话级字段。超时提示挂在最后一轮 workflow 上。
 */
export function applySessionPlatformStatus(
  messages: Array<{ messageType?: string; workflowTimeline?: { platformStatus?: string } | null }>,
  platformStatus: string | undefined,
): void {
  const status = (platformStatus ?? '').trim();
  if (!status) return;
  for (let index = messages.length - 1; index >= 0; index--) {
    const timeline = messages[index].workflowTimeline;
    if (messages[index].messageType === 'workflow' && timeline) {
      timeline.platformStatus = status;
      return;
    }
  }
}

function parseImGroup(value: unknown): SessionImGroup | null {
  if (!value || typeof value !== 'object') return null;
  const record = value as Record<string, unknown>;
  const idRaw = record['imGroupId'] ?? record['im_group_id'];
  const imGroupId = typeof idRaw === 'number' && Number.isFinite(idRaw)
    ? String(idRaw)
    : typeof idRaw === 'string'
      ? idRaw.trim()
      : '';
  if (!imGroupId) return null;
  const groupName = record['groupName'] ?? record['group_name'];
  const status = record['status'];
  return {
    imGroupId: imGroupId,
    groupName: typeof groupName === 'string' ? groupName : '',
    status: typeof status === 'string' && status ? status : 'active',
  };
}

function readString(record: Record<string, unknown>, keys: string[]): string {
  for (const key of keys) {
    const value = record[key];
    if (typeof value === 'string') return value.trim();
  }
  return '';
}

function readId(record: Record<string, unknown>, keys: string[]): string {
  for (const key of keys) {
    const value = record[key];
    if (typeof value === 'number' && Number.isFinite(value)) return String(value);
    if (typeof value === 'string' && value.trim()) return value.trim();
  }
  return '';
}
