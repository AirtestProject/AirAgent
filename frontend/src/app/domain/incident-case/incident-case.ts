export type IncidentDraftStatus = 'pending_review' | 'accepted' | 'merged' | 'skipped';
export type IncidentDraftStatusFilter = IncidentDraftStatus | 'all';
export type IncidentCaseType = 'bug' | 'non_bug' | 'consult';
export type IncidentUserMark = 'resolved' | 'unresolved_followup' | 'unresolved_escalate';

export interface IncidentSignals {
  page: string;
  apiPath: string;
  uiText: string;
  errorCode: string;
  tags: string[];
}

export interface IncidentEvidenceRef {
  type: string;
  path: string;
  note: string;
}

export interface IncidentDraftListItem {
  id: string;
  title: string;
  symptom: string;
  caseType: string;
  userMark: string;
  responsibility: string;
  sourceUser: string;
  sourceSessionId: string;
  env: string;
  playbookId: string;
  createdAt: string;
  notifiedAt: string;
  status: string;
  caseId: string;
  groupName: string;
}

export interface IncidentDraftDetail extends IncidentDraftListItem {
  rootCause: string;
  resolution: string;
  signals: IncidentSignals;
  aiDraft: Record<string, unknown> | null;
  aiConclusion: string;
  evidenceRefs: IncidentEvidenceRef[];
  filename: string;
  similarCaseIds: string[];
}

export interface IncidentCaseListItem {
  id: string;
  title: string;
  symptom: string;
  caseType: string;
  responsibility: string;
  occurrenceCount: number;
  lastSeenAt: string;
  playbookId: string;
  groupName: string;
  env: string;
  operator: string;
}

export interface IncidentCaseOccurrence {
  sessionId: string;
  filename: string;
  env: string;
  aiConclusion: string;
  note: string;
  createdAt: string;
}

export interface IncidentCaseDetail extends IncidentCaseListItem {
  rootCause: string;
  resolution: string;
  signals: IncidentSignals;
  aiDraft: Record<string, unknown> | null;
  occurrences: IncidentCaseOccurrence[];
}

export interface IncidentSimilarCase {
  id: string;
  title: string;
  symptom: string;
  score: string;
  occurrenceCount: number;
  lastSeenAt: string;
}

export const DRAFT_STATUS_OPTIONS: Array<{ key: IncidentDraftStatusFilter; label: string }> = [
  { key: 'pending_review', label: '待审' },
  { key: 'accepted', label: '已建案' },
  { key: 'merged', label: '已合并' },
  { key: 'skipped', label: '已跳过' },
  { key: 'all', label: '全部' },
];

const DRAFT_STATUS_LABEL: Record<string, string> = {
  pending_review: '待审',
  accepted: '已建案',
  merged: '已合并',
  skipped: '已跳过',
};

/**
 * @deprecated 案例库入口已改为系统管理员（isAdmin）可见。
 * 查看人账号由调用方读取配置（`getIncidentCaseViewerAccount()`）后传入 `expectedAccount`；
 * Domain 不直接依赖 @config（ADR-0003）。
 * `expectedAccount` 为空/纯空白时一律不放行，避免空账号与空 user.email/username 相等被误赋权。
 */
export function isIncidentCaseViewer(
  user: { email?: string; username?: string } | null | undefined,
  expectedAccount: string | null | undefined,
): boolean {
  if (!user) return false;
  const expected = String(expectedAccount ?? '').trim().toLowerCase();
  // 未配置查看人时一律不放行：否则空邮箱会与空 user.email/username 相等而被误赋权
  if (!expected) return false;
  const email = String(user.email ?? '').trim().toLowerCase();
  const username = String(user.username ?? '').trim().toLowerCase();
  return email === expected || username === expected;
}

export function draftStatusLabel(status: string): string {
  return DRAFT_STATUS_LABEL[status] || status || '—';
}

export function caseTypeLabel(caseType: string): string {
  if (caseType === 'bug') return '缺陷';
  if (caseType === 'non_bug') return '非缺陷';
  if (caseType === 'consult') return '咨询类型';
  return caseType || '—';
}

const USER_MARK_LABEL: Record<string, string> = {
  resolved: '已解决',
  unresolved_followup: '未解决（继续追问）',
  unresolved_escalate: '未解决（转人工处理）',
};

export function userMarkLabel(userMark: string): string {
  return USER_MARK_LABEL[userMark] || userMark || '—';
}

export function normalizeCaseType(value: string): IncidentCaseType {
  if (value === 'non_bug' || value === 'consult' || value === 'bug') return value;
  return 'bug';
}

export function formatIncidentTime(value: unknown): string {
  if (value == null || value === '') return '—';
  if (typeof value === 'number' && Number.isFinite(value)) {
    const ms = value < 1e12 ? value * 1000 : value;
    return formatDate(new Date(ms));
  }
  const date = new Date(String(value));
  if (Number.isNaN(date.getTime())) return String(value);
  return formatDate(date);
}

export function readSignals(raw: unknown): IncidentSignals {
  const source = asRecord(raw);
  const tagsRaw = source['tags'];
  const tags = Array.isArray(tagsRaw) ? tagsRaw.map((item) => String(item)).filter((item) => item.trim() !== '') : [];
  return {
    page: text(source['page']),
    apiPath: text(source['apiPath'] ?? source['api_path']),
    uiText: text(source['uiText'] ?? source['ui_text']),
    errorCode: text(source['errorCode'] ?? source['error_code']),
    tags,
  };
}

export function readEvidenceRefs(raw: unknown): IncidentEvidenceRef[] {
  if (!Array.isArray(raw)) return [];
  return raw.map((item) => {
    const row = asRecord(item);
    return {
      type: text(row['type']),
      path: text(row['path']),
      note: text(row['note']),
    };
  });
}

export function readDraftListItem(raw: unknown): IncidentDraftListItem {
  const row = asRecord(raw);
  return {
    id: text(row['id'] ?? row['draftId']),
    title: text(row['title']),
    symptom: text(row['symptom']),
    caseType: text(row['caseType'] ?? row['case_type']),
    userMark: text(row['userMark'] ?? row['user_mark']),
    responsibility: text(row['responsibility']),
    sourceUser: text(row['sourceUser']),
    sourceSessionId: text(row['sourceSessionId']),
    env: text(row['env']),
    playbookId: text(row['playbookId']),
    createdAt: formatIncidentTime(row['createdAt']),
    notifiedAt: formatIncidentTime(row['notifiedAt']),
    status: text(row['status']),
    caseId: text(row['caseId'] ?? row['targetCaseId'] ?? row['mergedCaseId']),
    groupName: text(row['groupName']),
  };
}

export function readDraftDetail(raw: unknown): IncidentDraftDetail {
  const row = asRecord(raw);
  const aiDraft = asRecordOrNull(row['aiDraft']);
  return {
    ...readDraftListItem(raw),
    rootCause: text(row['rootCause']),
    resolution: text(row['resolution']),
    signals: readSignals(row['signals']),
    aiDraft,
    aiConclusion: text(row['aiConclusion']),
    evidenceRefs: readEvidenceRefs(row['evidenceRefs']),
    filename: text(row['filename']),
    similarCaseIds: readIdList(row['similarCaseIds'] ?? aiDraft?.['similarCaseIds']),
  };
}

export function readCaseListItem(raw: unknown): IncidentCaseListItem {
  const row = asRecord(raw);
  const count = Number(row['occurrenceCount']);
  return {
    id: text(row['id'] ?? row['caseId']),
    title: text(row['title']),
    symptom: text(row['symptom']),
    caseType: text(row['caseType'] ?? row['case_type']),
    responsibility: text(row['responsibility']),
    occurrenceCount: Number.isFinite(count) ? count : 0,
    lastSeenAt: formatIncidentTime(row['lastSeenAt']),
    playbookId: text(row['playbookId']),
    groupName: text(row['groupName']),
    env: text(row['env']),
    operator: text(row['operator']),
  };
}

export function readCaseDetail(raw: unknown): IncidentCaseDetail {
  const row = asRecord(raw);
  const occurrencesRaw = row['occurrences'];
  const occurrences = Array.isArray(occurrencesRaw)
    ? occurrencesRaw.map((item) => {
        const occ = asRecord(item);
        return {
          sessionId: text(occ['sessionId']),
          filename: text(occ['filename']),
          env: text(occ['env']),
          aiConclusion: text(occ['aiConclusion']),
          note: text(occ['note']),
          createdAt: formatIncidentTime(occ['createdAt']),
        };
      })
    : [];
  return {
    ...readCaseListItem(raw),
    rootCause: text(row['rootCause']),
    resolution: text(row['resolution']),
    signals: readSignals(row['signals']),
    aiDraft: asRecordOrNull(row['aiDraft']),
    occurrences,
  };
}

export function readSimilarCase(raw: unknown): IncidentSimilarCase {
  const row = asRecord(raw);
  const count = Number(row['occurrenceCount']);
  const score = row['score'];
  return {
    id: text(row['id'] ?? row['caseId']),
    title: text(row['title']),
    symptom: text(row['symptom']),
    score: score == null || score === '' ? '' : String(score),
    occurrenceCount: Number.isFinite(count) ? count : 0,
    lastSeenAt: formatIncidentTime(row['lastSeenAt']),
  };
}

export function readCreatedCaseId(raw: unknown): string {
  const row = asRecord(raw);
  const direct = text(row['id'] ?? row['caseId']);
  if (direct) return direct;
  const nested = asRecord(row['case']);
  return text(nested['id'] ?? nested['caseId']);
}

export function incidentErrorMessage(err: unknown): string {
  if (err instanceof IncidentApiError) return err.message;
  if (err instanceof Error && err.message) return err.message;
  const http = err as { error?: { error?: { message?: string }; message?: string; msg?: string }; message?: string };
  return (
    http?.error?.error?.message
    || http?.error?.message
    || http?.error?.msg
    || http?.message
    || '请求失败，请稍后重试'
  );
}

export class IncidentApiError extends Error {
  constructor(message: string, readonly status?: number) {
    super(message);
    this.name = 'IncidentApiError';
  }
}

function formatDate(date: Date): string {
  if (Number.isNaN(date.getTime())) return '—';
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function text(value: unknown): string {
  if (value == null) return '';
  return String(value).trim();
}

function asRecord(value: unknown): Record<string, unknown> {
  return value != null && typeof value === 'object' ? (value as Record<string, unknown>) : {};
}

function asRecordOrNull(value: unknown): Record<string, unknown> | null {
  return value != null && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

function readIdList(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.map((item) => String(item).trim()).filter((item) => !!item);
}
