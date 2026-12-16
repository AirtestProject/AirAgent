import { SessionAsyncTask, SessionAsyncTaskPanel, SessionAsyncTaskStatus, SessionAsyncTaskView } from './session-async-task.types';

const EMPTY_VIEWS: SessionAsyncTaskView[] = [];

const STATUS_LABEL: Record<SessionAsyncTaskStatus, string> = {
  registered: '已登记',
  pending: '等待中',
  running: '进行中',
  succeeded: '已完成',
  failed: '失败',
  cancelled: '已取消',
};

/** HTTP 响应经 camelCase；WS 推送保持 snake_case */
const TASK_LIST_KEYS = ['asyncJobs', 'async_jobs'] as const;

/**
 * 从 session-meta（或仍带 async_jobs 的响应）里取异步任务列表。
 * 字段不存在时返回 null；明确的空数组表示该会话没有异步任务。
 * 优先读响应根 / data，否则合并各条 run 上的同名字段。
 */
export function extractSessionAsyncTasks(runsData: unknown): SessionAsyncTask[] | null {
  const top = readTaskArray(runsData);
  if (top) return normalizeTasks(top);

  if (runsData && typeof runsData === 'object') {
    const record = runsData as Record<string, unknown>;
    const nested = readTaskArray(record['data']);
    if (nested) return normalizeTasks(nested);
  }

  const merged: unknown[] = [];
  let found = false;
  for (const run of listRuns(runsData)) {
    const fromRun = readTaskArray(run);
    if (fromRun) {
      found = true;
      merged.push(...fromRun);
    }
  }
  return found ? normalizeTasks(merged) : null;
}

export function resolveSessionAsyncTasks(runsData: unknown): SessionAsyncTask[] {
  return extractSessionAsyncTasks(runsData) ?? [];
}

/** 单条 async job（rundetail 元素或 WS AsyncJobRegistered / AsyncJobUpdated） */
export function parseSessionAsyncTask(raw: unknown): SessionAsyncTask | null {
  return normalizeTasks([raw])[0] ?? null;
}

export function upsertSessionAsyncTask(tasks: SessionAsyncTask[], incoming: SessionAsyncTask): SessionAsyncTask[] {
  const index = tasks.findIndex((task) => task.id === incoming.id);
  if (index < 0) return [incoming, ...tasks];
  const next = tasks.slice();
  next[index] = incoming;
  return next;
}

export function toSessionAsyncTaskViews(tasks: SessionAsyncTask[]): SessionAsyncTaskView[] {
  if (!tasks.length) return EMPTY_VIEWS;
  return tasks.map((task) => {
    const completed = task.status === 'succeeded';
    const progress = completed ? 100 : task.progress;
    return {
      ...task,
      progress,
      statusLabel: STATUS_LABEL[task.status],
      progressLabel: `${progress}%`,
      createdAtLabel: formatCreatedAt(task.createdAt),
      metaText: completed
        ? (task.resultContent || '暂无结果描述')
        : (task.progressDetail || task.resultContent),
    };
  });
}

const EMPTY_PANEL: SessionAsyncTaskPanel = {
  tasks: EMPTY_VIEWS,
  totalCount: 0,
  incompleteCount: 0,
  allCompleted: false,
  badgeLabel: '0',
  ariaLabel: '异步任务',
};

/** 已完成（succeeded）不计入角标；全部完成时角标改为关联任务总数 */
export function toSessionAsyncTaskPanel(tasks: SessionAsyncTask[]): SessionAsyncTaskPanel {
  const views = toSessionAsyncTaskViews(tasks);
  if (!views.length) return EMPTY_PANEL;
  const totalCount = views.length;
  const incompleteCount = views.reduce((count, task) => count + (task.status === 'succeeded' ? 0 : 1), 0);
  const allCompleted = incompleteCount === 0;
  const badgeCount = allCompleted ? totalCount : incompleteCount;
  const badgeLabel = badgeCount > 99 ? '99+' : String(badgeCount);
  return {
    tasks: views,
    totalCount,
    incompleteCount,
    allCompleted,
    badgeLabel,
    ariaLabel: allCompleted ? `异步任务，已全部完成，共 ${totalCount} 项` : `异步任务，${incompleteCount} 项未完成`,
  };
}

function readTaskArray(source: unknown): unknown[] | null {
  if (!source || typeof source !== 'object') return null;
  const record = source as Record<string, unknown>;
  for (const key of TASK_LIST_KEYS) {
    const value = record[key];
    if (Array.isArray(value)) return value;
  }
  return null;
}

function listRuns(runsData: unknown): unknown[] {
  if (Array.isArray(runsData)) return runsData;
  if (!runsData || typeof runsData !== 'object') return [];
  const record = runsData as Record<string, unknown>;
  if (Array.isArray(record['data'])) return record['data'];
  if (Array.isArray(record['runs'])) return record['runs'];
  const data = record['data'];
  if (data && typeof data === 'object') {
    const nested = data as Record<string, unknown>;
    if (Array.isArray(nested['runs'])) return nested['runs'];
  }
  return [];
}

function normalizeTasks(rawList: unknown[]): SessionAsyncTask[] {
  const tasks: SessionAsyncTask[] = [];
  const seenIds = new Set<string>();
  rawList.forEach((item, index) => {
    if (!item || typeof item !== 'object') return;
    const record = item as Record<string, unknown>;
    const description = readString(record, ['description', 'name', 'taskName', 'task_name', 'title']);
    const workerName = readString(record, ['workerName', 'worker_name']);
    const id = readString(record, ['jobId', 'job_id', 'id', 'taskId', 'task_id']) || `${description || workerName || 'task'}:${index}`;
    if (seenIds.has(id)) return;
    seenIds.add(id);
    const status = normalizeStatus(readString(record, ['status', 'taskStatus', 'task_status']));
    const progress = readProgress(record['progress'], status);
    tasks.push({
      id,
      name: description || workerName || '未命名任务',
      status,
      progress: status === 'succeeded' ? 100 : progress.percent,
      progressDetail: progress.detail,
      resultContent: readString(record, ['resultContent', 'result_content']),
      createdAt: readCreatedAt(record['createdAt'] ?? record['created_at']),
    });
  });
  return tasks;
}

function readString(record: Record<string, unknown>, keys: string[]): string {
  for (const key of keys) {
    const value = record[key];
    if (typeof value === 'string' && value.trim()) return value.trim();
    if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  }
  return '';
}

function readProgress(value: unknown, status: SessionAsyncTaskStatus): { percent: number; detail: string } {
  if (value && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    return {
      percent: normalizeProgress(record['percent'] ?? record['percentage']),
      detail: readString(record, ['detail']),
    };
  }
  if (value == null || value === '') {
    return { percent: status === 'succeeded' ? 100 : 0, detail: '' };
  }
  return { percent: normalizeProgress(value), detail: '' };
}

function normalizeStatus(raw: string): SessionAsyncTaskStatus {
  const status = raw.trim().toLowerCase();
  if (status === 'registered') return 'registered';
  if (status === 'running' || status === 'processing' || status === 'in_progress' || status === 'in-progress') {
    return 'running';
  }
  if (status === 'succeeded' || status === 'success' || status === 'completed' || status === 'done') {
    return 'succeeded';
  }
  if (status === 'failed' || status === 'failure' || status === 'error') return 'failed';
  if (status === 'cancelled' || status === 'canceled') return 'cancelled';
  return 'pending';
}

function readCreatedAt(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return toUnixMs(value);
  if (typeof value !== 'string') return null;
  const text = value.trim();
  if (!text) return null;
  if (/^\d+(\.\d+)?$/.test(text)) return toUnixMs(Number(text));
  const parsed = Date.parse(text);
  return Number.isFinite(parsed) ? parsed : null;
}

function toUnixMs(value: number): number | null {
  if (!Number.isFinite(value) || value <= 0) return null;
  return value > 1e12 ? Math.round(value) : Math.round(value * 1000);
}

function formatCreatedAt(value: number | null): string {
  if (value == null) return '';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '';
  const pad = (part: number) => String(part).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function normalizeProgress(value: unknown): number {
  const numeric = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : NaN;
  if (!Number.isFinite(numeric) || numeric < 0) return 0;
  return Math.max(0, Math.min(100, Math.round(numeric)));
}
