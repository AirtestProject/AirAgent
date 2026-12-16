/**
 * 会话关联的异步任务（来自 session-meta 的 async_jobs）。
 * 与某次 run 的时间线任务不同：它挂在 session 上，标题栏单独展示。
 */

export type SessionAsyncTaskStatus = 'registered' | 'pending' | 'running' | 'succeeded' | 'failed' | 'cancelled';

export interface SessionAsyncTask {
  id: string;
  /** 任务描述；没有描述时回退到数字员工名称 */
  name: string;
  status: SessionAsyncTaskStatus;
  /** 0–100。已完成强制为 100，其余来自 progress.percent */
  progress: number;
  /** progress.detail，没有则为空串 */
  progressDetail: string;
  /** result_content。已完成条目用它替代进度说明 */
  resultContent: string;
  /** 创建时间，unix 毫秒。缺失时为 null */
  createdAt: number | null;
}

/** 标题栏气泡用的展示模型，文案在映射时算好，模板不再拼状态文案 */
export interface SessionAsyncTaskView extends SessionAsyncTask {
  statusLabel: string;
  progressLabel: string;
  /** 创建时间，YYYY-MM-DD HH:mm。没有则为空串 */
  createdAtLabel: string;
  /** 进度行左侧：有 progress.detail 用它，没有则用 result_content；已完成且结果为空时显示「暂无结果描述」 */
  metaText: string;
}

/** 标题栏入口：角标只计未完成；全部完成时改计全部数量 */
export interface SessionAsyncTaskPanel {
  tasks: SessionAsyncTaskView[];
  totalCount: number;
  incompleteCount: number;
  allCompleted: boolean;
  badgeLabel: string;
  ariaLabel: string;
}
