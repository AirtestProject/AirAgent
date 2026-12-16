import {
  Component,
  Input,
  Output,
  EventEmitter,
  ChangeDetectionStrategy,
  OnChanges,
  SimpleChanges,
} from '@angular/core';
import { TaskSession, StatusGroupPagination, TRIGGER_SOURCE_LABEL_MAP, normalizeStringArray } from '@domain/task-dashboard';

/** 头像（参与人 / Agent）展示项：仅文字首字母（无真实头像数据） */
interface AvatarItem {
  name: string;
  initial: string;
}

/** 已完成表格单行视图模型（预计算，避免模板热点方法） */
interface CompletedRowVM {
  id: number;
  session: TaskSession;
  title: string;
  /** 状态样式 key：completed / failed / canceled / default */
  statusCls: string;
  statusLabel: string;
  pipelineLabel: string;
  participants: AvatarItem[];
  participantsMore: number;
  participantsMoreText: string;
  agents: AvatarItem[];
  agentsMore: number;
  agentsMoreText: string;
  durationText: string;
  completedTimeText: string;
}

/** 头像组最多展示数量，超出折叠为 +N */
const MAX_AVATARS = 3;

/** 终态状态 → 标签 + 样式 key 映射（后端 status：completed / failed / canceled） */
const COMPLETED_STATUS_META: Record<string, { label: string; cls: string }> = {
  completed: { label: '已完成', cls: 'completed' },
  failed: { label: '失败', cls: 'failed' },
  canceled: { label: '已取消', cls: 'canceled' },
};

@Component({
  selector: 'app-task-completed-table',
  templateUrl: './task-completed-table.component.html',
  styleUrls: ['./task-completed-table.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TaskCompletedTableComponent implements OnChanges {
  /** 已完成分组会话列表（接口不变，复用 completed 分组数据） */
  @Input() sessions: TaskSession[] = [];
  /** 分组分页状态（驱动底部分页器） */
  @Input() pagination: StatusGroupPagination | null = null;
  /** 翻页加载态 */
  @Input() loading = false;
  /** 是否展示删除入口（仅管理员） */
  @Input() canDelete = false;

  /** 行点击 → 跳转会话详情 */
  @Output() rowClick = new EventEmitter<TaskSession>();
  /** 行删除（hover 入口） */
  @Output() deleteRow = new EventEmitter<TaskSession>();
  /** 分页页码变更 */
  @Output() pageChange = new EventEmitter<number>();
  /** 每页条数变更 */
  @Output() pageSizeChange = new EventEmitter<number>();

  /** 预计算的行视图模型 */
  rows: CompletedRowVM[] = [];

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['sessions']) {
      this.rows = (this.sessions || []).map((s) => this.toRowVM(s));
    }
  }

  private toRowVM(session: TaskSession): CompletedRowVM {
    const statusKey = String(session.status);
    const meta = COMPLETED_STATUS_META[statusKey] || { label: statusKey || '-', cls: 'default' };

    const personNames = this.collectParticipants(session);
    const personRest = personNames.slice(MAX_AVATARS);

    const agentNames = (session.lastActivity?.agents || []).map((a) => a.name).filter(Boolean);
    const agentRest = agentNames.slice(MAX_AVATARS);

    return {
      id: session.id,
      session,
      title: session.title || session.firstMessage || '-',
      statusCls: meta.cls,
      statusLabel: meta.label,
      pipelineLabel: this.pipelineLabelOf(session.triggerSource),
      participants: personNames.slice(0, MAX_AVATARS).map((n) => ({ name: n, initial: this.initialOf(n) })),
      participantsMore: personRest.length,
      participantsMoreText: personRest.join('、'),
      agents: agentNames.slice(0, MAX_AVATARS).map((n) => ({ name: n, initial: this.initialOf(n) })),
      agentsMore: agentRest.length,
      agentsMoreText: agentRest.join('、'),
      durationText: this.formatDuration(session.createdAt, session.endAt),
      completedTimeText: this.formatDateTime(session.endAt),
    };
  }

  /** 相关人：仅取 relatedPerson 字段 */
  private collectParticipants(session: TaskSession): string[] {
    return normalizeStringArray(session.relatedPerson).filter(Boolean);
  }

  /** 取名字首字符作为头像文字（无真实头像数据时降级） */
  private initialOf(name: string): string {
    const trimmed = (name || '').trim();
    return trimmed ? trimmed.charAt(0).toUpperCase() : '?';
  }

  /** 管线（发起方式）中文标签 */
  private pipelineLabelOf(source: string): string {
    return TRIGGER_SOURCE_LABEL_MAP[source] || source || '手动';
  }

  /** 耗时：endAt − createdAt → "Xh Ym" / "Xm Ys" / "Xs" */
  private formatDuration(start: string, end: string | null): string {
    if (!start || !end) return '-';
    const ms = new Date(end).getTime() - new Date(start).getTime();
    if (!isFinite(ms) || ms <= 0) return '0s';
    const totalSec = Math.floor(ms / 1000);
    const h = Math.floor(totalSec / 3600);
    const m = Math.floor((totalSec % 3600) / 60);
    const s = totalSec % 60;
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
  }

  /** 完成时间：YYYY-MM-DD HH:mm */
  private formatDateTime(dateStr: string | null): string {
    if (!dateStr) return '-';
    const d = new Date(dateStr);
    if (isNaN(d.getTime())) return '-';
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  onRowClick(row: CompletedRowVM): void {
    this.rowClick.emit(row.session);
  }

  onDelete(row: CompletedRowVM, event: MouseEvent): void {
    event.stopPropagation();
    this.deleteRow.emit(row.session);
  }

  onPageIndexChange(index: number): void {
    this.pageChange.emit(index);
  }

  onPageSizeChange(size: number): void {
    this.pageSizeChange.emit(size);
  }

  trackByRow(_: number, row: CompletedRowVM): number {
    return row.id;
  }
}
