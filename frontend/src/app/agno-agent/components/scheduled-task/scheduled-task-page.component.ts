import { Component, OnInit, OnDestroy, ChangeDetectorRef } from '@angular/core';
import { Subject, Subscription } from 'rxjs';
import { debounceTime, distinctUntilChanged, filter, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { UserRoleService } from '../../../services/core/userRole.service';
import { ScheduledTaskService, AutomatedTask, AutomatedTaskFilters, AutomatedTaskLog } from '../../../services/scheduled-task/scheduled-task.service';
import { DigitalWorkerService } from '../../../services/digital-worker/digital-worker.service';
import { GroupUser } from '@domain/digital-worker';

const PAGE_SIZE = 15;

type FrequencyFilterType = 'daily' | 'interval' | 'once';

interface FrequencyTypeOption {
  value: FrequencyFilterType;
  label: string;
}

/** 执行记录每页条数 */
const LOGS_PAGE_SIZE = 10;

/** 单个任务卡片的「执行记录」展开状态 */
interface TaskLogsState {
  expanded: boolean;
  loading: boolean;
  error: boolean;
  rows: AutomatedTaskLog[];
  total: number;
  pageIndex: number;
  /** 当前页首行的全局序号偏移（= (pageIndex - 1) * pageSize），序号列直接 offset + i + 1 */
  offset: number;
}

@Component({
  selector: 'app-scheduled-task-page',
  templateUrl: './scheduled-task-page.component.html',
  styleUrls: ['./scheduled-task-page.component.less'],
})
export class ScheduledTaskPageComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private filterTitle$ = new Subject<string>();

  tasks: AutomatedTask[] = [];
  loading = false;
  groupName = '_demo';

  /** 筛选条件 */
  filterTitle = '';
  filterDateRange: [Date, Date] | null = null;
  filterFrequencyType: FrequencyFilterType | null = null;
  filterCreatorUsername: string | null = null;
  dateRanges: Record<string, [Date, Date]> = {};

  groupUsers: GroupUser[] = [];
  loadingCreators = false;

  readonly frequencyTypeOptions: FrequencyTypeOption[] = [
    { value: 'daily', label: '按天' },
    { value: 'interval', label: '按间隔' },
    { value: 'once', label: '单次' },
  ];

  /** 分页 */
  total = 0;
  pageIndex = 1;
  readonly pageSize = PAGE_SIZE;

  formModalVisible = false;
  formModalTask: AutomatedTask | null = null;

  /** 卡片执行记录展开状态（key=任务 id）；模板直接读字段，避免热点方法 */
  logsState: Record<number, TaskLogsState> = {};
  private logsRequests = new Map<number, Subscription>();
  readonly logsPageSize = LOGS_PAGE_SIZE;

  constructor(
    private taskService: ScheduledTaskService,
    private digitalWorkerService: DigitalWorkerService,
    private userRole: UserRoleService,
    private message: NzMessageService,
    private modal: NzModalService,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    this.initDateRanges();
    this.groupName = this.userRole.getSelectTeam() || '_demo';

    this.filterTitle$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => this.onFilterChange());

    this.userRole.selectTeamChange
      .pipe(
        filter((name) => name !== undefined && name !== null),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName) => {
        this.groupName = groupName;
        this.pageIndex = 1;
        this.logsRequests.forEach(sub => sub.unsubscribe());
        this.logsRequests.clear();
        this.logsState = {};
        this.resetFilters();
        this.loadGroupUsers();
        this.loadTasks();
      });

    this.loadGroupUsers();
    this.loadTasks();
  }

  ngOnDestroy(): void {
    this.logsRequests.forEach(sub => sub.unsubscribe());
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 展开 / 收起执行记录；每次展开都回到第 1 页并重新拉取 */
  toggleLogs(task: AutomatedTask, event: Event): void {
    event.stopPropagation();
    const current = this.logsState[task.id];
    if (current?.expanded) {
      this.logsState = { ...this.logsState, [task.id]: { ...current, expanded: false } };
      return;
    }
    this.loadLogs(task.id, 1);
  }

  retryLoadLogs(task: AutomatedTask): void {
    this.loadLogs(task.id, this.logsState[task.id]?.pageIndex ?? 1);
  }

  onLogsPageChange(task: AutomatedTask, page: number): void {
    this.loadLogs(task.id, page);
  }

  private loadLogs(taskId: number, pageIndex: number): void {
    this.logsRequests.get(taskId)?.unsubscribe();
    const prev = this.logsState[taskId];
    const offset = (pageIndex - 1) * LOGS_PAGE_SIZE;
    // 翻页期间保留旧行与总数，避免表格闪空、分页器抖动
    this.logsState = {
      ...this.logsState,
      [taskId]: {
        expanded: true,
        loading: true,
        error: false,
        rows: prev?.rows ?? [],
        total: prev?.total ?? 0,
        pageIndex,
        offset: prev?.offset ?? 0,
      },
    };
    const sub = this.taskService
      .getLogs(taskId, this.groupName, LOGS_PAGE_SIZE, offset)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (resp) => {
          this.logsState = {
            ...this.logsState,
            [taskId]: {
              expanded: true,
              loading: false,
              error: false,
              rows: resp?.results ?? [],
              total: resp?.count ?? 0,
              pageIndex,
              offset,
            },
          };
          this.cdr.markForCheck();
        },
        error: () => {
          this.logsState = {
            ...this.logsState,
            [taskId]: { expanded: true, loading: false, error: true, rows: [], total: 0, pageIndex, offset },
          };
          this.cdr.markForCheck();
        },
      });
    this.logsRequests.set(taskId, sub);
  }

  /** 点击执行记录行：新标签页打开对应会话（走 ?session=，与项目内其它入口一致） */
  openLogSession(log: AutomatedTaskLog): void {
    if (!log.sessionId) return;
    window.open(`/?session=${encodeURIComponent(log.sessionId)}`, '_blank', 'noopener');
  }

  trackByLogId(_index: number, item: AutomatedTaskLog): number {
    return item.id;
  }

  loadTasks(): void {
    this.loading = true;
    const offset = (this.pageIndex - 1) * this.pageSize;
    this.taskService
      .getTasks(this.groupName, this.pageSize, offset, this.buildFilterParams())
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (resp) => {
          this.tasks = resp.results;
          this.total = resp.count;
          this.loading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.loading = false;
          this.cdr.markForCheck();
        },
      });
  }

  /** 标题搜索输入（防抖后触发 onFilterChange） */
  onFilterTitleChange(value: string): void {
    this.filterTitle = value;
    this.filterTitle$.next(value);
  }

  onFilterDateRangeChange(range: [Date, Date] | null): void {
    this.filterDateRange = range;
    this.onFilterChange();
  }

  /** 筛选变更 */
  onFilterChange(): void {
    this.pageIndex = 1;
    this.loadTasks();
  }

  private loadGroupUsers(): void {
    if (!this.groupName) return;

    this.loadingCreators = true;
    this.digitalWorkerService
      .getGroupUsers(this.groupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (users) => {
          this.groupUsers = users || [];
          this.loadingCreators = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.groupUsers = [];
          this.loadingCreators = false;
          this.cdr.markForCheck();
        },
      });
  }

  private resetFilters(): void {
    this.filterTitle = '';
    this.filterDateRange = null;
    this.filterFrequencyType = null;
    this.filterCreatorUsername = null;
  }

  private initDateRanges(): void {
    const startOfToday = new Date();
    startOfToday.setHours(0, 0, 0, 0);
    const endOfToday = new Date();
    endOfToday.setHours(23, 59, 59, 999);

    const days7Ago = new Date(startOfToday);
    days7Ago.setDate(days7Ago.getDate() - 6);

    const days30Ago = new Date(startOfToday);
    days30Ago.setDate(days30Ago.getDate() - 29);

    this.dateRanges = {
      今天: [startOfToday, endOfToday],
      近7天: [days7Ago, endOfToday],
      近30天: [days30Ago, endOfToday],
    };
  }

  private buildFilterParams(): AutomatedTaskFilters {
    const filters: AutomatedTaskFilters = {};
    const title = this.filterTitle.trim();
    if (title) {
      filters.name = title;
    }
    if (this.filterDateRange?.[0]) {
      filters.createdAfter = this.formatDateStart(this.filterDateRange[0]);
    }
    if (this.filterDateRange?.[1]) {
      filters.createdBefore = this.formatDateEnd(this.filterDateRange[1]);
    }
    if (this.filterFrequencyType) {
      filters.frequencyType = this.filterFrequencyType;
    }
    if (this.filterCreatorUsername) {
      filters.username = this.filterCreatorUsername;
    }
    return filters;
  }

  private formatDateStart(date: Date): string {
    const d = new Date(date);
    d.setHours(0, 0, 0, 0);
    return d.toISOString();
  }

  private formatDateEnd(date: Date): string {
    const d = new Date(date);
    d.setHours(23, 59, 59, 999);
    return d.toISOString();
  }

  onPageIndexChange(index: number): void {
    this.pageIndex = index;
    this.loadTasks();
  }

  onToggleEnabled(task: AutomatedTask, newValue: boolean): void {
    const req$ = newValue ? this.taskService.resumeTask(task.id, this.groupName) : this.taskService.pauseTask(task.id, this.groupName);
    req$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.message.success(newValue ? '已启用' : '已停用');
      },
      error: () => {
        task.isEnabled = !newValue;
        this.message.error('操作失败，请重试');
        this.cdr.markForCheck();
      },
    });
  }

  deleteTask(task: AutomatedTask, event: Event): void {
    event.stopPropagation();
    this.modal.confirm({
      nzTitle: '确认删除',
      nzContent: `确定要删除任务「${task.name}」吗？删除后不可恢复。`,
      nzOkText: '删除',
      nzOkDanger: true,
      nzCancelText: '取消',
      nzOnOk: () =>
        new Promise<void>((resolve, reject) => {
          this.taskService
            .deleteTask(task.id, this.groupName)
            .pipe(takeUntil(this.destroy$))
            .subscribe({
              next: () => {
                this.message.success('已删除');
                if (this.tasks.length === 1 && this.pageIndex > 1) {
                  this.pageIndex--;
                }
                this.loadTasks();
                resolve();
              },
              error: () => {
                this.message.error('删除失败，请重试');
                reject();
              },
            });
        }),
    });
  }

  openCreateModal(): void {
    this.formModalTask = null;
    this.formModalVisible = true;
  }

  openEditModal(task: AutomatedTask, event: Event): void {
    event.stopPropagation();
    this.formModalTask = task;
    this.formModalVisible = true;
  }

  onFormSaved(): void {
    this.formModalVisible = false;
    this.loadTasks();
  }

  readonly frequencyIconMap: Record<string, string> = {
    daily: 'ph-clock',
    weekly: 'ph-calendar-check',
    monthly: 'ph-calendar-dots',
    interval: 'ph-timer',
  };

  trackByTaskId(_index: number, item: AutomatedTask): number {
    return item.id;
  }

  trackByGroupUserId(_index: number, item: GroupUser): number {
    return item.id;
  }
}
