import { ChangeDetectionStrategy, ChangeDetectorRef, Component, Inject, OnDestroy, OnInit, Optional } from '@angular/core';
import { NZ_MODAL_DATA, NzModalRef } from 'ng-zorro-antd/modal';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';
import { MultiAgentService } from '../../../services/chat/multiAgentService';

/** 弹窗外部传入参数（通过 NzModalService.create 的 nzData） */
export interface UserFeedbackModalData {
  /** 按当前组筛选反馈列表 */
  groupName?: string;
}

interface UserFeedbackRowVM {
  id: number;
  username: string;
  content: string;
  feedbackType: string;
  groupName: string;
  sessionId: string;
  pageUrl: string;
  createdAtText: string;
}

/** 用户反馈列表弹窗（GET /agent/user-feedback，服务端分页） */
@Component({
  selector: 'app-user-feedback-modal',
  templateUrl: './user-feedback-modal.component.html',
  styleUrls: ['./user-feedback-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class UserFeedbackModalComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private readonly groupName: string;

  rows: UserFeedbackRowVM[] = [];
  total = 0;
  pageIndex = 1;
  pageSize = 20;
  loading = false;
  loadError = false;

  constructor(
    private modalRef: NzModalRef,
    private cdr: ChangeDetectorRef,
    private multiAgentService: MultiAgentService,
    @Optional() @Inject(NZ_MODAL_DATA) data?: UserFeedbackModalData
  ) {
    this.groupName = data?.groupName ?? '';
  }

  ngOnInit(): void {
    this.loadPage();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  onPageIndexChange(index: number): void {
    this.pageIndex = index;
    this.loadPage();
  }

  onPageSizeChange(size: number): void {
    this.pageSize = size;
    this.pageIndex = 1;
    this.loadPage();
  }

  retry(): void {
    this.loadPage();
  }

  close(): void {
    this.modalRef.close();
  }

  openPageUrl(row: UserFeedbackRowVM): void {
    if (!row.pageUrl) return;
    window.open(row.pageUrl, '_blank', 'noopener');
  }

  trackByRow = (_: number, row: UserFeedbackRowVM): number => row.id;

  private loadPage(): void {
    this.loading = true;
    this.loadError = false;
    const offset = (this.pageIndex - 1) * this.pageSize;
    this.multiAgentService
      .getUserFeedbackList({ groupName: this.groupName || undefined, limit: this.pageSize, offset })
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.loading = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (res) => {
          this.rows = (res?.results ?? []).map((item: any) => this.toRow(item));
          this.total = res?.count ?? 0;
        },
        error: () => {
          this.rows = [];
          this.total = 0;
          this.loadError = true;
        },
      });
  }

  private toRow(item: any): UserFeedbackRowVM {
    return {
      id: item.id,
      username: item.username || '-',
      content: item.content || '',
      feedbackType: item.feedbackType || '-',
      groupName: item.groupName || '-',
      sessionId: item.sessionId || '',
      pageUrl: item.pageUrl || '',
      createdAtText: this.formatDate(item.createdAt),
    };
  }

  private formatDate(v: string): string {
    if (!v) return '-';
    const d = new Date(v);
    if (isNaN(d.getTime())) return v;
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }
}
