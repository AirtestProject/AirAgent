import { Component, Input, OnInit, OnDestroy, OnChanges, SimpleChanges, ViewChild, TemplateRef, inject } from '@angular/core';
import { Router } from '@angular/router';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService, NzModalRef } from 'ng-zorro-antd/modal';
import { KnowledgeReviewData } from '../../../../services/chat/agent-chat-state.service';
import { ResourcePreviewService } from '../../../../services/preview/resource-preview.service';
import { KnowledgeReviewItem, KnowledgeReviewPanelData } from '../../../../services/preview/knowledge-review.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { SessionStreamStore } from '../../../store/session-stream.store';
import { WorkflowStreamStore } from '../../../store/workflow-stream.store';

@Component({
  selector: 'app-knowledge-review-card',
  templateUrl: './knowledge-review-card.component.html',
  styleUrls: ['./knowledge-review-card.component.less'],
})
export class KnowledgeReviewCardComponent implements OnInit, OnDestroy, OnChanges {
  @Input() reviewData!: KnowledgeReviewData;
  @ViewChild('switchGroupTpl', { static: true }) switchGroupTpl!: TemplateRef<any>;

  formattedTime = '';
  triggerUser = '';
  triggerLabel = '';
  needSwitchGroup = false;
  targetGroupName = '';
  /** 当前用户是否有审核权限 */
  hasReviewPermission = true;
  /** 审核是否已过期 */
  isExpired = false;

  private confirmModalRef: NzModalRef | null = null;
  private destroy$ = new Subject<void>();
  private readonly sessionStreamStore = inject(SessionStreamStore);
  private readonly workflowStreamStore = inject(WorkflowStreamStore);

  private readonly timeFormatter = new Intl.DateTimeFormat('zh-CN', {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  });

  constructor(
    private message: NzMessageService,
    private modal: NzModalService,
    private previewService: ResourcePreviewService,
    private userRole: UserRoleService,
    private router: Router
  ) {}

  ngOnInit(): void {
    if (this.reviewData) {
      this.formattedTime = this.formatCreatedAt(this.reviewData.createdAt);
      this.triggerLabel = this.resolveTriggerLabel(this.reviewData.kbTrigger);
      this.triggerUser = this.reviewData.kbTrigger === 'manual'
        ? (this.reviewData.kbTriggerBy || this.resolveTriggerUser(this.reviewData.adminsSnapshot))
        : '';

      // 判断审核权限
      this.hasReviewPermission = this.checkReviewPermission();
      // 判断是否已过期
      this.isExpired = this.reviewData.active === false;
      // 判断是否需要切换组
      this.updateGroupState();
    }

    // 监听组切换，实时更新按钮状态
    this.userRole.selectTeamChange
      .pipe(takeUntil(this.destroy$))
      .subscribe(() => this.updateGroupState());
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['reviewData'] && this.reviewData) {
      this.isExpired = this.reviewData.active === false;
    }
  }

  onReviewClick(): void {
    // 需要切换组的情况 — 二次确认
    if (this.needSwitchGroup) {
      this.confirmModalRef = this.modal.create({
        nzContent: this.switchGroupTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      });
      return;
    }

    this.openReviewPanel();
  }

  /** 确认切换组 */
  confirmSwitchGroup(): void {
    this.confirmModalRef?.close();
    // 清除该 session 的 store 缓存，确保切组后会重新请求接口
    const sessionId = this.reviewData.sessionId;
    this.sessionStreamStore.clearSession(sessionId);
    this.workflowStreamStore.clearSession(sessionId);
    // 切换组
    this.userRole.changeSelectTeam(this.targetGroupName);
    setTimeout(() => {
      this.router.navigate(['/'], {
        queryParams: { session: sessionId },
      });
    }, 100);
  }

  closeConfirmModal(): void {
    this.confirmModalRef?.close();
  }

  private openReviewPanel(): void {
    if (!this.reviewData?.reviews || this.reviewData.reviews.length === 0) {
      this.message.info('暂无审核数据');
      return;
    }

    // 将原始 reviews 数据转换为面板所需格式
    const reviews: KnowledgeReviewItem[] = this.reviewData.reviews.map((r: any) => ({
      id: r.id,
      path: r.path ?? '',
      mode: r.mode ?? 'added',
      diff: r.diff ?? '',
      status: r.status ?? 'pending',
      decidedReason: r.decided_reason ?? r.decidedReason ?? '',
      submitted: !!r.submitted,
      reviewSessionId: r.review_session_id ?? r.reviewSessionId ?? '',
      adminsSnapshot: (r.admins_snapshot ?? r.adminsSnapshot ?? []).map((a: any) => ({
        email: a.email ?? '',
        username: a.username ?? '',
        lastName: a.last_name ?? a.lastName ?? '',
      })),
      createAt: r.create_at ?? r.createAt ?? '',
      updateAt: r.update_at ?? r.updateAt ?? '',
      group: r.group ?? 0,
      updateBy: r.update_by ?? r.updateBy ?? 0,
      updateByUsername: r.update_by_username ?? r.updateByUsername ?? '',
      directory: r.directory ?? 0,
    }));

    const panelData: KnowledgeReviewPanelData = {
      title: this.reviewData.title,
      sessionId: this.reviewData.sessionId,
      reviews,
      active: this.reviewData.active,
    };

    this.previewService.openKnowledgeReviewPreview(panelData);
  }

  private formatCreatedAt(ts: number): string {
    if (!ts) return '';
    const date = new Date(ts * 1000);
    return this.timeFormatter.format(date);
  }

  private resolveTriggerLabel(trigger?: string): string {
    if (trigger === 'manual') return '手动触发';
    if (trigger === 'celery') return '定时触发';
    return '';
  }

  private resolveTriggerUser(admins: { lastName?: string; username?: string }[]): string {
    if (!admins || admins.length === 0) return '';
    const first = admins[0];
    return first.lastName || first.username || '';
  }

  /** 检查当前用户是否有审核权限 */
  private checkReviewPermission(): boolean {
    const sharedUsernames = this.reviewData.sharedUsernames;
    if (!sharedUsernames || sharedUsernames.length === 0) {
      // 没有限制则允许
      return true;
    }
    const currentEmail = this.userRole.userInfo?.email ?? '';
    const currentPrefix = currentEmail.includes('@') ? currentEmail.split('@')[0] : currentEmail;
    return sharedUsernames.includes(currentPrefix);
  }

  /** 根据当前组更新切换组状态 */
  private updateGroupState(): void {
    if (!this.reviewData) return;
    const currentGroup = (this.userRole.getSelectTeam() || '').trim();
    const reviewGroup = (this.reviewData.groupName || '').trim();
    this.needSwitchGroup = !!(reviewGroup && reviewGroup !== currentGroup);
    this.targetGroupName = reviewGroup;
  }
}
