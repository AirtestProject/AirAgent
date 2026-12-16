import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  Inject,
  OnDestroy,
  Optional,
  TemplateRef,
  ViewChild,
} from '@angular/core';
import { HttpErrorResponse } from '@angular/common/http';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NZ_MODAL_DATA, NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { buildImRobotDetailBundleUrl, getImProductName, getImRobotEmailSuffix, openImClient } from '../../../../config/app.config.helpers';
import { ImOnboardingStatus, ImRobotDetail } from '@domain/digital-worker';
import { ImWorkerService } from '../../../../services/digital-worker/im-worker.service';

/** Im 单聊机器人会话类型 */
const IM_ROBOT_SSTP = 30;

export type ImBindInfoVariant = 'bound' | 'reviewing' | 'failed';

export interface ImBotBindInfoModalData {
  robot: ImRobotDetail;
  hintStatus?: string;
  /** 来自 digital-worker.bound_robot.fail_reason */
  failReason?: string;
}

interface BindInfoStepVm {
  label: string;
  state: 'done' | 'current' | 'pending' | 'error';
  icon: string;
}

interface ViewScopeChipVm {
  label: string;
  full: string;
  isRobot: boolean;
}

const ONBOARDING_STATUS_LABEL: Record<string, string> = {
  PENDING_SCAN: '等待扫码',
  CREATED: '已创建',
  PERMISSION_APPLYING: '待审核',
  CALLBACK_CONFIGURING: '待审核',
  CALLBACK_CONFIGURED: '待审核',
  PUBLISH_PENDING: '待审核',
  PUBLISHED: '已发布',
};

const REVIEWING_ONBOARD_STATUSES = new Set([
  'PERMISSION_APPLYING',
  'CALLBACK_CONFIGURING',
  'CALLBACK_CONFIGURED',
  'PUBLISH_PENDING',
]);

/**
 * Im 机器人绑定信息：已绑定 / 审核中 / 绑定失败。
 */
@Component({
  selector: 'app-im-bot-bind-info-modal',
  templateUrl: './im-bot-bind-info-modal.component.html',
  styleUrls: ['./im-bot-bind-info-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ImBotBindInfoModalComponent implements OnDestroy {
  @ViewChild('unbindTpl') unbindTpl!: TemplateRef<unknown>;

  readonly imName = getImProductName();

  variant: ImBindInfoVariant = 'bound';
  badgeLabel = '已绑定';
  nickname = '—';
  appId = '—';
  /** Im 开放平台机器人「可见范围」修改页，无 robotUid 时为空 */
  editScopeUrl = '';
  statusLabel = '—';
  bindTimeLabel = '—';
  binderName = '—';
  viewScopeChips: ViewScopeChipVm[] = [];
  submitTimeLabel = '—';
  reviewerName = '';
  reviewerLine = '待审核';
  failReasonLabel = '—';
  steps: BindInfoStepVm[] = [];
  unbinding = false;
  /** 已绑定机器人的 Im uid，用于「去聊天」跳转 */
  robotUid = '';

  private robotKey: number | string = '';
  private destroy$ = new Subject<void>();
  private unbindModalRef: NzModalRef | null = null;

  constructor(
    private modalRef: NzModalRef,
    private nestedModal: NzModalService,
    private cdr: ChangeDetectorRef,
    private message: NzMessageService,
    private imWorker: ImWorkerService,
    @Optional() @Inject(NZ_MODAL_DATA) data?: ImBotBindInfoModalData
  ) {
    if (data?.robot) {
      this.applyRobot(data.robot, data.hintStatus, data.failReason);
    }
  }

  ngOnDestroy(): void {
    this.unbindModalRef?.close();
    this.destroy$.next();
    this.destroy$.complete();
  }

  close(): void {
    this.modalRef.close();
  }

  requestRescan(): void {
    this.modalRef.close({ rescan: true });
  }

  openChat(): void {
    const uid = this.robotUid.trim();
    if (!uid) {
      this.message.warning('暂无机器人 ID，无法打开聊天');
      return;
    }
    openImClient(uid, IM_ROBOT_SSTP);
  }

  openUnbindConfirm(): void {
    if (!this.unbindTpl || this.unbinding) return;
    this.unbindModalRef = this.nestedModal.create({
      nzContent: this.unbindTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzZIndex: 1100,
    });
  }

  closeUnbindConfirm(): void {
    this.unbindModalRef?.close();
    this.unbindModalRef = null;
  }

  confirmUnbind(): void {
    if (!this.robotKey || this.unbinding) return;
    this.unbinding = true;
    this.cdr.markForCheck();
    this.imWorker
      .unbindRobot(this.robotKey)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          this.unbinding = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: () => {
          this.message.success(`已解绑 ${this.imName} 机器人`);
          this.closeUnbindConfirm();
          this.modalRef.close({ unbound: true });
        },
        error: (err) => {
          if (err instanceof HttpErrorResponse && err.status === 404) {
            this.message.error('机器人不存在');
            return;
          }
          this.message.error(ImWorkerService.extractErrorMessage(err));
        },
      });
  }

  private applyRobot(robot: ImRobotDetail, hintStatus?: string, failReason?: string): void {
    this.robotKey = robot.id || robot.robotUid || '';
    this.nickname = robot.nickname?.trim() || '—';
    this.robotUid = robot.robotUid?.trim() || '';
    this.appId = this.robotUid || '—';
    this.editScopeUrl = buildImRobotDetailBundleUrl(this.robotUid);

    const onboard = robot.latestOnboarding || robot.onboardingRecords?.[0];
    const status = (onboard?.status || robot.status || hintStatus || '').toUpperCase() as ImOnboardingStatus;
    this.variant = this.resolveVariant(status, hintStatus);
    this.badgeLabel =
      this.variant === 'failed' ? '绑定失败' : this.variant === 'reviewing' ? '审核中' : '已绑定';
    this.statusLabel = ONBOARDING_STATUS_LABEL[status] || status || '—';
    this.bindTimeLabel = this.formatDateTime(onboard?.publishedAt || robot.publishedAt);
    this.binderName = onboard?.initiatorName?.trim() || '—';
    this.viewScopeChips = this.buildViewScopeChips(robot.effectiveViewScope);
    this.submitTimeLabel = this.formatDateTime(onboard?.publishSubmittedAt || onboard?.createdAt);
    this.reviewerName = (onboard?.reviewerName || onboard?.approverName || '').trim();
    this.reviewerLine = this.reviewerName ? `待 ${this.reviewerName} 审核` : '待审核';
    this.failReasonLabel = (failReason || '').trim() || '—';
    this.steps = this.buildSteps(onboard?.scannedAt, onboard?.publishSubmittedAt, status, this.variant);
  }

  private buildViewScopeChips(scope: unknown): ViewScopeChipVm[] {
    if (!Array.isArray(scope)) return [];
    const seen = new Set<string>();
    const chips: ViewScopeChipVm[] = [];
    const robotSuffix = getImRobotEmailSuffix();
    for (const item of scope) {
      const full = String(item ?? '').trim();
      if (!full || seen.has(full)) continue;
      seen.add(full);
      const at = full.indexOf('@');
      chips.push({
        label: at > 0 ? full.slice(0, at) : full,
        full,
        isRobot: !!robotSuffix && full.toLowerCase().endsWith(robotSuffix),
      });
    }
    return chips;
  }

  private resolveVariant(status: string, hintStatus?: string): ImBindInfoVariant {
    const hint = (hintStatus || '').toUpperCase();
    if (status === 'FAILED' || hint === 'FAILED') return 'failed';
    if (status === 'PUBLISHED' || status === 'PUBLISH' || status === 'SUCCESS') return 'bound';
    if (
      status === 'ONLINE' ||
      status === 'BINDING' ||
      REVIEWING_ONBOARD_STATUSES.has(status) ||
      status === 'CREATED' ||
      status === 'PENDING_SCAN'
    ) {
      return 'reviewing';
    }
    if (hint === 'ONLINE' || hint === 'BINDING') return 'reviewing';
    if (hint === 'PUBLISHED' || hint === 'PUBLISH' || hint === 'SUCCESS') return 'bound';
    return 'bound';
  }

  private buildSteps(
    scannedAt: string | undefined,
    publishSubmittedAt: string | undefined,
    status: string,
    variant: ImBindInfoVariant
  ): BindInfoStepVm[] {
    if (variant === 'failed') {
      return [
        { label: `${this.imName} 扫码`, state: 'done', icon: 'ph-check' },
        { label: '填表提交', state: 'done', icon: 'ph-check' },
        { label: '待审核', state: 'done', icon: 'ph-check' },
        { label: '绑定失败', state: 'error', icon: 'ph-x' },
      ];
    }
    const published = status === 'PUBLISHED';
    const reviewing = REVIEWING_ONBOARD_STATUSES.has(status);
    const formDone = reviewing || published || !!publishSubmittedAt;
    const scanDone = !!scannedAt || formDone || published;
    return [
      { label: `${this.imName} 扫码`, state: scanDone ? 'done' : 'pending', icon: 'ph-check' },
      { label: '填表提交', state: formDone ? 'done' : scanDone ? 'current' : 'pending', icon: formDone ? 'ph-check' : 'ph-note-pencil' },
      {
        label: '待审核',
        state: published ? 'done' : reviewing || formDone ? 'current' : 'pending',
        icon: published ? 'ph-check' : 'ph-hourglass',
      },
      { label: '绑定完成', state: published ? 'done' : 'pending', icon: published ? 'ph-check' : 'ph-robot' },
    ];
  }

  private formatDateTime(iso: string | null | undefined): string {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '—';
    const p = (n: number) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
  }
}
