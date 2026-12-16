import { Component, EventEmitter, Input, OnChanges, OnDestroy, Output, SimpleChanges, TemplateRef, ViewChild } from '@angular/core';
import { Router } from '@angular/router';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import {
  IncidentApiError,
  IncidentCaseType,
  IncidentDraftDetail,
  IncidentSimilarCase,
  caseTypeLabel,
  draftStatusLabel,
  incidentErrorMessage,
  normalizeCaseType,
} from '@domain/incident-case/incident-case';
import { IncidentCaseService } from '../../../services/incident-case/incident-case.service';
import { UserRoleService } from '../../../services/core/userRole.service';

export interface IncidentReviewDone {
  action: 'create' | 'merge' | 'skip';
  caseId: string;
}

@Component({
  selector: 'app-incident-case-review-panel',
  templateUrl: './incident-case-review-panel.component.html',
  styleUrls: ['./incident-case-review-panel.component.less'],
})
export class IncidentCaseReviewPanelComponent implements OnChanges, OnDestroy {
  @Input() draftId = '';
  @Output() closed = new EventEmitter<void>();
  @Output() completed = new EventEmitter<IncidentReviewDone>();
  @Output() viewCase = new EventEmitter<string>();
  @ViewChild('mergeConfirmTpl') mergeConfirmTpl?: TemplateRef<unknown>;
  @ViewChild('skipConfirmTpl') skipConfirmTpl?: TemplateRef<unknown>;

  loading = false;
  submitting = false;
  similarLoading = false;
  loadError = '';
  draft: IncidentDraftDetail | null = null;
  similar: IncidentSimilarCase[] = [];
  readonly = true;
  skipReason = '';
  mergeTarget: IncidentSimilarCase | null = null;
  statusLabel = '';
  caseTypeText = '';
  aiDraftText = '';
  aiTruncated = false;
  aiDraftOpen = false;
  conclusionOpen = false;

  title = '';
  symptom = '';
  caseType: IncidentCaseType = 'bug';
  responsibility = '';
  rootCause = '';
  resolution = '';
  playbookId = '';
  signalPage = '';
  apiPath = '';
  uiText = '';
  errorCode = '';
  tagsText = '';
  note = '';

  private destroy$ = new Subject<void>();
  private request$ = new Subject<void>();

  constructor(
    private incidentCases: IncidentCaseService,
    private userRole: UserRoleService,
    private message: NzMessageService,
    private modal: NzModalService,
    private router: Router,
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['draftId']) {
      this.load();
    }
  }

  ngOnDestroy(): void {
    this.request$.next();
    this.request$.complete();
    this.destroy$.next();
    this.destroy$.complete();
  }

  close(): void {
    this.closed.emit();
  }

  openSession(): void {
    const sessionId = this.draft?.sourceSessionId;
    if (!sessionId) return;
    this.router.navigate(['/'], { queryParams: { session: sessionId } });
  }

  refreshSimilar(): void {
    this.loadSimilar();
  }

  createCase(decision: 'bug_need_edit' | 'non_bug'): void {
    if (this.readonly || this.submitting || !this.draft) return;
    const symptom = this.symptom.trim();
    if (!symptom) {
      this.message.warning('请填写症状');
      return;
    }
    if (this.title.trim().length > 200) {
      this.message.warning('标题不能超过 200 字');
      return;
    }
    if (symptom.length > 4000) {
      this.message.warning('症状不能超过 4000 字');
      return;
    }
    const caseType: IncidentCaseType = decision === 'non_bug' ? 'non_bug' : 'bug';
    this.submitting = true;
    this.incidentCases.createCase({
      decision,
      title: this.title.trim(),
      symptom,
      caseType,
      responsibility: this.responsibility.trim(),
      rootCause: this.rootCause.trim(),
      resolution: this.resolution.trim(),
      signals: this.currentSignals(),
      playbookId: this.playbookId.trim(),
      aiDraft: this.draft.aiDraft,
      humanEdited: true,
      draftId: this.draft.id,
      occurrence: this.currentOccurrence(),
      operator: this.operator(),
    }).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (caseId) => {
        this.submitting = false;
        this.message.success(decision === 'non_bug' ? '已确认为非缺陷并建案' : '已确认为缺陷并建案');
        this.completed.emit({ action: 'create', caseId });
      },
      error: (err) => this.failSubmit(err),
    });
  }

  askMerge(item: IncidentSimilarCase): void {
    if (this.readonly || this.submitting || !this.mergeConfirmTpl) return;
    this.mergeTarget = item;
    const ref = this.modal.create({
      nzContent: this.mergeConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
      if (result === 'confirm') {
        this.mergeInto(item);
      }
    });
  }

  askSkip(): void {
    if (this.readonly || this.submitting || !this.skipConfirmTpl) return;
    this.skipReason = '';
    const ref = this.modal.create({
      nzContent: this.skipConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
      if (result === 'confirm') {
        this.confirmSkip();
      }
    });
  }

  private confirmSkip(): void {
    if (this.readonly || this.submitting || !this.draft) return;
    const reason = this.skipReason.trim();
    this.submitting = true;
    this.incidentCases.skipDraft(this.draft.id, reason, this.operator()).pipe(
      takeUntil(this.request$),
      takeUntil(this.destroy$),
    ).subscribe({
      next: () => {
        this.submitting = false;
        this.message.success('已标记为暂不处理');
        this.completed.emit({ action: 'skip', caseId: '' });
      },
      error: (err) => this.failSubmit(err),
    });
  }

  private mergeInto(item: IncidentSimilarCase): void {
    if (!this.draft) return;
    this.submitting = true;
    this.incidentCases.mergeCase({
      caseId: item.id,
      occurrence: this.currentOccurrence(),
      mergeNote: this.note.trim(),
      aiDraft: this.draft.aiDraft,
      draftId: this.draft.id,
      operator: this.operator(),
    }).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (caseId) => {
        this.submitting = false;
        this.message.success('已合并到已有案例');
        this.completed.emit({ action: 'merge', caseId: caseId || item.id });
      },
      error: (err) => this.failSubmit(err),
    });
  }

  private load(): void {
    this.request$.next();
    this.draft = null;
    this.similar = [];
    this.loadError = '';
    this.skipReason = '';
    this.aiDraftOpen = false;
    this.conclusionOpen = false;
    const draftId = (this.draftId || '').trim();
    if (!draftId) return;
    this.loading = true;
    this.incidentCases.getDraft(draftId).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (draft) => {
        this.loading = false;
        this.applyDraft(draft);
        if (draft.status === 'pending_review') {
          this.loadSimilar();
        }
      },
      error: (err) => {
        this.loading = false;
        this.loadError = incidentErrorMessage(err);
      },
    });
  }

  private applyDraft(draft: IncidentDraftDetail): void {
    this.draft = draft;
    this.readonly = draft.status !== 'pending_review';
    this.statusLabel = draftStatusLabel(draft.status);
    this.caseTypeText = caseTypeLabel(draft.caseType);
    this.title = draft.title;
    this.symptom = draft.symptom;
    this.caseType = normalizeCaseType(draft.caseType);
    this.responsibility = draft.responsibility;
    this.rootCause = draft.rootCause;
    this.resolution = draft.resolution;
    this.playbookId = draft.playbookId;
    this.signalPage = draft.signals.page;
    this.apiPath = draft.signals.apiPath;
    this.uiText = draft.signals.uiText;
    this.errorCode = draft.signals.errorCode;
    this.tagsText = draft.signals.tags.join(', ');
    this.note = '';
    this.aiTruncated = draft.aiDraft?.['truncated'] === true;
    this.aiDraftText = draft.aiDraft ? JSON.stringify(draft.aiDraft, null, 2) : '';
  }

  private loadSimilar(): void {
    if (!this.draft) return;
    this.similarLoading = true;
    this.incidentCases.searchSimilar({
      symptom: this.symptom.trim() || this.draft.symptom,
      signals: this.currentSignals(),
      env: this.draft.env,
      limit: 5,
    }).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (items) => {
        this.similarLoading = false;
        this.similar = items;
      },
      error: () => {
        this.similarLoading = false;
        this.similar = [];
      },
    });
  }

  private currentSignals() {
    return {
      page: this.signalPage.trim(),
      apiPath: this.apiPath.trim(),
      uiText: this.uiText.trim(),
      errorCode: this.errorCode.trim(),
      tags: this.tagsText.split(/[,，]/).map((item) => item.trim()).filter((item) => !!item),
    };
  }

  private currentOccurrence() {
    return {
      sessionId: this.draft?.sourceSessionId || '',
      filename: this.draft?.filename || '',
      env: this.draft?.env || '',
      aiConclusion: this.draft?.aiConclusion || '',
      evidenceRefs: this.draft?.evidenceRefs || [],
      note: this.note.trim(),
    };
  }

  private operator(): string {
    const info = this.userRole.userInfo as { email?: string; username?: string } | undefined;
    return (info?.email || info?.username || '').trim();
  }

  private failSubmit(err: unknown): void {
    this.submitting = false;
    this.message.error(incidentErrorMessage(err));
    if (err instanceof IncidentApiError && (err.status === 400 || err.status === 409)) {
      this.load();
    }
  }
}
