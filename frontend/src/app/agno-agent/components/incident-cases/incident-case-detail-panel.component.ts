import { Component, EventEmitter, Input, OnChanges, OnDestroy, Output, SimpleChanges } from '@angular/core';
import { Router } from '@angular/router';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import {
  IncidentCaseDetail,
  IncidentCaseType,
  caseTypeLabel,
  normalizeCaseType,
  incidentErrorMessage,
} from '@domain/incident-case/incident-case';
import { IncidentCaseService } from '../../../services/incident-case/incident-case.service';

@Component({
  selector: 'app-incident-case-detail-panel',
  templateUrl: './incident-case-detail-panel.component.html',
  styleUrls: ['./incident-case-detail-panel.component.less'],
})
export class IncidentCaseDetailPanelComponent implements OnChanges, OnDestroy {
  @Input() caseId = '';
  @Input() startEdit = false;
  @Output() closed = new EventEmitter<void>();
  @Output() deleteCase = new EventEmitter<{ id: string; title: string }>();
  @Output() saved = new EventEmitter<void>();

  loading = false;
  submitting = false;
  editing = false;
  loadError = '';
  detail: IncidentCaseDetail | null = null;
  caseTypeText = '';
  tagsText = '';
  aiDraftText = '';
  aiTruncated = false;
  aiDraftOpen = false;

  title = '';
  symptom = '';
  caseType: IncidentCaseType = 'bug';
  responsibility = '';
  rootCause = '';
  resolution = '';
  signalPage = '';
  apiPath = '';
  uiText = '';
  errorCode = '';
  playbookId = '';
  groupName = '';

  private destroy$ = new Subject<void>();
  private request$ = new Subject<void>();
  private pendingEdit = false;

  constructor(
    private incidentCases: IncidentCaseService,
    private router: Router,
    private message: NzMessageService,
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['startEdit']) {
      this.pendingEdit = !!this.startEdit;
      if (this.detail && this.pendingEdit && !this.editing) {
        this.beginEdit();
      }
    }
    if (changes['caseId']) {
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

  requestDelete(): void {
    const id = this.detail?.id || this.caseId;
    if (!id) return;
    this.deleteCase.emit({ id, title: this.detail?.title || this.title || '' });
  }

  openSession(sessionId: string): void {
    if (!sessionId) return;
    this.router.navigate(['/'], { queryParams: { session: sessionId } });
  }

  beginEdit(): void {
    if (!this.detail || this.submitting) return;
    this.fillForm(this.detail);
    this.editing = true;
    this.pendingEdit = false;
  }

  cancelEdit(): void {
    if (this.submitting) return;
    if (this.detail) this.fillForm(this.detail);
    this.editing = false;
  }

  saveEdit(): void {
    if (!this.detail || this.submitting) return;
    const symptom = this.symptom.trim();
    if (!symptom) {
      this.message.warning('请填写症状');
      return;
    }
    if (this.caseType !== 'bug' && this.caseType !== 'non_bug' && this.caseType !== 'consult') {
      this.message.warning('请选择类型');
      return;
    }
    this.submitting = true;
    this.incidentCases.updateCase(this.detail.id || this.caseId, {
      title: this.title.trim(),
      symptom,
      caseType: this.caseType,
      responsibility: this.responsibility.trim(),
      rootCause: this.rootCause.trim(),
      resolution: this.resolution.trim(),
      signals: {
        page: this.signalPage.trim(),
        apiPath: this.apiPath.trim(),
        uiText: this.uiText.trim(),
        errorCode: this.errorCode.trim(),
        tags: this.tagsText.split(/[,，]/).map((item) => item.trim()).filter((item) => !!item),
      },
      playbookId: this.playbookId.trim(),
      groupName: this.groupName.trim(),
    }).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (detail) => {
        this.submitting = false;
        this.applyDetail(detail);
        this.editing = false;
        this.message.success('案例已更新');
        this.saved.emit();
      },
      error: (err) => {
        this.submitting = false;
        this.message.error(incidentErrorMessage(err));
      },
    });
  }

  private load(): void {
    this.request$.next();
    this.detail = null;
    this.loadError = '';
    this.editing = false;
    this.aiDraftOpen = false;
    const caseId = (this.caseId || '').trim();
    if (!caseId) return;
    this.loading = true;
    this.incidentCases.getCase(caseId).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (detail) => {
        this.loading = false;
        this.applyDetail(detail);
        if (this.pendingEdit || this.startEdit) {
          this.beginEdit();
        }
      },
      error: (err) => {
        this.loading = false;
        this.loadError = incidentErrorMessage(err);
      },
    });
  }

  private applyDetail(detail: IncidentCaseDetail): void {
    this.detail = detail;
    this.caseTypeText = caseTypeLabel(detail.caseType);
    this.aiTruncated = detail.aiDraft?.['truncated'] === true;
    this.aiDraftText = detail.aiDraft ? JSON.stringify(detail.aiDraft, null, 2) : '';
    this.fillForm(detail);
  }

  private fillForm(detail: IncidentCaseDetail): void {
    this.title = detail.title;
    this.symptom = detail.symptom;
    this.caseType = normalizeCaseType(detail.caseType);
    this.responsibility = detail.responsibility;
    this.rootCause = detail.rootCause;
    this.resolution = detail.resolution;
    this.signalPage = detail.signals.page;
    this.apiPath = detail.signals.apiPath;
    this.uiText = detail.signals.uiText;
    this.errorCode = detail.signals.errorCode;
    this.tagsText = detail.signals.tags.join(', ');
    this.playbookId = detail.playbookId;
    this.groupName = detail.groupName;
  }
}
