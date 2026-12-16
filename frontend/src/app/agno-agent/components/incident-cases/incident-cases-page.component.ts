import { Component, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import {
  DRAFT_STATUS_OPTIONS,
  IncidentCaseListItem,
  IncidentCaseType,
  IncidentDraftListItem,
  IncidentDraftStatusFilter,
  caseTypeLabel,
  draftStatusLabel,
  incidentErrorMessage,
  userMarkLabel,
} from '@domain/incident-case/incident-case';
import { IncidentCaseService } from '../../../services/incident-case/incident-case.service';
import { IncidentReviewDone } from './incident-case-review-panel.component';

interface DraftRow extends IncidentDraftListItem {
  displayTitle: string;
  caseTypeText: string;
  userMarkText: string;
  statusText: string;
}

interface CaseRow extends IncidentCaseListItem {
  displayTitle: string;
  caseTypeText: string;
  symptomText: string;
}

@Component({
  selector: 'app-incident-cases-page',
  templateUrl: './incident-cases-page.component.html',
  styleUrls: ['./incident-cases-page.component.less'],
})
export class IncidentCasesPageComponent implements OnInit, OnDestroy {
  readonly statusOptions = DRAFT_STATUS_OPTIONS;
  readonly pageSize = 20;
  @ViewChild('deleteConfirmTpl') deleteConfirmTpl?: TemplateRef<unknown>;

  section: 'drafts' | 'cases' = 'drafts';
  status: IncidentDraftStatusFilter = 'pending_review';
  symptom = '';
  env = '';
  caseType: IncidentCaseType | 'all' = 'all';

  loading = false;
  loadError = '';
  draftRows: DraftRow[] = [];
  caseRows: CaseRow[] = [];
  total = 0;
  pageIndex = 1;

  draftId = '';
  caseId = '';
  caseEdit = false;
  caseLink: { text: string; caseId: string } | null = null;
  deleteTarget: { id: string; title: string; kind: 'case' | 'draft' } | null = null;
  deleting = false;

  private destroy$ = new Subject<void>();
  private request$ = new Subject<void>();

  constructor(
    private incidentCases: IncidentCaseService,
    private route: ActivatedRoute,
    private router: Router,
    private modal: NzModalService,
    private message: NzMessageService,
  ) {}

  ngOnInit(): void {
    this.route.queryParamMap.pipe(takeUntil(this.destroy$)).subscribe((params) => {
      const section = params.get('section');
      this.section = section === 'cases' ? 'cases' : 'drafts';
      const status = params.get('status') as IncidentDraftStatusFilter | null;
      this.status = this.statusOptions.some((item) => item.key === status) ? status! : 'pending_review';
      this.draftId = params.get('draft') || '';
      this.caseId = params.get('case') || '';
      const page = Number(params.get('page'));
      this.pageIndex = Number.isFinite(page) && page > 0 ? page : 1;
      if (!this.draftId && !this.caseId) {
        this.load();
      }
    });
  }

  ngOnDestroy(): void {
    this.request$.next();
    this.request$.complete();
    this.destroy$.next();
    this.destroy$.complete();
  }

  selectSection(section: 'drafts' | 'cases'): void {
    this.caseLink = null;
    this.updateQuery({ section, draft: null, case: null, page: 1 });
  }

  selectStatus(status: IncidentDraftStatusFilter): void {
    this.updateQuery({ status, draft: null, page: 1 });
  }

  searchCases(): void {
    if (this.pageIndex !== 1) {
      this.updateQuery({ page: 1 });
      return;
    }
    this.load();
  }

  onPageChange(page: number): void {
    this.updateQuery({ page });
  }

  openDraft(row: DraftRow): void {
    this.updateQuery({ draft: row.id, case: null });
  }

  openDraftEdit(row: DraftRow, event: Event): void {
    event.stopPropagation();
    this.openDraft(row);
  }

  openCase(row: CaseRow): void {
    this.caseEdit = false;
    this.updateQuery({ case: row.id, draft: null });
  }

  openCaseEdit(row: CaseRow, event: Event): void {
    event.stopPropagation();
    this.caseEdit = true;
    this.updateQuery({ case: row.id, draft: null });
  }

  openSession(sessionId: string, event: Event): void {
    event.stopPropagation();
    if (!sessionId) return;
    this.router.navigate(['/'], { queryParams: { session: sessionId } });
  }

  closeDraft(): void {
    this.updateQuery({ draft: null });
  }

  closeCase(): void {
    this.caseEdit = false;
    this.updateQuery({ case: null });
  }

  onCaseSaved(): void {
    this.caseEdit = false;
  }

  askDelete(target: { id: string; title: string; kind?: 'case' | 'draft' }, event?: Event): void {
    event?.stopPropagation();
    if (this.deleting || !target.id || !this.deleteConfirmTpl) return;
    const next = { id: target.id, title: target.title, kind: target.kind === 'draft' ? 'draft' as const : 'case' as const };
    this.deleteTarget = next;
    const ref = this.modal.create({
      nzContent: this.deleteConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
    ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
      if (result === 'confirm') {
        if (next.kind === 'draft') this.deleteDraftRow(next);
        else this.deleteHistoricalCase(next);
      }
    });
  }

  onReviewDone(event: IncidentReviewDone): void {
    const text = event.action === 'merge' ? '合并完成' : event.action === 'skip' ? '已跳过' : '建案完成';
    this.caseLink = event.caseId ? { text, caseId: event.caseId } : null;
    this.updateQuery({ draft: null });
  }

  openLinkedCase(): void {
    if (!this.caseLink?.caseId) return;
    this.updateQuery({ section: 'cases', case: this.caseLink.caseId, draft: null });
    this.caseLink = null;
  }

  viewCase(caseId: string): void {
    if (!caseId) return;
    this.updateQuery({ section: 'cases', case: caseId, draft: null });
  }

  retry(): void {
    this.load();
  }

  private deleteHistoricalCase(target: { id: string; title: string }): void {
    this.deleting = true;
    this.incidentCases.deleteCase(target.id).pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.deleting = false;
        this.message.success('已删除案例');
        const stayOnDetail = this.caseId === target.id;
        const lastOnPage = this.caseRows.length <= 1 && this.pageIndex > 1;
        if (stayOnDetail || lastOnPage) {
          this.updateQuery({
            case: stayOnDetail ? null : this.caseId,
            page: lastOnPage ? this.pageIndex - 1 : this.pageIndex,
          });
          return;
        }
        this.load();
      },
      error: (err) => {
        this.deleting = false;
        this.message.error(incidentErrorMessage(err));
      },
    });
  }

  private deleteDraftRow(target: { id: string; title: string }): void {
    this.deleting = true;
    this.incidentCases.deleteDraft(target.id).pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.deleting = false;
        this.message.success('已删除草稿');
        const stayOnDetail = this.draftId === target.id;
        const lastOnPage = this.draftRows.length <= 1 && this.pageIndex > 1;
        if (stayOnDetail || lastOnPage) {
          this.updateQuery({
            draft: stayOnDetail ? null : this.draftId,
            page: lastOnPage ? this.pageIndex - 1 : this.pageIndex,
          });
          return;
        }
        this.load();
      },
      error: (err) => {
        this.deleting = false;
        this.message.error(incidentErrorMessage(err));
      },
    });
  }

  private load(): void {
    this.request$.next();
    this.loading = true;
    this.loadError = '';
    const offset = (this.pageIndex - 1) * this.pageSize;
    if (this.section === 'cases') {
      this.incidentCases.searchCases({
        symptom: this.symptom.trim(),
        env: this.env,
        caseType: this.caseType,
        limit: this.pageSize,
        offset,
      }).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
        next: (result) => {
          this.loading = false;
          this.total = result.total;
          this.caseRows = result.items.map((item) => ({
            ...item,
            displayTitle: item.title || '（无标题）',
            caseTypeText: caseTypeLabel(item.caseType),
            symptomText: item.symptom.length > 80 ? `${item.symptom.slice(0, 80)}…` : (item.symptom || '—'),
          }));
          this.draftRows = [];
        },
        error: (err) => this.failLoad(err),
      });
      return;
    }
    this.incidentCases.listDrafts({
      status: this.status,
      limit: this.pageSize,
      offset,
    }).pipe(takeUntil(this.request$), takeUntil(this.destroy$)).subscribe({
      next: (result) => {
        this.loading = false;
        this.total = result.total;
        this.draftRows = result.items.map((item) => ({
          ...item,
          displayTitle: item.title || item.symptom.slice(0, 40) || '（无标题）',
          caseTypeText: caseTypeLabel(item.caseType),
          userMarkText: userMarkLabel(item.userMark),
          statusText: draftStatusLabel(item.status),
        }));
        this.caseRows = [];
      },
      error: (err) => this.failLoad(err),
    });
  }

  private failLoad(err: unknown): void {
    this.loading = false;
    this.loadError = incidentErrorMessage(err);
    this.draftRows = [];
    this.caseRows = [];
    this.total = 0;
  }

  private updateQuery(patch: {
    section?: 'drafts' | 'cases';
    status?: IncidentDraftStatusFilter;
    draft?: string | null;
    case?: string | null;
    page?: number;
  }): void {
    const section = patch.section ?? this.section;
    const status = patch.status ?? this.status;
    const draft = patch.draft === undefined ? this.draftId : patch.draft;
    const caseId = patch.case === undefined ? this.caseId : patch.case;
    const page = patch.page ?? this.pageIndex;
    this.router.navigate([], {
      relativeTo: this.route,
      queryParams: {
        section: section === 'cases' ? 'cases' : null,
        status: status === 'pending_review' ? null : status,
        draft: draft || null,
        case: caseId || null,
        page: page > 1 ? page : null,
      },
    });
  }
}
