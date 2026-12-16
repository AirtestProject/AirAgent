import { Injectable } from '@angular/core';
import { HttpErrorResponse } from '@angular/common/http';
import { Observable, throwError } from 'rxjs';
import { catchError, map, switchMap } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';
import {
  IncidentApiError,
  IncidentCaseDetail,
  IncidentCaseListItem,
  IncidentCaseType,
  IncidentDraftDetail,
  IncidentDraftListItem,
  IncidentDraftStatusFilter,
  IncidentSignals,
  IncidentSimilarCase,
  readCaseDetail,
  readCaseListItem,
  readCreatedCaseId,
  readDraftDetail,
  readDraftListItem,
  readSimilarCase,
} from '@domain/incident-case/incident-case';

export interface IncidentDraftQuery {
  status: IncidentDraftStatusFilter;
  limit: number;
  offset: number;
}

export interface IncidentCaseQuery {
  symptom: string;
  env: string;
  caseType: IncidentCaseType | 'all';
  limit: number;
  offset: number;
}

export interface IncidentListResult<T> {
  items: T[];
  total: number;
}

export interface CreateIncidentCasePayload {
  decision: 'bug_need_edit' | 'non_bug';
  title: string;
  symptom: string;
  caseType: IncidentCaseType;
  responsibility: string;
  rootCause: string;
  resolution: string;
  signals: IncidentSignals;
  playbookId: string;
  aiDraft: Record<string, unknown> | null;
  humanEdited: true;
  draftId: string;
  occurrence: {
    sessionId: string;
    filename: string;
    env: string;
    aiConclusion: string;
    evidenceRefs: Array<{ type: string; path: string; note: string }>;
    note: string;
  };
  operator: string;
}

export interface MergeIncidentCasePayload {
  caseId: string;
  occurrence: CreateIncidentCasePayload['occurrence'];
  mergeNote: string;
  aiDraft: Record<string, unknown> | null;
  draftId: string;
  operator: string;
}

export interface UpdateIncidentCasePayload {
  title: string;
  symptom: string;
  caseType: IncidentCaseType;
  responsibility: string;
  rootCause: string;
  resolution: string;
  signals: IncidentSignals;
  playbookId: string;
  groupName: string;
}

@Injectable({
  providedIn: 'root',
})
export class IncidentCaseService {
  private readonly draftsUrl = `${environment.serverHost}/api/incident/drafts`;
  private readonly casesUrl = `${environment.serverHost}/api/incident/cases`;

  constructor(private http: HttpClientService) {}

  listDrafts(query: IncidentDraftQuery): Observable<IncidentListResult<IncidentDraftListItem>> {
    const params: Record<string, string | number> = {
      limit: query.limit,
      offset: query.offset,
    };
    if (query.status !== 'all') params['status'] = query.status;
    return this.http.get(this.draftsUrl, params).pipe(
      map((res) => this.readList(res, readDraftListItem)),
      catchError((err) => this.asApiError(err)),
    );
  }

  getDraft(draftId: string): Observable<IncidentDraftDetail> {
    return this.http.get(`${this.draftsUrl}/${encodeURIComponent(draftId)}`).pipe(
      map((res) => readDraftDetail(this.unwrap(res))),
      catchError((err) => this.asApiError(err)),
    );
  }

  searchCases(query: IncidentCaseQuery): Observable<IncidentListResult<IncidentCaseListItem>> {
    return this.http.post(this.searchUrl(), this.caseQueryBody(query)).pipe(
      map((res) => this.readList(res, readCaseListItem)),
      catchError((err) => this.asApiError(err)),
    );
  }

  searchSimilar(query: {
    symptom: string;
    signals: IncidentSignals;
    env: string;
    limit: number;
  }): Observable<IncidentSimilarCase[]> {
    return this.http.post(this.searchUrl(), {
      symptom: query.symptom,
      signals: query.signals,
      env: query.env,
      caseType: 'all',
      limit: query.limit,
      excludeCaseIds: [],
    }).pipe(
      map((res) => this.readList(res, readSimilarCase).items.filter((item) => !!item.id)),
      catchError((err) => this.asApiError(err)),
    );
  }

  getCase(caseId: string): Observable<IncidentCaseDetail> {
    return this.http.get(`${this.casesUrl}/${encodeURIComponent(caseId)}`).pipe(
      map((res) => readCaseDetail(this.unwrap(res))),
      catchError((err) => this.asApiError(err)),
    );
  }

  createCase(payload: CreateIncidentCasePayload): Observable<string> {
    return this.http.post(this.casesUrl, payload).pipe(
      map((res) => readCreatedCaseId(this.unwrap(res))),
      catchError((err) => this.asApiError(err)),
    );
  }

  mergeCase(payload: MergeIncidentCasePayload): Observable<string> {
    const { caseId, ...body } = payload;
    return this.http.post(`${this.casesUrl}/${encodeURIComponent(caseId)}/merge`, body).pipe(
      map((res) => readCreatedCaseId(this.unwrap(res)) || caseId),
      catchError((err) => this.asApiError(err)),
    );
  }

  updateCase(caseId: string, payload: UpdateIncidentCasePayload): Observable<IncidentCaseDetail> {
    return this.http.patch(`${this.casesUrl}/${encodeURIComponent(caseId)}`, payload).pipe(
      map((res) => {
        this.unwrap(res);
        return caseId;
      }),
      switchMap((id) => this.getCase(id)),
      catchError((err) => this.asApiError(err)),
    );
  }

  deleteCase(caseId: string): Observable<void> {
    return this.http.delete(`${this.casesUrl}/${encodeURIComponent(caseId)}`).pipe(
      map((res) => {
        this.unwrap(res);
      }),
      catchError((err) => this.asApiError(err)),
    );
  }

  deleteDraft(draftId: string): Observable<void> {
    return this.http.delete(`${this.draftsUrl}/${encodeURIComponent(draftId)}`).pipe(
      map((res) => {
        this.unwrap(res);
      }),
      catchError((err) => this.asApiError(err)),
    );
  }

  skipDraft(draftId: string, reason: string, operator: string): Observable<void> {
    return this.http.post(`${this.draftsUrl}/${encodeURIComponent(draftId)}/skip`, { reason, operator }).pipe(
      map(() => undefined),
      catchError((err) => this.asApiError(err)),
    );
  }

  private searchUrl(): string {
    return `${this.casesUrl}/search`;
  }

  private caseQueryBody(query: IncidentCaseQuery): Record<string, unknown> {
    const body: Record<string, unknown> = {
      symptom: query.symptom,
      signals: {},
      caseType: query.caseType || 'all',
      limit: query.limit,
      offset: query.offset,
      excludeCaseIds: [],
    };
    if (query.env) body['env'] = query.env;
    return body;
  }

  private readList<T>(res: unknown, mapItem: (raw: unknown) => T): IncidentListResult<T> {
    const data = this.unwrap(res);
    const body = data != null && typeof data === 'object' ? (data as Record<string, unknown>) : {};
    const rawItems = body['items'] ?? body['results'] ?? body['cases'] ?? (Array.isArray(data) ? data : []);
    const items = Array.isArray(rawItems) ? rawItems.map(mapItem) : [];
    const totalRaw = Number(body['total'] ?? body['count']);
    return {
      items,
      total: Number.isFinite(totalRaw) ? totalRaw : items.length,
    };
  }

  private unwrap(res: unknown): unknown {
    const body = res != null && typeof res === 'object' ? (res as Record<string, unknown>) : null;
    if (!body || !('ok' in body)) return res;
    if (body['ok'] === false) {
      const error = body['error'] as { message?: string; code?: string } | null;
      throw new IncidentApiError(error?.message || '请求失败');
    }
    return 'data' in body ? body['data'] : res;
  }

  private asApiError(err: unknown): Observable<never> {
    if (err instanceof IncidentApiError) return throwError(() => err);
    const http = err as HttpErrorResponse;
    const payload = http?.error as { error?: { message?: string }; message?: string; msg?: string } | undefined;
    const message = payload?.error?.message || payload?.message || payload?.msg || '请求失败，请稍后重试';
    return throwError(() => new IncidentApiError(message, http?.status));
  }
}
