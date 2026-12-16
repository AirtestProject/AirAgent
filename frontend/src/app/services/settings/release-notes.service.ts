import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';

/** 单条更新日志记录（camelCase，由 HttpClientService 自动转换） */
export interface ReleaseNote {
  id: number;
  version: string;
  releaseDate: string;
  platform: string;
  /** HTML 富文本内容 */
  content: string;
  released: boolean;
  deleted: boolean;
  createdBy: string;
  updatedBy: string;
  createdAt: string;
  updatedAt: string;
}

/** 创建/更新请求体（字段均可选，PATCH 场景下只传需要改的字段） */
export interface ReleaseNotePayload {
  version?: string;
  releaseDate?: string;
  platform?: string;
  content?: string;
  released?: boolean;
}

@Injectable({ providedIn: 'root' })
export class ReleaseNotesService {
  private readonly baseUrl = `${environment.serverHost}/api/release-notes`;

  constructor(private http: HttpClientService) {}

  /** 获取列表（直接返回数组） */
  getList(): Observable<ReleaseNote[]> {
    return this.http.get(this.baseUrl);
  }

  /** 获取单条详情 */
  getOne(id: number): Observable<ReleaseNote> {
    return this.http.get(`${this.baseUrl}/${id}`);
  }

  /** 创建版本日志 */
  create(payload: ReleaseNotePayload): Observable<ReleaseNote> {
    return this.http.post(this.baseUrl, payload);
  }

  /** 局部更新（含发布 / 下架） */
  patch(id: number, payload: ReleaseNotePayload): Observable<ReleaseNote> {
    return this.http.patch(`${this.baseUrl}/${id}`, payload);
  }

  /** 软删除 */
  remove(id: number): Observable<void> {
    return this.http.delete(`${this.baseUrl}/${id}`);
  }
}
