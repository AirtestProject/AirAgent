import { Injectable } from '@angular/core';
import { Observable, of } from 'rxjs';
import { map } from 'rxjs/operators';
import {
  DigitalWorker,
  DwWorkerGroup,
  DwWorkerGroupListResponse,
  DwWorkerGroupMember,
} from '@domain/digital-worker';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

const BASE_URL = `${environment.serverHost}/agent/expert-teams`;

/** 把数字员工列表项转成成员快照 */
export function toWorkerGroupMember(worker: DigitalWorker): DwWorkerGroupMember {
  return {
    id: worker.id,
    name: worker.name || '',
    displayName: worker.displayName || worker.name || '',
    avatar: worker.avatar || '',
    categoryName: worker.categoryName ?? null,
  };
}

export interface DwWorkerGroupPage {
  limit: number;
  offset: number;
}

/**
 * 数字员工组数据源：对接 /agent/expert-teams。
 * 头像与分类后端未返回，成员使用默认头像。
 */
@Injectable({ providedIn: 'root' })
export class DigitalWorkerGroupService {
  constructor(private http: HttpClientService) {}

  /** 获取项目组下的员工组（按 limit / offset 分页） */
  /** 获取项目组下的员工组（按 limit / offset 分页） */
  getGroups(groupName: string, page: DwWorkerGroupPage): Observable<DwWorkerGroupListResponse> {
    const gn = (groupName || '').trim();
    if (!gn) {
      return of<DwWorkerGroupListResponse>({ count: 0, next: null, previous: null, results: [] });
    }
    return this.http.get(BASE_URL, { groupName: gn, limit: page.limit, offset: page.offset });
  }

  /** 获取项目组下全部员工组（不带 limit / offset，接口直接返回数组） */
  getAllGroups(groupName: string): Observable<DwWorkerGroup[]> {
    const gn = (groupName || '').trim();
    if (!gn) {
      return of([] as DwWorkerGroup[]);
    }
    return this.http
      .get(BASE_URL, { groupName: gn })
      .pipe(map((res: any) => (Array.isArray(res) ? res : (res?.results ?? [])) as DwWorkerGroup[]));
  }

  /** 新建员工组 */
  createGroup(
    groupName: string,
    data: {
      title: string;
      description: string;
      /** 数字员工 name 列表，顺序即 sort_order */
      members: string[];
    },
  ): Observable<DwWorkerGroup> {
    return this.http.post(BASE_URL, { ...data, groupName }, { groupName });
  }

  /** 编辑员工组 */
  updateGroup(
    groupName: string,
    id: number,
    data: {
      title: string;
      description: string;
      /** 数字员工 name 列表，顺序即 sort_order */
      members: string[];
    },
  ): Observable<DwWorkerGroup> {
    return this.http.put(`${BASE_URL}/${id}`, data, { groupName });
  }

  /** 删除员工组 */
  deleteGroup(groupName: string, id: number): Observable<void> {
    return this.http.delete(`${BASE_URL}/${id}`, { groupName });
  }
}
