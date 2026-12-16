import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';

/** 组配置 */
export interface GroupSetting {
  id: number;
  group: number;
  groupName: string;
  agentTimeout: number;
  taskTimeout: number;
  updatedBy: number | null;
  updatedAt: string | null;
}

@Injectable({ providedIn: 'root' })
export class GroupSettingService {
  private readonly baseUrl = `${environment.serverHost}/api/group-settings`;

  constructor(private http: HttpClientService) {}

  /** 拉取当前组配置 */
  get(groupName: string): Observable<GroupSetting[]> {
    return this.http.get(this.baseUrl, { groupName });
  }

  /** 更新组配置（增量） */
  update(id: number, data: Partial<Pick<GroupSetting, 'agentTimeout' | 'taskTimeout'>> & { groupName: string }): Observable<GroupSetting> {
    return this.http.patch(`${this.baseUrl}/${id}`, data);
  }

  /** 创建组配置 */
  create(data: { groupName: string } & Partial<Pick<GroupSetting, 'agentTimeout' | 'taskTimeout'>>): Observable<GroupSetting> {
    return this.http.post(this.baseUrl, data);
  }
}
