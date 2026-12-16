import { Injectable } from '@angular/core';
import { environment } from '../../../environments/environment';
import {HttpClientService} from '../core/httpClient.service';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';

const skillListUrl = `${environment.serverHost}/api/skills`;
const collectionListUrl = `${environment.serverHost}/api/collections`;
const enabledSkillsUrl = `${environment.serverHost}/agent/skills-enabled`;
const enabledDocsetsUrl = `${environment.serverHost}/agent/docsets-enabled`;
const sessionSkillsUrl = `${environment.serverHost}/agent/chat-session/skills`;
const sessionBmDocsetsUrl = `${environment.serverHost}/agent/chat-session/bm_docsets`;
const kbDocsetsUrl = `${environment.serverHost}/api/bm/docsets`;

export interface EnabledSkill {
  id?: number;
  group?: number;
  skillId: string;
  skillName?: string;
  displayName?: string;
  defaultMount?: boolean;
  createdBy?: number;
  createdAt?: string;
}

export interface SessionSkill {
  url?: string;
  version?: string;
  skillId: string;
  skillName?: string;
}

export interface EnabledDocset {
  id?: number;
  group?: number;
  docsetId: string;
  name?: string;
  description?: string;
  env?: string;
  hierarchicalLabels?: string[];
  defaultMount?: boolean;
  createdBy?: number;
  createdAt?: string;
}

export interface KbDocset {
  env?: string;
  name: string;
  /** 默认挂载 / 手动调用 Tab 列表返回的知识库 ID */
  id?: string | number;
  docset_id?: string;
  /** 全部 / 未启用 Tab 列表返回的知识库 ID */
  code?: string;
  description?: string;
  hierarchical_labels?: string[];
  docsetId?: string;
  hierarchicalLabels?: string[];
  icon?: string;
  icon_url?: string;
  logo?: string;
  enabled?: boolean;
  defaultMount?: boolean;
  docsetEnabledId?: number | null;
}

export interface KbDocsetListParams {
  group_name: string;
  env?: 'office' | 'idc';
  search?: string;
  limit?: number;
  offset?: number;
  enabled?: boolean;
  default_mount?: boolean;
}

export interface SkillListParams {
  search?: string;
  category?: string;
  limit?: number;
  offset?: number;
  sort?: string;
  order?: 'asc' | 'desc';
  group_name?: string;
  default_mount?: boolean;
  enabled?: boolean;
}

export interface CollectionListParams {
  search?: string;
  limit?: number;
  offset?: number;
  sort?: string;
  order?: 'asc' | 'desc';
}

@Injectable({
  providedIn: 'root'
})
export class AgentSkillsService {
  constructor(private http: HttpClientService) {}

  getSkillList(params?: SkillListParams): Observable<{ total?: number; count?: number; items: any[] }> {
    const q = this.buildQueryParams(params);
    return this.http.get(skillListUrl, q);
  }

  getCollectionList(params?: CollectionListParams): Observable<{ total?: number; count?: number; items: any[] }> {
    const q = this.buildQueryParams(params);
    return this.http.get(collectionListUrl, q);
  }

  getCollectionDetail(collectionId: string): Observable<any> {
    return this.http.get(`${collectionListUrl}/${collectionId}`);
  }

  getCollectionSkills(collectionId: string, params?: { limit?: number; offset?: number }): Observable<{ total?: number; count?: number; items: any[] }> {
    const q = this.buildQueryParams(params);
    return this.http.get(`${collectionListUrl}/${collectionId}/skills`, q);
  }

  private buildQueryParams(obj: object | null | undefined): object {
    if (!obj || typeof obj !== 'object') return {};
    return Object.fromEntries(
      Object.entries(obj).filter(([, v]) => v !== undefined && v !== null && v !== '')
    );
  }

  getSkillDetail(skillId: string): Observable<any> {
    return this.http.getRaw(`${skillListUrl}/${skillId}`).pipe(
      map((res) => this.camelCaseResponsePreserveResourceKeys(res))
    );
  }

  getSkillDownloadUrl(skillId: string): string {
    return `${environment.serverHost}/skills/${skillId}/download`;
  }

  getSkillDownload(skillId: string): Observable<Blob> {
    return this.http.getBlob(`${skillListUrl}/${skillId}/download`);
  }

  getCollectionDownload(collectionId: string): Observable<Blob> {
    return this.http.getBlob(`${collectionListUrl}/${collectionId}/download`);
  }

  getEnabledSkills(params: { groupName: string; search?: string }): Observable<EnabledSkill[]> {
    return this.http.get(enabledSkillsUrl, this.buildQueryParams(params));
  }

  enableSkill(body: {
    skillId: string;
    skillName: string;
    displayName: string;
    groupName: string;
    description?: string;
    currentVersion?: string;
    category?: string;
  }): Observable<any> {
    return this.http.post(enabledSkillsUrl, body);
  }

  disableSkills(body: { groupName: string; skillIds: string[] }): Observable<unknown> {
    return this.http.post(`${enabledSkillsUrl}/disable`, body);
  }

  updateSkillEnabledMount(skillEnabledId: number, body: { defaultMount: boolean; groupName: string }): Observable<any> {
    return this.http.patch(`${enabledSkillsUrl}/${skillEnabledId}`, body);
  }

  getEnabledDocsets(params: {
    groupName: string;
    search?: string;
    enabled?: boolean;
    defaultMount?: boolean;
  }): Observable<EnabledDocset[]> {
    return this.http.get(enabledDocsetsUrl, this.buildQueryParams(params));
  }

  enableDocset(body: {
    docsetId: string;
    name: string;
    groupName: string;
    description?: string;
    hierarchicalLabels?: string[];
    env?: string;
    defaultMount?: boolean;
  }): Observable<any> {
    return this.http.post(enabledDocsetsUrl, body);
  }

  disableDocsets(body: { groupName: string; docsetIds: string[] }): Observable<unknown> {
    return this.http.post(`${enabledDocsetsUrl}/disable`, body);
  }

  updateDocsetEnabledMount(docsetEnabledId: number, body: { defaultMount: boolean; groupName: string }): Observable<any> {
    return this.http.patch(`${enabledDocsetsUrl}/${docsetEnabledId}`, body);
  }

  getSessionSkills(sessionId: string): Observable<SessionSkill[]> {
    return this.http.get(sessionSkillsUrl, { sessionId });
  }

  getSessionBmDocsets(sessionId: string): Observable<KbDocset[]> {
    return this.http.get(sessionBmDocsetsUrl, { sessionId });
  }

  getKbDocsets(params: KbDocsetListParams): Observable<{ total?: number; count?: number; items?: KbDocset[] } | KbDocset[]> {
    return this.http.get(kbDocsetsUrl, this.buildQueryParams(params));
  }

  private camelCaseResponsePreserveResourceKeys(data: any, keepKeys = false): any {
    if (Array.isArray(data)) {
      return data.map(item => this.camelCaseResponsePreserveResourceKeys(item, keepKeys));
    }

    if (!data || typeof data !== 'object') {
      return data;
    }

    const result: any = {};
    Object.entries(data).forEach(([key, value]) => {
      const convertedKey = keepKeys ? key : this.http.transFormat(key, 'camelCase');
      const shouldKeepChildrenKeys = !keepKeys && convertedKey === 'resources';
      result[convertedKey] = this.camelCaseResponsePreserveResourceKeys(value, keepKeys || shouldKeepChildrenKeys);
    });

    return result;
  }
}
