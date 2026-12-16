import { Injectable } from '@angular/core';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';
import { Observable } from 'rxjs';

const hitlConfigBaseUrl = `${environment.serverHost}/agent/hitl-timeout-config`;

export interface HitlMatchUser {
  username: string;
  lastName: string;
}

export interface HitlConfigItem {
  id: number;
  groupName: string;
  title: string;
  enabled: boolean;
  timeoutHours: number;
  matchOptionValues: string[];
  defaultOptionValues: string[];
  matchInputDefaults: Record<string, string>;
  matchUsers?: HitlMatchUser[];
}

@Injectable({
  providedIn: 'root',
})
export class HitlConfigService {
  constructor(private http: HttpClientService) {}

  getConfigs(groupName: string, offset = 0, limit = 10): Observable<HitlConfigItem[]> {
    return this.http.get(hitlConfigBaseUrl, { groupName, offset, limit });
  }

  createConfig(body: {
    groupName: string;
    title: string;
    enabled: boolean;
    timeoutHours: number;
    matchOptionValues: string[];
    defaultOptionValues: string[];
    matchInputDefaults: Record<string, string>;
    matchUsers: HitlMatchUser[];
  }): Observable<any> {
    return this.http.post(hitlConfigBaseUrl, body);
  }

  updateConfig(
    id: number,
    body: {
      groupName: string;
      title: string;
      enabled: boolean;
      timeoutHours: number;
      matchOptionValues: string[];
      defaultOptionValues: string[];
      matchInputDefaults: Record<string, string>;
      matchUsers: HitlMatchUser[];
    },
  ): Observable<any> {
    return this.http.put(`${hitlConfigBaseUrl}/${id}`, body);
  }

  deleteConfig(id: number, groupName: string): Observable<any> {
    return this.http.delete(`${hitlConfigBaseUrl}/${id}`, { groupName });
  }

  toggleEnabled(id: number, enabled: boolean): Observable<any> {
    return this.http.patch(`${hitlConfigBaseUrl}/${id}`, { enabled });
  }
}
