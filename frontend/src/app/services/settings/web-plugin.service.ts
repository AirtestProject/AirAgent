import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import {
  WebPluginCreatePayload,
  WebPluginListQuery,
  WebPluginRecord,
} from '../../domain/plugin/plugin.types';
import { HttpClientService } from '../core/httpClient.service';

const webPluginBaseUrl = `${environment.serverHost}/api/web-plugins`;

@Injectable({
  providedIn: 'root',
})
export class WebPluginService {
  constructor(private http: HttpClientService) {}

  list(groupName: string, query: WebPluginListQuery = {}): Observable<WebPluginRecord[]> {
    const params: Record<string, string> = { groupName };
    const name = (query.name || '').trim();
    if (name) {
      params['name'] = name;
    }
    if (query.visibility === 'private' || query.visibility === 'group') {
      params['visibility'] = query.visibility;
    }
    return this.http.get(webPluginBaseUrl, params);
  }

  create(body: WebPluginCreatePayload): Observable<WebPluginRecord> {
    const payload: WebPluginCreatePayload = { ...body };
    const meta = this.normalizeMeta(body.meta);
    if (meta) {
      payload.meta = meta;
    } else {
      delete payload.meta;
    }
    return this.http.post(webPluginBaseUrl, payload);
  }

  get(id: number | string, groupName: string): Observable<WebPluginRecord> {
    return this.http.get(`${webPluginBaseUrl}/${id}`, { groupName });
  }

  update(id: number | string, body: WebPluginCreatePayload): Observable<WebPluginRecord> {
    const payload: WebPluginCreatePayload = { ...body };
    const meta = this.normalizeMeta(body.meta);
    if (meta) {
      payload.meta = meta;
    } else {
      delete payload.meta;
    }
    return this.http.patch(`${webPluginBaseUrl}/${id}`, payload);
  }

  private normalizeMeta(meta?: { description?: string; backendBaseUrl?: string }): { description?: string; backendBaseUrl?: string } | undefined {
    if (!meta) return undefined;
    const result: { description?: string; backendBaseUrl?: string } = {};
    const desc = meta.description?.trim();
    if (desc) result.description = desc;
    const baseUrl = meta.backendBaseUrl?.trim();
    if (baseUrl) result.backendBaseUrl = baseUrl;
    return Object.keys(result).length > 0 ? result : undefined;
  }

  remove(id: number | string, groupName: string): Observable<void> {
    return this.http.delete(`${webPluginBaseUrl}/${id}`, { groupName });
  }

  getJwtPublicKey(groupName: string): Observable<{ publicKeyPem?: string; jwks?: unknown }> {
    return this.http.get(`${environment.serverHost}/api/jwt/public-key`, { groupName });
  }
}
