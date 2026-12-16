import { Injectable } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { map } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { HttpClientService } from './httpClient.service';

export interface PluginAssertionClaimsInput {
  username?: string;
  /** 项目组 / 团队 */
  groupName?: string;
  /** 插件 id，写入 aud，防止跨插件盗用 */
  pluginId: string;
}

/**
 * 平台签发插件身份断言（RS256）。
 * 通过后端接口 GET /api/jwt/token?group_name=xxx 获取已签名的 assertion JWT。
 */
@Injectable({ providedIn: 'root' })
export class PluginAssertionService {
  constructor(private http: HttpClientService) {}

  async signAssertion(input: PluginAssertionClaimsInput): Promise<string> {
    const groupName = (input.groupName || '').trim();
    const url = `${environment.serverHost}/api/jwt/token`;
    const params: Record<string, string> = { groupName };

    const result = await firstValueFrom(
      this.http.get(url, params).pipe(
        map((res: unknown) => {
          const record = (res ?? {}) as Record<string, unknown>;
          return String(record['token'] || record['assertion'] || '');
        })
      )
    );

    if (!result) {
      throw new Error('后端未返回有效的 assertion token');
    }
    return result;
  }
}
