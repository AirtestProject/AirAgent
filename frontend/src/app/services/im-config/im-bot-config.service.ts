import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';

import { environment } from '../../../environments/environment';
import {
  ApplyWhitelistResult,
  AwarenessMissingItem,
  GroupAwarenessRule,
  GroupConfigDetail,
  ImBotGroupItem,
  ImBotGroupsResponse,
  ProjectRuleImpactResponse,
  ProjectRulesListResponse,
  ProjectSharedRule,
  ProjectSummary,
  ReadinessStatus,
  RuleFormPayload,
} from '../../agno-agent/settings/im-bot-config/im-bot-config.types';
import { HttpClientService } from '../core/httpClient.service';

/**
 * 官网「资源中心 -> Im机器人」配置与项目共享感知规则 HTTP 服务（028-Im-bot-settings）。
 * 经 HttpClientService 自动完成 snake_case <-> camelCase 转换。
 */
@Injectable({ providedIn: 'root' })
export class ImBotConfigService {
  private readonly base = `${environment.serverHost}/im-chat/bot-settings`;

  constructor(private http: HttpClientService) {}

  getGroups(params: {
    projectId?: number | null;
    groupName?: string | null;
    keyword?: string;
  }): Observable<ImBotGroupsResponse> {
    const query: Record<string, string | number> = {};
    if (params?.projectId) {
      query['projectId'] = params.projectId;
    } else if (params?.groupName && params.groupName.trim()) {
      query['groupName'] = params.groupName.trim();
    }
    if (params?.keyword && params.keyword.trim()) {
      query['keyword'] = params.keyword.trim();
    }
    return this.http
      .get(`${this.base}/groups/`, query)
      .pipe(
        map((res: { project?: ProjectSummary | null; groups?: ImBotGroupItem[] }) => ({
          project: res?.project ?? null,
          groups: res?.groups ?? [],
        })),
      );
  }

  getGroupDetail(imSessionId: string): Observable<GroupConfigDetail> {
    return this.http
      .get(`${this.base}/groups/${encodeURIComponent(imSessionId)}/`)
      .pipe(map(res => res as GroupConfigDetail));
  }

  updateGroupAwareness(
    imSessionId: string,
    enabled: boolean,
  ): Observable<{ enabled: boolean; missing: AwarenessMissingItem[] }> {
    return this.http.put(
      `${this.base}/groups/${encodeURIComponent(imSessionId)}/awareness/`,
      { enabled },
    );
  }

  getGroupReadiness(imSessionId: string): Observable<ReadinessStatus> {
    return this.http
      .get(`${this.base}/groups/${encodeURIComponent(imSessionId)}/readiness/`)
      .pipe(map(res => res as ReadinessStatus));
  }

  applySubscribeWhitelist(imSessionId: string): Observable<ApplyWhitelistResult> {
    return this.http
      .post(`${this.base}/groups/${encodeURIComponent(imSessionId)}/subscribe-whitelist/`, {})
      .pipe(map(res => res as ApplyWhitelistResult));
  }

  createGroupRule(imSessionId: string, payload: RuleFormPayload): Observable<GroupAwarenessRule> {
    return this.http
      .post(`${this.base}/groups/${encodeURIComponent(imSessionId)}/group-rules/`, payload)
      .pipe(map(res => res as GroupAwarenessRule));
  }

  updateGroupRule(
    imSessionId: string,
    ruleId: number,
    payload: Partial<RuleFormPayload>,
  ): Observable<GroupAwarenessRule> {
    return this.http
      .put(
        `${this.base}/groups/${encodeURIComponent(imSessionId)}/group-rules/${ruleId}/`,
        payload,
      )
      .pipe(map(res => res as GroupAwarenessRule));
  }

  deleteGroupRule(imSessionId: string, ruleId: number): Observable<void> {
    return this.http.delete(
      `${this.base}/groups/${encodeURIComponent(imSessionId)}/group-rules/${ruleId}/`,
    );
  }

  bindProjectRule(
    imSessionId: string,
    projectRuleId: number,
  ): Observable<{ projectRuleId: number; referenced: boolean; localEnabled: boolean }> {
    return this.http.post(
      `${this.base}/groups/${encodeURIComponent(imSessionId)}/rule-references/`,
      { projectRuleId },
    );
  }

  toggleProjectRuleRef(
    imSessionId: string,
    projectRuleId: number,
    enabled: boolean,
  ): Observable<{
    projectRuleId: number;
    referenced: boolean;
    localEnabled: boolean;
    effective: boolean;
  }> {
    return this.http.patch(
      `${this.base}/groups/${encodeURIComponent(imSessionId)}/rule-references/${projectRuleId}/`,
      { enabled },
    );
  }

  unbindProjectRule(imSessionId: string, projectRuleId: number): Observable<void> {
    return this.http.delete(
      `${this.base}/groups/${encodeURIComponent(imSessionId)}/rule-references/${projectRuleId}/`,
    );
  }

  getProjectRules(projectId: number): Observable<ProjectRulesListResponse> {
    return this.http
      .get(`${this.base}/projects/${projectId}/rules/`)
      .pipe(map(res => res as ProjectRulesListResponse));
  }

  createProjectRule(projectId: number, payload: RuleFormPayload): Observable<ProjectSharedRule> {
    return this.http
      .post(`${this.base}/projects/${projectId}/rules/`, payload)
      .pipe(map(res => res as ProjectSharedRule));
  }

  updateProjectRule(
    projectId: number,
    ruleId: number,
    payload: Partial<RuleFormPayload>,
  ): Observable<ProjectSharedRule> {
    return this.http
      .put(`${this.base}/projects/${projectId}/rules/${ruleId}/`, payload)
      .pipe(map(res => res as ProjectSharedRule));
  }

  getProjectRuleImpact(projectId: number, ruleId: number): Observable<ProjectRuleImpactResponse> {
    return this.http
      .get(`${this.base}/projects/${projectId}/rules/${ruleId}/impact`)
      .pipe(map(res => res as ProjectRuleImpactResponse));
  }

  deleteProjectRule(projectId: number, ruleId: number): Observable<void> {
    return this.http.delete(`${this.base}/projects/${projectId}/rules/${ruleId}/`);
  }
}
