import { Injectable } from '@angular/core';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';
import { Observable } from 'rxjs';

const webhookBaseUrl = `${environment.serverHost}/agent/webhook-rules`;

export interface WebhookRuleItem {
  id: number;
  groupName: string;
  name: string;
  enabled: boolean;
  sourceType: 'template' | 'custom';
  sourceTemplate?: string;
  customJson?: string;
  fieldPaths: string[];
  rootLogic: 'and' | 'or';
  conditions: WebhookConditionGroup[];
  targetAgentIds: string[];
  targetWorkflowIds: string[];
  updatedAt: string;
  createdBy: string;
}

export interface WebhookConditionGroup {
  logic: 'and' | 'or';
  children: WebhookConditionRow[];
  subGroups: WebhookConditionGroup[];
}

export interface WebhookConditionRow {
  field: string;
  operator: string;
  value: string;
}

export interface WebhookOperator {
  value: string;
  label: string;
  need_value: boolean;
}

export interface WebhookPresetTemplate {
  id: string;
  name: string;
  sample?: Record<string, unknown>;
}

export interface WebhookSetting {
  operators: WebhookOperator[];
  preset_templates: WebhookPresetTemplate[];
}

export interface WebhookConditionNode {
  type: 'condition' | 'group';
  logic?: 'and' | 'or';
  children?: WebhookConditionNode[];
  field?: string;
  op?: string;
  value?: string;
}

export interface WebhookRuleCreateBody {
  name: string;
  group_name: string;
  source_type: 'template' | 'custom_json';
  source_template_key?: string;
  sample_json?: string;
  condition_tree: WebhookConditionNode | Record<string, never>;
  /** 自然语言规则描述；与 condition_tree 互斥（有 nature_rule 时 condition_tree 为空对象） */
  nature_rule?: string;
  targets: { id: string; name: string; prompt: string }[];
  /** 数字员工组目标（一项一个组，不展开成员） */
  expert_targets?: { id: string; team_id: string; name: string; prompt: string }[];
  enabled: boolean;
}

@Injectable({
  providedIn: 'root',
})
export class WebhookRuleService {
  constructor(private http: HttpClientService) {}

  getUrls(groupName: string): Observable<{ redmine: string; gitlab: string; custom: string }> {
    return this.http.getRaw(`${webhookBaseUrl}/urls`, { group_name: groupName });
  }

  getSetting(groupName: string): Observable<WebhookSetting> {
    return this.http.getRaw(`${webhookBaseUrl}/setting`, { group_name: groupName });
  }

  getRules(groupName: string, offset = 0, limit = 10): Observable<{ count: number; results: any[] }> {
    return this.http.getRaw(webhookBaseUrl, { group_name: groupName, limit, offset });
  }

  getRule(id: number, groupName: string): Observable<any> {
    return this.http.getRaw(`${webhookBaseUrl}/${id}`, { group_name: groupName });
  }

  createRule(body: WebhookRuleCreateBody): Observable<any> {
    return this.http.postRaw(webhookBaseUrl, body, undefined, undefined, { skipTransformData: true });
  }

  updateRule(id: number, groupName: string, body: WebhookRuleCreateBody): Observable<any> {
    return this.http.putRaw(`${webhookBaseUrl}/${id}`, body, { group_name: groupName });
  }

  deleteRule(id: number, groupName: string): Observable<any> {
    return this.http.delete(`${webhookBaseUrl}/${id}`, { group_name: groupName });
  }

  toggleEnabled(id: number, groupName: string, enabled: boolean): Observable<any> {
    return this.http.patch(`${webhookBaseUrl}/${id}`, { enabled }, { group_name: groupName });
  }

  validateJsonSchema(json: string): Observable<any> {
    return this.http.post(`${webhookBaseUrl}/validate-json`, { json });
  }
}
