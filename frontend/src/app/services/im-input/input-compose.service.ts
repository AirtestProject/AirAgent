import { Injectable } from '@angular/core';
import { Observable, of } from 'rxjs';
import { map } from 'rxjs/operators';

import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';
import { AgentSkillsService } from '../settings/agent-skills.service';
import { DigitalWorkerService } from '../digital-worker/digital-worker.service';

import {
  mapEnabledSkills,
  mapSuggestWorkers,
} from './picker-mappers';
import {
  ChipSelection,
  InputComposeResponse,
  SkillOption,
  WorkerOption,
} from './im-input.types';

/**
 * 半屏输入组合 service（003-halfscreen-input-selector；
 * 004-halfscreen-selector-dropdown 数据源切换）。
 *
 * 列表数据**直接复用 Web 主页现成服务**（同源同请求，全量返回，前端仅字段映射不筛选）：
 * - 技能：`AgentSkillsService.getEnabledSkills`（`GET /agent/skills-enabled?group_name=`）
 * - 数字员工：`DigitalWorkerService.getSuggestWorkersWithSchema`（`GET /agent/digital-worker/suggest?group_name=`，保留 inputSchema）
 * group_name 取自会话配置组（ImConfigService.groupName），非固定 top；
 * 依赖 HttpClientService 自动 snake_case ↔ camelCase 转换，与
 * `im-config.service.ts` 同口径。
 */
@Injectable({ providedIn: 'root' })
export class InputComposeService {
  // dev 下 serverHost 为空 → 相对路径经 dev-server proxy 转发（proxy.conf.json → localhost:5001），免 CORS
  private readonly base = `${environment.serverHost}/im-chat/api/half-container`;
  private readonly agentBase = `${environment.serverHost}/agent`;

  constructor(
    private http: HttpClientService,
    private agentSkills: AgentSkillsService,
    private digitalWorker: DigitalWorkerService,
  ) {}

  /**
   * 手动调用技能全量列表：直接复用主页 `AgentSkillsService.getEnabledSkills`
   * （`GET /agent/skills-enabled?group_name=<会话组>`），字段映射不过滤，从根本上对齐主页；
   * groupName 为空 → 不发请求（引导态，不回落 top）。
   */
  listSkills(groupName: string): Observable<SkillOption[]> {
    if (!groupName) {
      return of([]);
    }
    return this.agentSkills
      .getEnabledSkills({ groupName })
      .pipe(map(mapEnabledSkills));
  }

  /**
   * 数字员工全量列表：直接复用主页 `DigitalWorkerService.getSuggestWorkersWithSchema`
   * （`GET /agent/digital-worker/suggest?group_name=<会话组>`，保留 inputSchema），
   * 字段映射不过滤，从根本上对齐主页；groupName 为空 → 不发请求（引导态，不回落 top）。
   */
  listWorkers(groupName: string): Observable<WorkerOption[]> {
    if (!groupName) {
      return of([]);
    }
    return this.digitalWorker
      .getSuggestWorkersWithSchema(groupName)
      .pipe(map(mapSuggestWorkers));
  }

  /**
   * POST /input-compose/：提交自由文本与/或有序选择集，服务端从签名上下文取会话
   * id/type 组装 defaultMessage（前端不感知会话标识，宪法 IV）。
   * 005-embed-composer-parity：新增可选 text（大输入框原文，含 token）；
   * selections 可为空数组；二者至少其一非空（后端对象级校验）。
   */
  composeInput(
    text: string,
    selections: ChipSelection[],
  ): Observable<InputComposeResponse> {
    return this.http.post(`${this.base}/input-compose/`, {
      text,
      selections,
    }) as Observable<InputComposeResponse>;
  }

  /**
   * GET /agent/digital-worker/{name}/agent_detail：刷新结构化参数员工的 input schema
   * （005-embed-composer-parity FR-012，共享 schema 表单「刷新」入口）。
   * 后端 get_object 支持 name 回落（非数字 lookup 按 name 查）。
   */
  getWorkerAgentDetail(
    workerName: string,
    groupName: string,
  ): Observable<{ inputSchema?: Record<string, unknown> }> {
    return this.http
      .get(
        `${this.agentBase}/digital-worker/${encodeURIComponent(workerName)}/agent_detail`,
        { groupName },
      )
      .pipe(
        map(detail => ({
          inputSchema: (detail as Record<string, unknown>)['inputSchema'] as
            | Record<string, unknown>
            | undefined,
        })),
      );
  }
}
