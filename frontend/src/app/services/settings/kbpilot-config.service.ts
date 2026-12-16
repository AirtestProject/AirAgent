import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

/** 单条 git_push_info 仓库信息 */
export interface GitPushInfo {
  repo: string;
  /** "generate" 用例生成知识库 | "execute" 用例执行知识库 */
  type: 'generate' | 'execute';
  branch: string;
}

/** 单个目录管理员 */
export interface KbDirectoryAdmin {
  username: string;
  lastName: string;
  email: string;
}

/** 知识库配置（GET /knowledge/config 响应，已驼峰化） */
export interface KbConfig {
  id: number;
  group: number;
  bmSyncEnabled: boolean;
  bmLastSyncAt: string | null;
  reviewEnabled: boolean;
  rootSubPath: string;
  updateModeAuto: boolean;
  updateModeManual: boolean;
  notifyImGroupIds: string[];
  gitPushRepo: string;
  gitPushBranch: string;
  /** 用例生成/执行知识库仓库列表（后端 git_push_info）。 */
  gitPushInfo: GitPushInfo[];
  /**
   * 知识库的知识集 ID。实测后端以字符串形式返回（空时为 ""），
   * 文档示例 `{code:"...", name:"...", env:"..."}` 也是字符串字面量；
   * 前端按字符串持有，如需结构化由调用方自行解析。
   */
  bmDocsetId: string;
  /** 知识库环境标识，斜杠串如 `"office/idc"`，空时为 ""。 */
  bmEnv: string;
  /** 是否启用 KM（兼容百科）来源。 */
  kmSource: boolean;
  /** 是否启用 Im 群消息来源。 */
  imSource: boolean;
  redmineHost: string;
  redmineProject: string;
  svnHost: string;
  svnUsr: string;
  /** SVN 密码。后端读取时返回的可能是脱敏值或空串，写入时按明文提交。 */
  svnPassword: string;
  notifyImEnabled: boolean;
  /** 是否启用 Git 仓库信源（后端 git_source_enabled）。 */
  gitSourceEnabled: boolean;
  /** Git 信源仓库 URL（后端 git_repo_url）。 */
  gitRepoUrl: string;
  /** Git 信源仓库分支（后端 git_repo_branch）。 */
  gitRepoBranch: string;
  /** Git 信源收集路径（后端 git_paths，逗号分隔；前端写死 `*.md`）。 */
  gitPaths: string;
  /** 是否启用 agent 会话信源（chat-insights skill，后端 chat_insight_enabled）。 */
  chatInsightEnabled: boolean;
  /** 同步执行时间（HH:mm，后端 sync_exec_time）。 */
  syncExecTime: string;
  /** 同步频率类型（后端 sync_frequency_type，如 "daily"）。 */
  syncFrequencyType: string;
  /** 同步星期列表（后端 sync_weekdays，如 [1,2,3,4,5,6,7]）。 */
  syncWeekdays: number[];
  /** 是否启用个人知识推送审核（后端 personal_review_enabled）。 */
  personalReviewEnabled: boolean;
  /** 个人知识推送审核每日通知时间 HH:mm（后端 personal_review_notify_time）。 */
  personalReviewNotifyTime: string;
  /**
   * 各目录的管理员 map（后端 directory_admins）。
   * key 为带末尾 `/` 的目录路径，value 为管理员数组（未配置时为 null）。
   * 取代了旧的 `directoryAdmins: KbDirectoryAdmin[] | null` 扁平数组。
   */
  directoryAdmins: Record<string, KbDirectoryAdmin[] | null> | null;
  /**
   * 根目录下的子目录路径列表（后端 root_sub_path_tree），带末尾 `/`。
   * 用于在目录管理员表中渲染固定的子行（用例生成/执行知识库）。
   */
  rootSubPathTree: string[];
  createdAt: string;
  updatedAt: string;
}

/** 更新知识库配置请求体（PUT /knowledge/config，部分更新） */
export type UpdateKbConfigPayload = Partial<
  Pick<
    KbConfig,
    | 'bmSyncEnabled'
    | 'reviewEnabled'
    | 'rootSubPath'
    | 'updateModeAuto'
    | 'updateModeManual'
    | 'notifyImGroupIds'
    | 'notifyImEnabled'
    | 'gitPushRepo'
    | 'gitPushBranch'
    | 'gitPushInfo'
    | 'bmDocsetId'
    | 'bmEnv'
    | 'kmSource'
    | 'imSource'
    | 'redmineHost'
    | 'redmineProject'
    | 'svnHost'
    | 'svnUsr'
    | 'svnPassword'
    | 'gitSourceEnabled'
    | 'gitRepoUrl'
    | 'gitRepoBranch'
    | 'gitPaths'
    | 'chatInsightEnabled'
    | 'syncExecTime'
    | 'syncFrequencyType'
    | 'syncWeekdays'
    | 'personalReviewEnabled'
    | 'personalReviewNotifyTime'
  >
>;

/**
 * 创建/更新目录管理员请求体（POST /knowledge/directories）。
 *
 * ⚠️ 本类型故意使用后端原始 `snake_case` 字段名，与项目 camelCase 惯例不一致，
 * 原因如下：
 * - lodash `_.snakeCase('s3Path') === 's_3_path'`（数字算词边界），默认的 `post()`
 *   自动 snake 转换会把 `s3Path` 误转成 `s_3_path`，后端报 400 `s3_path is required`。
 * - 因此本接口走 `postRaw + skipTransformData`，body 必须按 wire 形状构造。
 * - 与其在 service 里再做一次 camel→snake 翻译，不如让类型定义直接对齐 wire，
 *   保证「所写即所发」，也方便对照 Network 调试。
 *
 * 响应仍走 camelCase（见 `KbDirectory`）。
 */
export interface UpsertKbDirectoryPayload {
  /** 完整 S3 目录路径（末尾自动补 /） */
  s3_path: string;
  /** 整套替换的管理员列表（snake_case wire 形状） */
  admins: Array<{ username: string; last_name: string; email: string }>;
}

/** 创建/更新目录管理员响应（已驼峰化） */
export interface KbDirectory {
  id: number;
  group: number;
  s3Path: string;
  admins: KbDirectoryAdmin[];
  createdAt: string;
}

/**
 * KBPilot（知识库）配置相关接口。
 * 对应后端：/knowledge/config、/knowledge/directories
 */
@Injectable({ providedIn: 'root' })
export class KbpilotConfigService {
  private readonly base = (environment.serverHost ?? '').replace(/\/$/, '');

  constructor(private http: HttpClientService) {}

  /** 获取指定 Group 的知识库配置（不存在时后端会自动创建默认配置） */
  getConfig(groupName: string): Observable<KbConfig> {
    return this.http.get(`${this.base}/knowledge/config`, { groupName }) as Observable<KbConfig>;
  }

  /** 部分更新指定 Group 的知识库配置（仅 Group 管理员或 SystemAdmin 可写） */
  updateConfig(groupName: string, payload: UpdateKbConfigPayload): Observable<KbConfig> {
    return this.http.put(`${this.base}/knowledge/config`, payload, { groupName }) as Observable<KbConfig>;
  }

  /**
   * 按 (group_name, s3_path) Upsert 一条目录记录，整套替换 admins 列表。
   *
   * 调用时 `s3_path` 必须是用户当前在 `/agent/s3-browser/tree` 中所处的层级路径
   * （tree 是惰性接口，一次只返回当前层的子目录及其内联 admins，因此 admins 的
   * 写入也只针对当前可见层级——上层目录的写入需要先 drill 到父级，子目录的
   * 写入需要 drill 到对应层级）。
   *
   * 走 `postRaw + skipTransformData`，body 直接按 wire 形状（snake_case）发出，
   * 详情见 `UpsertKbDirectoryPayload` 注释。响应通过 `transKeys` 转回 camelCase。
   *
   * 新建返回 201，更新返回 200，调用方按 KbDirectory 处理即可。
   */
  upsertDirectoryAdmins(groupName: string, payload: UpsertKbDirectoryPayload): Observable<KbDirectory> {
    return (
      this.http.postRaw(`${this.base}/knowledge/directories`, payload, { groupName }, undefined, {
        skipTransformData: true,
      }) as Observable<unknown>
    ).pipe(map((res) => this.http.transKeys(res, 'camelCase') as KbDirectory));
  }
}
