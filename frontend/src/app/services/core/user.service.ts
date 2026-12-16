/**
 * 用户登录
 */
import { Injectable } from '@angular/core';
import { environment } from '../../../environments/environment';
import { HttpClientService } from './httpClient.service';
import { AuthService } from './auth.service';
import { Observable, of } from 'rxjs';
import { map } from 'rxjs/operators';
import { tap } from 'rxjs/operators';

interface TokenResponse {
  token?: string;
  key?: string;
}

/** 用户组角色：GA=管理员，GP=普通成员 */
export type UserRole = 'GA' | 'GP';

export interface UserGroup {
  id: number;
  roleDisplay: string;
  username: string;
  role: UserRole;
  group: {
    id: number;
    name: string;
  };
}

export interface UserInfo {
  id: number;
  username: string;
  firstName: string;
  lastName: string;
  /** 企业邮箱。 */
  email?: string;
  isAdmin: boolean;
  isDepartmentAdmin?: boolean;
  departmentName?: string[];
  userGroup: UserGroup[];
}

/** /api/admin_user 原始条目（含嵌套 user 字段） */
interface AdminUserRaw {
  id: number;
  user: {
    id: number;
    username: string;
    lastName: string;
    firstName: string;
  };
}

/** 打平后供组件使用的系统管理员用户 */
export interface AdminUser {
  /** 记录 id（用于删除） */
  id: number;
  username: string;
  lastName: string;
  firstName: string;
}

/** /api/group_user 原始条目（含嵌套 user 字段） */
interface GroupUserRaw {
  id: number;
  role: UserRole;
  roleDisplay: string;
  group: number;
  user: {
    id: number;
    username: string;
    lastName: string;
    firstName: string;
    email?: string;
  };
}

interface GroupUserListRawResponse {
  count?: number;
  results: GroupUserRaw[];
}

/** 打平后供组件使用的项目组用户 */
export interface GroupUser {
  id: number;
  username: string;
  lastName: string;
  firstName: string;
  /** 企业邮箱（group_user 接口 user.email，可能为空） */
  email?: string;
  role: UserRole;
  roleDisplay: string;
  group: number;
}

export interface GroupUserListResponse {
  count: number;
  results: GroupUser[];
}

/** 需求单项目 ↔ 管线的需求管理系统字段名（一个项目一条） */
export interface RedminePipelineProject {
  /** 需求单需求管理系统项目名称 */
  project: string;
  /** 该项目下管线的需求管理系统字段名 */
  pipelineName: string;
}

/** BUG 单项目配置（多组：项目名称 + 跟踪标签 + 对应需求看板 + 该组默认字段） */
export interface RedmineBugProject {
  /** BUG 单需求管理系统项目名称 */
  project: string;
  /** 跟踪标签 */
  tracker?: string;
  /** 对应需求看板（需求管理系统项目名称） */
  issueProject?: string;
  /** 该组提单默认字段（字段 id → 值） */
  extras?: Record<string, unknown>;
}

/** Redmine（需求管理系统）配置 */
export interface RedmineConfig {
  id: number;
  group: number;
  groupName: string;
  /** 需求管理系统域名 */
  host: string;
  /** 需求管理系统项目名称 */
  project: string;
  tracker?: string;
  /** BUG 单项目配置（多组） */
  bugProjects?: RedmineBugProject[];
  /** 需求单项目配置（多组：项目名称 + 管线字段名） */
  pipelineProjects?: RedminePipelineProject[];
  /** 第一组的默认字段镜像（兼容旧消费方） */
  extras?: Record<string, any>;
}

/** GET /api/redmine/trackers 返回的跟踪标签选项 */
export interface RedmineTracker {
  id: string | number;
  name: string;
}

/** GET /api/redmine/projects 返回的需求管理系统项目选项 */
export interface RedmineProject {
  identifier: string;
  name: string;
}

/** POST /api/redmine/issue_fields 返回的提单字段 schema */
export interface RedmineIssueField {
  format: string;
  name: string;
  id: string;
  options: { id: string | number; name: string }[] | null;
  position: number;
  required: boolean;
  multiple?: boolean;
  default?: unknown;
}

export interface UserSearchItem {
  id?: number;
  username: string;
  firstName?: string;
  lastName?: string;
  /**
   * 用户邮箱。后端已规划补返该字段（用于目录管理员 Upsert 时填充必填项）。
   * 当前线上版本可能仍未返回，调用方需做存在性判断。
   */
  email?: string;
}

@Injectable({
  providedIn: 'root',
})
export class UserService {
  baseUrl = `${environment.serverHost}`;
  userInfoUrl = `${this.baseUrl}/api/user`;
  userGroupUrl = `${this.baseUrl}/api/group`;
  adminUserUrl = `${this.baseUrl}/api/admin-user`;
  groupUserUrl = `${this.baseUrl}/api/group-user`;
  redmineUrl = `${this.baseUrl}/api/redmine`;
  tokenUrl = `${this.baseUrl}/api/token`;
  userSearchUrl = `${this.baseUrl}/api/user/all`;

  constructor(
    private http: HttpClientService,
    private auth: AuthService,
  ) {}

  login(nextUrl = '/') {
    this.auth.startLogin(nextUrl);
  }

  logout() {
    this.auth.logout();
  }

  getUserInfo(): Observable<UserInfo> {
    return this.http.get(this.userInfoUrl) as Observable<UserInfo>;
  }

  getUserGroup() {
    return this.http.get(this.userGroupUrl);
  }

  getUserToken(): Observable<string> {
    return (this.http.get(this.tokenUrl) as Observable<string | TokenResponse>).pipe(
      map((res) => {
        if (typeof res === 'string') {
          return res;
        }
        return res?.token ?? res?.key ?? '';
      })
    );
  }

  /**
   * 全局搜索用户（不限项目组），用于挑选目录管理员等场景。
   * 该接口属于敏感接口，不接受空 `search` 参数（后端会返回 400），
   * 因此空关键词时本地直接返 `[]`，不发请求。
   */
  searchUsers(search: string): Observable<UserSearchItem[]> {
    const keyword = (search ?? '').trim();
    if (!keyword) {
      return of([]);
    }
    return this.http.get(this.userSearchUrl, { search: keyword }) as Observable<UserSearchItem[]>;
  }

  /** 获取系统管理员列表，将嵌套的 user 字段打平 */
  getAdminUsers(): Observable<AdminUser[]> {
    return (this.http.get(this.adminUserUrl) as Observable<AdminUserRaw[]>).pipe(
      map((list: AdminUserRaw[]) =>
        list.map((item) => ({
          id: item.id,
          username: item.user.username,
          lastName: item.user.lastName,
          firstName: item.user.firstName,
        }))
      )
    );
  }

  /** 删除系统管理员 */
  deleteAdminUser(id: number): Observable<any> {
    return this.http.delete(`${this.adminUserUrl}/${id}`);
  }

  /** 添加系统管理员 */
  addAdminUser(username: string): Observable<any> {
    return this.http.post(this.adminUserUrl, { username });
  }

  /** 创建项目组 */
  createGroup(name: string): Observable<any> {
    return this.http.post(`${this.baseUrl}/api/group`, { name });
  }

  /** 获取项目组用户列表（分页），将嵌套的 user 字段打平 */
  getGroupUsers(groupName: string, limit: number, offset: number, username?: string): Observable<GroupUserListResponse> {
    const usernameQuery = username && username.trim()
      ? `&username=${encodeURIComponent(username.trim())}`
      : '';
    return this.http.get(`${this.groupUserUrl}?group_name=${groupName}&limit=${limit}&offset=${offset}${usernameQuery}`).pipe(
      tap((res) => console.log('[UserService.getGroupUsers] raw response:', res)),
      map((res: any) => {
        // backend may return either a plain array or a paginated object { count, results }
        let rawList: GroupUserRaw[] = [];
        let count = 0;
        if (Array.isArray(res)) {
          rawList = res as GroupUserRaw[];
          count = rawList.length;
        } else if (res && Array.isArray(res.results)) {
          rawList = res.results as GroupUserRaw[];
          count = typeof res.count === 'number' ? res.count : rawList.length;
        } else {
          // unknown shape — fall back to empty
          rawList = [];
          count = 0;
        }

        return {
          count,
          results: rawList.map((item) => ({
            id: item.id,
            role: item.role,
            roleDisplay: item.roleDisplay,
            group: item.group,
            username: item.user?.username ?? '',
            lastName: item.user?.lastName ?? '',
            firstName: item.user?.firstName ?? '',
            email: item.user?.email ?? '',
          })),
        } as GroupUserListResponse;
      })
    );
  }

  /** 修改项目组用户角色 */
  patchGroupUser(id: number, groupName: string, role: UserRole): Observable<any> {
    return this.http.patch(`${this.groupUserUrl}/${id}`, { role, group_name: groupName });
  }

  /** 新增项目组用户 */
  addGroupUser(username: string, role: UserRole, groupName: string): Observable<any> {
    return this.http.post(this.groupUserUrl, { username, role, group_name: groupName });
  }

  /** 删除项目组用户 */
  deleteGroupUser(id: number, groupName: string): Observable<any> {
    return this.http.delete(`${this.groupUserUrl}/${id}?group_name=${groupName}`);
  }

  /**
   * 从外部来源（默认 Redmine）批量同步项目成员到当前 Group。
   * 同步策略：只新增、不删除；已存在成员不会被改动。
   */
  syncGroupUserFrom(groupName: string, through: 'redmine' = 'redmine'): Observable<any> {
    return this.http.get(`${this.groupUserUrl}/sync_from`, {
      groupName,
      through,
    });
  }

  /**
   * 列出指定 group 的 Redmine（需求管理系统）配置。
   * 后端返回数组，空数组代表未配置；正常情况下每个 group 只会有 1 条。
   */
  getRedmineConfigs(groupName: string): Observable<RedmineConfig[]> {
    return this.http.get(this.redmineUrl, { groupName }) as Observable<RedmineConfig[]>;
  }

  /** 创建 Redmine（需求管理系统）配置 */
  createRedmineConfig(payload: {
    host: string;
    project: string;
    groupName: string;
    tracker?: string;
    bugProjects?: RedmineBugProject[];
    pipelineProjects?: RedminePipelineProject[];
    extras?: Record<string, unknown>;
  }): Observable<RedmineConfig> {
    return this.http.post(this.redmineUrl, payload) as Observable<RedmineConfig>;
  }

  /** 增量更新 Redmine（需求管理系统）配置 */
  patchRedmineConfig(
    id: number,
    groupName: string,
    payload: Partial<{
      host: string;
      project: string;
      tracker: string;
      bugProjects: RedmineBugProject[];
      pipelineProjects: RedminePipelineProject[];
      extras: Record<string, unknown>;
    }>,
  ): Observable<RedmineConfig> {
    return this.http.patch(`${this.redmineUrl}/${id}?group_name=${groupName}`, payload) as Observable<RedmineConfig>;
  }

  /**
   * 根据 host / project / tracker 拉取提单所需字段定义。
   * POST /api/redmine/issue-fields
   */
  getRedmineIssueFields(payload: {
    host: string;
    project: string;
    tracker: string;
    groupName: string;
  }): Observable<RedmineIssueField[]> {
    return this.http.post(`${this.redmineUrl}/issue-fields`, payload) as Observable<RedmineIssueField[]>;
  }

  /**
   * 根据 host / project 拉取该需求管理系统项目下的跟踪标签（tracker）列表。
   * GET /api/redmine/trackers?host=xxx&project=xxx&groupName=xxx
   */
  getRedmineTrackers(payload: { host: string; project: string; groupName: string }): Observable<RedmineTracker[]> {
    return this.http.get(`${this.redmineUrl}/trackers`, payload) as Observable<RedmineTracker[]>;
  }

  /**
   * 拉取该需求管理系统域名下的项目列表（对应需求看板选项）。
   * GET /api/redmine/projects?host=xxx&group_name=xxx
   */
  getRedmineProjects(payload: { host: string; groupName: string }): Observable<RedmineProject[]> {
    return this.http.get(`${this.redmineUrl}/projects`, payload) as Observable<RedmineProject[]>;
  }
}
