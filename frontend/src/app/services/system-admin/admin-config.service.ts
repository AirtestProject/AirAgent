import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { catchError, map } from 'rxjs/operators';
import { HttpErrorResponse } from '@angular/common/http';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';
import {
  AddAdminPayload,
  AdminUserQuery,
  AdminUserRow,
  ApiDepartment,
  ApiUserItem,
  DeleteDeptResult,
  Department,
  DepartmentRow,
  PageResult,
  RemoveAdminRolePayload,
} from '@domain/admin-config';

@Injectable({ providedIn: 'root' })
export class AdminConfigService {
  private readonly base = `${environment.serverHost}/api`;

  constructor(private http: HttpClientService) {}

  // ─── 部门 ──────────────────────────────────────────────────────────

  /** 部门基础列表（下拉、筛选用） */
  getDepartments(): Observable<Department[]> {
    return this.http.get(`${this.base}/department`).pipe(
      map((list: ApiDepartment[]) => list.map((d) => ({ id: d.id, name: d.department })))
    );
  }

  /** 二级部门管理列表（含关联统计） */
  getDepartmentRows(): Observable<DepartmentRow[]> {
    return this.http.get(`${this.base}/department`).pipe(
      map((list: ApiDepartment[]) =>
        list.map((d) => ({
          id: d.id,
          name: d.department,
          adminCount: d.admins.length,
          projectCount: d.groups?.length ?? 0,
          adminNames: d.admins.map((a) => a.username),
          projectNames: d.groups ?? [],
        }))
      )
    );
  }

  /** 新建部门 */
  createDept(name: string): Observable<Department> {
    // key 名 "department" 经 snakeCase 转换后不变
    return this.http.post(`${this.base}/department`, { department: name }).pipe(
      map((res: ApiDepartment) => ({ id: res.id, name: res.department }))
    );
  }

  /** 编辑部门名称 */
  updateDept(id: number, name: string): Observable<Department> {
    return this.http.patch(`${this.base}/department/${id}`, { department: name }).pipe(
      map((res: ApiDepartment) => ({ id: res.id, name: res.department }))
    );
  }

  /** 删除部门：后端 4xx 时返回 { ok: false, reason } 而不是抛出异常 */
  deleteDept(id: number): Observable<DeleteDeptResult> {
    return this.http.delete(`${this.base}/department/${id}`).pipe(
      map(() => ({ ok: true } as DeleteDeptResult)),
      catchError((err: HttpErrorResponse) => {
        const reason: string = err?.error?.msg || err?.error?.detail || '删除失败';
        // 转为正常流（非错误）返回给组件，让组件层处理展示逻辑
        return [{ ok: false, reason }];
      })
    );
  }

  // ─── 人员 ──────────────────────────────────────────────────────────

  /** 人员列表（按筛选 + 分页） */
  getUsers(query: AdminUserQuery): Observable<PageResult<AdminUserRow>> {
    const params: Record<string, any> = {
      limit: query.pageSize ?? 10,
      offset: ((query.page ?? 1) - 1) * (query.pageSize ?? 10),
    };
    if (query.keyword) {
      params['search'] = query.keyword;
    }
    // 部门筛选：后端接受部门名字符串
    if (query.departmentName) {
      params['department'] = query.departmentName;
    }

    return this.http.get(`${this.base}/user-manage`, params).pipe(
      map((res: { count: number; results: ApiUserItem[] }) => ({
        count: res.count,
        results: res.results.map(this.toAdminRow),
      }))
    );
  }

  /** 新增管理员 */
  addAdmin(payload: AddAdminPayload): Observable<void> {
    let body: Record<string, any>;
    if (payload.type === 'L1') {
      // isAdmin → is_admin（HttpClientService 自动 snakeCase）
      body = { email: payload.email, isAdmin: true };
    } else {
      // departmentAdmin → department_admin（自动 snakeCase）
      body = {
        email: payload.email,
        departmentAdmin: { add: [payload.departmentName ?? ''], remove: [] },
      };
    }
    return this.http.post(`${this.base}/user-manage/set_permission`, body).pipe(map(() => void 0));
  }

  /** 移除管理员角色 */
  removeAdminRole(payload: RemoveAdminRolePayload): Observable<void> {
    let body: Record<string, any>;
    if (payload.type === 'L1') {
      body = { email: payload.email, isAdmin: false };
    } else {
      body = {
        email: payload.email,
        departmentAdmin: { add: [], remove: [payload.departmentName ?? ''] },
      };
    }
    return this.http.post(`${this.base}/user-manage/set_permission`, body).pipe(map(() => void 0));
  }

  // ─── 内部辅助 ──────────────────────────────────────────────────────

  /**
   * 将后端 ApiUserItem 映射为前端 AdminUserRow ViewModel。
   * 注意：permissions 格式为 ["系统管理员"] / ["一级管理员"] / ["测试部 管理员"] / []
   */
  private toAdminRow(u: ApiUserItem): AdminUserRow {
    const roles = u.permissions.map((p) => {
      if (p === '系统管理员' || p === '一级管理员') {
        return { type: 'L1' as const };
      }
      // "测试部 管理员" → departmentName = "测试部"
      const match = p.match(/^(.+?)\s+管理员$/);
      const deptName = match ? match[1] : p;
      return { type: 'L2' as const, departmentName: deptName };
    });

    // 优先用 lastName + firstName 组合为中文名，fallback 到 username
    const fullName = (u.lastName + u.firstName).trim() || u.username;

    return {
      id: u.id,
      name: fullName,
      account: u.username,
      email: u.email,
      roles,
      joinedAt: u.dateJoined ? u.dateJoined.slice(0, 10) : '—',
      lastLoginAt: u.lastLogin ? u.lastLogin.slice(0, 16).replace('T', ' ') : null,
    };
  }
}
