import { HttpErrorResponse } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { map, of, Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import {
  IM_WORKER_QRCODE_EXPIRE_SECONDS,
  ImOnboardScopeOptions,
  ImPublishedRobot,
  ImRobotDetail,
  ImWorkerOnboardQrcode,
} from '@domain/digital-worker';
import { HttpClientService } from '../core/httpClient.service';

/**
 * 数字员工绑定 Im 机器人。
 * 端点：POST /Im-worker/onboard/qrcode
 * 依赖 HttpClientService 自动 snake_case ↔ camelCase 转换。
 */
@Injectable({ providedIn: 'root' })
export class ImWorkerService {
  private readonly qrcodeUrl = `${environment.serverHost}/im-worker/onboard/qrcode`;
  private readonly publishedRobotsUrl = `${environment.serverHost}/im-worker/published-robots`;

  constructor(private http: HttpClientService) {}

  /**
   * 当前项目组可选发送机器人（结果推送发送方下拉）。
   * GET /Im-worker/published-robots?group_name=&sort_by=group_first —— 仅
   * RobotProfile.status=PUBLISHED，与数字员工在线/离线无关；group_first =
   * 组内排前、全局排后（各自 published_at 倒序）。value 用 robotUid（Im botAppId）。
   */
  getPublishedRobots(groupName: string): Observable<ImPublishedRobot[]> {
    const gn = (groupName || '').trim();
    if (!gn) {
      return of([]);
    }
    return this.http.get(this.publishedRobotsUrl, {
      groupName: gn,
      sortBy: 'group_first',
    }).pipe(
      map((res: any) => (Array.isArray(res?.results) ? res.results : []))
    ) as Observable<ImPublishedRobot[]>;
  }

  /**
   * 申请绑定二维码前拉取可见范围选项（部门树 + 默认勾选）。
   * GET /Im-worker/onboard/scope-options?worker_id=
   */
  getOnboardScopeOptions(workerId: number): Observable<ImOnboardScopeOptions> {
    return this.http.get(`${environment.serverHost}/im-worker/onboard/scope-options`, {
      workerId,
    }) as Observable<ImOnboardScopeOptions>;
  }

  /**
   * 申请绑定二维码。
   * @param workerId 数字员工 id
   * @param expireSeconds 有效期，默认 600 秒
   * @param deptIds 可见范围部门 id；传 undefined 不带该字段，传 [] 表示不选任何部门（仅本人可见）
   */
  createOnboardQrcode(
    workerId: number,
    expireSeconds: number = IM_WORKER_QRCODE_EXPIRE_SECONDS,
    deptIds?: string[]
  ): Observable<ImWorkerOnboardQrcode> {
    return this.http.post(this.qrcodeUrl, {
      workerId,
      expireSeconds,
      ...(deptIds ? { deptIds } : {}),
    }) as Observable<ImWorkerOnboardQrcode>;
  }

  /** 获取已申请/已绑定的 Im 机器人详情（支持数字 id 或 robot_uid） */
  getRobot(robotKey: number | string): Observable<ImRobotDetail> {
    return this.http.get(
      `${environment.serverHost}/im-worker/robots/${encodeURIComponent(String(robotKey))}`
    ) as Observable<ImRobotDetail>;
  }

  /** 解绑 Im 机器人。POST /Im-worker/robots/{id}/unbind，无需请求体；已停用重复调用仍返回 200 */
  unbindRobot(robotId: number | string): Observable<{ status: string }> {
    return this.http.post(
      `${environment.serverHost}/im-worker/robots/${encodeURIComponent(String(robotId))}/unbind`,
      {}
    ) as Observable<{
      status: string;
    }>;
  }

  /** 从 HTTP/普通错误中提取可读文案 */
  static extractErrorMessage(err: unknown): string {
    if (err instanceof HttpErrorResponse) {
      if (err.error) {
        if (typeof err.error === 'string') return err.error;
        if (typeof err.error === 'object') {
          const e = err.error as Record<string, unknown>;
          if (typeof e['message'] === 'string') return e['message'];
          if (typeof e['error'] === 'string') return e['error'];
          if (typeof e['detail'] === 'string') return e['detail'];
        }
      }
      return err.message || `请求失败（${err.status}）`;
    }
    if (err instanceof Error) return err.message;
    return '请求失败，请稍后重试';
  }
}
