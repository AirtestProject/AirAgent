/**
 * 上下文消息 HTTP 接口服务
 *
 * 接口文档：
 * - POST   /agent/context-messages          创建队列消息
 * - PATCH  /agent/context-messages/{id}     更新 pending 消息
 * - DELETE /agent/context-messages/{id}     删除 pending 消息
 *
 * 职责：
 * - 发起 HTTP 请求并处理状态码
 * - 成功/失败均通过 NzMessage 给用户反馈
 * - 不解析响应体数据（状态由 WS 事件 ContextMessageCreated/Deleted 驱动）
 */

import { Injectable } from '@angular/core';
import { HttpClientService } from '../core/httpClient.service';
import { NzMessageService } from 'ng-zorro-antd/message';
import { environment } from '../../../environments/environment';
import { firstValueFrom } from 'rxjs';

const CONTEXT_MESSAGES_URL = `${environment.serverHost}/agent/context-messages`;

@Injectable({
  providedIn: 'root',
})
export class ContextMessageService {
  constructor(
    private http: HttpClientService,
    private message: NzMessageService,
  ) {}

  /**
   * 创建上下文消息（HTTP POST）。
   * 成功后不直接操作 Store，等待 WS ContextMessageCreated 事件确认。
   *
   * @returns true 表示请求成功（201），false 表示失败
   */
  async createContextMessage(params: {
    sessionId: string;
    runId: string;
    content: string;
    messageType?: 'text' | 'json' | 'event';
  }): Promise<boolean> {
    try {
      await firstValueFrom(
        this.http.postRaw(CONTEXT_MESSAGES_URL, {
          session_id: params.sessionId,
          run_id: params.runId,
          content: params.content,
          message_type: params.messageType ?? 'text',
        }),
      );
      return true;
    } catch (err) {
      const msg = this.extractErrorMessage(err, '发送失败');
      this.message.error(msg);
      return false;
    }
  }

  /**
   * 删除 pending 上下文消息（HTTP DELETE）。
   * 成功后不直接操作 Store，等待 WS ContextMessageDeleted 事件确认。
   * 已消费消息删除会返回 400，届时显示服务端错误。
   *
   * @returns true 表示请求成功（204），false 表示失败
   */
  async deleteContextMessage(id: number, sessionId: string): Promise<boolean> {
    try {
      await firstValueFrom(
        this.http.delete(`${CONTEXT_MESSAGES_URL}/${id}?session_id=${sessionId}`),
      );
      return true;
    } catch (err) {
      const msg = this.extractErrorMessage(err, '删除失败');
      this.message.error(msg);
      return false;
    }
  }

  /**
   * 更新 pending 上下文消息内容（HTTP PATCH）。
   * 成功后不直接操作 Store，等待 WS ContextMessageUpdated 事件确认。
   */
  async updateContextMessage(id: number, sessionId: string, content: string): Promise<boolean> {
    try {
      await firstValueFrom(
        this.http.patch(
          `${CONTEXT_MESSAGES_URL}/${id}`,
          { session_id: sessionId, content, message_type: 'text' },
        ),
      );
      return true;
    } catch (err) {
      const msg = this.extractErrorMessage(err, '修改失败');
      this.message.error(msg);
      return false;
    }
  }

  private extractErrorMessage(err: unknown, fallback: string): string {
    if (!err || typeof err !== 'object') return fallback;
    const error = err as Record<string, unknown>;
    // HTTP 400 服务端返回数组形如 ["已消费消息不允许删除"]
    const body = error['error'];
    if (Array.isArray(body) && body.length > 0 && typeof body[0] === 'string') {
      return body[0];
    }
    if (body && typeof body === 'object') {
      const detail = (body as Record<string, unknown>)['detail'];
      if (typeof detail === 'string') return detail;
    }
    const statusText = error['statusText'];
    if (typeof statusText === 'string' && statusText) return statusText;
    return fallback;
  }
}
