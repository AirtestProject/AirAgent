import { Injectable } from '@angular/core';
import {
  HttpErrorResponse,
  HttpEvent,
  HttpHandler,
  HttpInterceptor,
  HttpParams,
  HttpRequest,
  HttpResponse,
} from '@angular/common/http';
import { Observable } from 'rxjs';
import { tap } from 'rxjs/operators';
import { FeedbackHttpTrailService } from './feedback-http-trail.service';

/**
 * 统一拦截 HttpClient 请求，写入最近 10 条 HTTP 队列。
 * 排除 rundetail（/agent/chat-session/runs）。
 */
@Injectable()
export class FeedbackHttpTrailInterceptor implements HttpInterceptor {
  constructor(private trail: FeedbackHttpTrailService) {}

  intercept(req: HttpRequest<unknown>, next: HttpHandler): Observable<HttpEvent<unknown>> {
    if (!this.trail.shouldRecord(req.urlWithParams || req.url)) {
      return next.handle(req);
    }

    const startedAt = Date.now();
    const at = new Date().toISOString();
    const method = (req.method || 'GET').toUpperCase();
    const url = req.urlWithParams || req.url;
    const params = serializeParams(req.params);
    const body = req.body;

    return next.handle(req).pipe(
      tap({
        next: (event) => {
          if (!(event instanceof HttpResponse)) return;
          try {
            this.trail.record({
              at,
              method,
              url,
              params,
              body,
              status: event.status,
              ok: event.ok,
              durationMs: Date.now() - startedAt,
              response: event.body,
            });
          } catch {
            // 记录失败不能挡住业务请求
          }
        },
        error: (err: unknown) => {
          try {
            const httpErr = err instanceof HttpErrorResponse ? err : null;
            this.trail.record({
              at,
              method,
              url,
              params,
              body,
              status: httpErr?.status ?? null,
              ok: false,
              durationMs: Date.now() - startedAt,
              response: httpErr?.error,
              error: httpErr?.message || String(err),
            });
          } catch {
            // ignore
          }
        },
      }),
    );
  }
}

function serializeParams(params: HttpParams | undefined): Record<string, string> | undefined {
  if (!params || !params.keys().length) return undefined;
  const out: Record<string, string> = {};
  for (const key of params.keys()) {
    const all = params.getAll(key);
    out[key] = all && all.length > 1 ? all.join(',') : (params.get(key) ?? '');
  }
  return out;
}
