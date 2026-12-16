import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { Observable, of, Subject } from 'rxjs';
import { tap } from 'rxjs/operators';

export type HelpDocTabKey =
  | 'qa-platform-intro'
  | 'spec-analysis'
  | 'knowledge-transform'
  | 'testcase-gen'
  | 'test-agent'
  | 'bug-agent'
  | 'dev-guide'
  | 'integration-doc';

/** 帮助文档 Markdown 资源路径；文档内的邮箱等占位符由配置注入后解析 */
const HELP_DOC_MARKDOWN_PATH_MAP: Record<HelpDocTabKey, string> = {
  'qa-platform-intro': 'assets/help-doc-template.md',
  'spec-analysis': 'assets/helpDocs/spec-analysis.md',
  'knowledge-transform': 'assets/helpDocs/kbAgent.md',
  'testcase-gen': 'assets/helpDocs/testcaseGen.md',
  'test-agent': 'assets/helpDocs/testAgent.md',
  'bug-agent': 'assets/helpDocs/bugAgent.md',
  'dev-guide': 'assets/helpDocs/devGuide.md',
  'integration-doc': 'assets/helpDocs/PlatformAccess.md',
};

@Injectable({
  providedIn: 'root',
})
export class AgentHelpDocService {
  private readonly openHelpDocSubject = new Subject<HelpDocTabKey>();
  /** 已解析的文档文本缓存，避免切换 Tab 时重复请求 */
  private readonly markdownCache = new Map<HelpDocTabKey, string>();

  constructor(private http: HttpClient) {}

  get openHelpDoc$(): Observable<HelpDocTabKey> {
    return this.openHelpDocSubject.asObservable();
  }

  requestOpenHelpDoc(tab: HelpDocTabKey): void {
    this.openHelpDocSubject.next(tab);
  }

  getMarkdownPath(tab: HelpDocTabKey): string {
    return HELP_DOC_MARKDOWN_PATH_MAP[tab];
  }

  /** 加载帮助文档。 */
  loadMarkdown(tab: HelpDocTabKey): Observable<string> {
    const cached = this.markdownCache.get(tab);
    if (cached !== undefined) {
      return of(cached);
    }
    return this.http.get(this.getMarkdownPath(tab), { responseType: 'text' }).pipe(
      tap((markdown) => this.markdownCache.set(tab, markdown))
    );
  }
}
