import { Component, Input, OnChanges, OnDestroy, OnInit, SimpleChanges } from '@angular/core';
import { DomSanitizer, SafeHtml } from '@angular/platform-browser';
import { ChatMessageFile } from '@domain/chat-file';

/**
 * HTML 文件安全在线预览组件。
 *
 * 渲染策略：
 * 使用 srcdoc 渲染传入的 HTML content 字符串。
 * 调用方负责在传入前完成图片路径替换（将相对路径替换为带签名的完整 URL）。
 *
 * 安全防护策略（多层纵深防御）：
 *
 * 1. **XSS 防护** — sandbox="allow-scripts"（无 allow-same-origin）：
 *    - 脚本可执行内联代码（图表、动画等），但 origin 为 null
 *    - 无法访问宿主页面 Cookie/Storage/DOM
 *
 * 2. **点击劫持防护** —
 *    - 不设置 allow-top-navigation：阻止子页面跳转父窗口
 *    - 不设置 allow-popups：阻止弹窗钓鱼
 *
 * 3. **钓鱼攻击防护** —
 *    - 不设置 allow-forms：阻止表单提交
 *    - 不设置 allow-popups：阻止新窗口
 */
@Component({
  selector: 'app-resource-preview-html',
  templateUrl: './resource-preview-html.component.html',
  styleUrls: ['./resource-preview-html.component.less']
})
export class ResourcePreviewHtmlComponent implements OnInit, OnChanges, OnDestroy {
  @Input() file!: ChatMessageFile;

  loading = true;
  error = '';
  /** 使用 srcdoc 方式渲染 */
  iframeSrcdoc: SafeHtml | null = null;
  /** 安全提示可见性 */
  securityBadgeVisible = true;

  /** 内容大小限制：10MB，防止内存炸弹 */
  private readonly MAX_CONTENT_SIZE = 10 * 1024 * 1024;

  private loadSeq = 0;

  constructor(private sanitizer: DomSanitizer) {}

  ngOnInit(): void {
    this.loadHtml();
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (!changes['file']) return;
    if (changes['file'].firstChange) return;
    this.loadHtml();
  }

  ngOnDestroy(): void {
    this.loadSeq++;
  }

  private loadHtml(): void {
    const seq = ++this.loadSeq;
    this.error = '';
    this.loading = true;
    this.iframeSrcdoc = null;

    const content = this.file?.content;
    if (content != null && content.length > 0) {
      if (seq !== this.loadSeq) return;
      if (!this.validateContentSize(content)) return;
      this.buildSafeSrcdoc(content);
      this.loading = false;
      return;
    }

    if (seq !== this.loadSeq) return;
    this.loading = false;
    this.error = '无法加载 HTML 文件：缺少内容';
  }

  /**
   * 构建安全的 srcdoc 内容。
   *
   * 安全措施：
   * 1. 注入 CSP meta 标签 — 允许 https 图片加载
   * 2. 使用 srcdoc（null origin）— 与宿主完全跨域隔离
   * 3. 移除危险标签 — <meta http-equiv="refresh"> 等自动跳转
   * 4. <base target="_self"> — 防止导航劫持
   */
  private buildSafeSrcdoc(rawHtml: string): void {
    let safeHtml = this.sanitizeMetaTags(rawHtml);

    const cspMeta = this.buildCspMeta();
    const baseTarget = '<base target="_self">';

    if (/<head[^>]*>/i.test(safeHtml)) {
      safeHtml = safeHtml.replace(
        /(<head[^>]*>)/i,
        `$1\n${cspMeta}\n${baseTarget}\n`
      );
    } else if (/<html[^>]*>/i.test(safeHtml)) {
      safeHtml = safeHtml.replace(
        /(<html[^>]*>)/i,
        `$1\n<head>\n${cspMeta}\n${baseTarget}\n</head>\n`
      );
    } else {
      safeHtml = `<head>\n${cspMeta}\n${baseTarget}\n</head>\n${safeHtml}`;
    }

    this.iframeSrcdoc = this.sanitizer.bypassSecurityTrustHtml(safeHtml);
  }

  /**
   * 构建 Content-Security-Policy meta 标签。
   * 允许 https 图片加载（图片已由调用方替换为带签名的完整 URL）。
   */
  private buildCspMeta(): string {
    const directives: string[] = [
      "default-src 'none'",
      "script-src 'unsafe-inline'",
      "style-src 'unsafe-inline'",
      "img-src data: blob: https:",
      "font-src data:",
      "media-src data: blob: https:",
      "connect-src 'none'",
      "frame-src 'none'",
      "object-src 'none'",
      "form-action 'none'"
    ];

    return `<meta http-equiv="Content-Security-Policy" content="${directives.join('; ')}">`;
  }

  /**
   * 移除危险的 meta 标签：
   * - http-equiv="refresh"：阻止自动跳转
   * - http-equiv="set-cookie"：阻止 cookie 操作
   */
  private sanitizeMetaTags(html: string): string {
    return html.replace(
      /<meta\s+[^>]*http-equiv\s*=\s*["'](refresh|set-cookie)["'][^>]*>/gi,
      '<!-- [安全过滤: meta 标签已移除] -->'
    );
  }

  /** 校验内容大小，防止内存炸弹 */
  private validateContentSize(content: string): boolean {
    if (content.length > this.MAX_CONTENT_SIZE) {
      this.error = '文件过大，无法安全预览（限制 10MB）';
      this.loading = false;
      return false;
    }
    return true;
  }
}
