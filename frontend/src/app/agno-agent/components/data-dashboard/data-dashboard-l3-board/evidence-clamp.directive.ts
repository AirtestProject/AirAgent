import { AfterViewChecked, Directive, ElementRef, OnDestroy, signal, Input } from '@angular/core';

/**
 * evidence 文本「4 行截断」真实溢出测量指令。
 *
 * 按钮显隐以「渲染后是否真的被截断」（scrollHeight > clientHeight）为准，
 * 而不是字符数阈值——同字符数在不同容器宽度下换行行数不同，字符阈值会误判。
 *
 * 用法：挂在收起态带 `--clamped`（line-clamp）的文本元素上，
 * `[expanded]` 绑定展开态；按钮 `*ngIf` 读取 `truncated()`。
 */
@Directive({
  selector: '[appEvidenceClamp]',
  exportAs: 'appEvidenceClamp',
})
export class EvidenceClampDirective implements AfterViewChecked, OnDestroy {
  /** 是否处于展开态（展开时保留上次截断结论，按钮继续显示「收起」） */
  @Input() expanded = false;

  /** 收起态下文本是否真的被截断 */
  readonly truncated = signal(false);

  private rafId: number | null = null;

  constructor(private el: ElementRef<HTMLElement>) {}

  ngAfterViewChecked(): void {
    // 每轮变更检测后合并到下一帧异步测量：写 signal 发生在 CD 之后，避免 ExpressionChanged 错误
    if (this.rafId !== null) return;
    this.rafId = requestAnimationFrame(() => {
      this.rafId = null;
      this.measure();
    });
  }

  ngOnDestroy(): void {
    if (this.rafId !== null) {
      cancelAnimationFrame(this.rafId);
      this.rafId = null;
    }
  }

  private measure(): void {
    if (this.expanded) return;
    const el = this.el.nativeElement;
    this.truncated.set(el.scrollHeight > el.clientHeight + 1);
  }
}
