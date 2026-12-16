import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  Input,
  NgZone,
  OnDestroy,
} from '@angular/core';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';

@Component({
  selector: 'app-agno-tooltip',
  templateUrl: './agno-tooltip.component.html',
  styleUrls: ['./agno-tooltip.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AgnoTooltipComponent implements OnDestroy {
  @Input() tooltipTitle: string | null | undefined;
  @Input() placement = 'top';
  @Input() stopClickPropagation = false;

  private mobileMediaQuery = window.matchMedia(MOBILE_MEDIA_QUERY);
  isMobile = this.mobileMediaQuery.matches;
  isOpen = false;

  constructor(private cdr: ChangeDetectorRef, private ngZone: NgZone) {
    this.mobileMediaQuery.addEventListener('change', this.onMobileChange);
  }

  ngOnDestroy(): void {
    this.mobileMediaQuery.removeEventListener('change', this.onMobileChange);
    this.detachDocumentClose();
  }

  private readonly onMobileChange = (e: MediaQueryListEvent): void => {
    this.isMobile = e.matches;
    if (!this.isMobile) {
      this.isOpen = false;
      this.detachDocumentClose();
      this.cdr.markForCheck();
    }
  };

  /** 该组件会在列表/表格里成百实例化（如 L3 看板明细表），曾用 @HostListener('document:click')
   * 让「每个实例」都常驻一个 document 级监听——哪怕它从没打开过。生产环境数据量大时实例数可到几百，
   * 任意一次点击都要挨个过一遍这些监听器的 Zone 调度，实测单次点击主线程卡 1s+。
   * 改成「只在真正打开（移动端点开气泡）那一刻才挂监听，关闭/销毁就立刻摘掉」，常态下零监听、零开销；
   * 且挂载时 runOutsideAngular，避免每次点击都强制进 zone 触发变更检测。 */
  private readonly onDocumentClose = (): void => {
    this.detachDocumentClose();
    this.ngZone.run(() => {
      this.isOpen = false;
      this.cdr.markForCheck();
    });
  };

  private attachDocumentClose(): void {
    this.ngZone.runOutsideAngular(() => {
      document.addEventListener('click', this.onDocumentClose);
    });
  }

  private detachDocumentClose(): void {
    document.removeEventListener('click', this.onDocumentClose);
  }

  handleClick(event: Event): void {
    if (this.stopClickPropagation || this.isMobile) {
      event.stopPropagation();
    }
    if (!this.isMobile) return;
    this.isOpen = !this.isOpen;
    if (this.isOpen) this.attachDocumentClose();
    else this.detachDocumentClose();
    this.cdr.markForCheck();
  }
}
