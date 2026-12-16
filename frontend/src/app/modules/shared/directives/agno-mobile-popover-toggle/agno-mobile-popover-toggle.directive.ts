import {
  Directive,
  EventEmitter,
  HostListener,
  Injectable,
  NgZone,
  OnDestroy,
  Optional,
  Output,
  Self,
} from '@angular/core';
import { NzPopoverDirective } from 'ng-zorro-antd/popover';
import { MOBILE_MEDIA_QUERY } from '@domain/layout/layout.constants';

/**
 * 移动端 nz-popover 手动开合注册表（全页面单例）：
 * 同一时刻只允许一个移动端 popover 打开（互斥），且仅在「有 popover 处于打开态」时
 * 才挂 document click 监听、用完即摘，避免大量实例常驻全局监听拖慢每次点击。
 */
@Injectable({ providedIn: 'root' })
export class AgnoMobilePopoverToggleRegistry {
  private current: AgnoMobilePopoverToggleDirective | null = null;

  private readonly onDocumentClick = (event: Event): void => {
    // 点击落在 popover overlay（挂在 body 下的 CDK 容器）内不算外部点击
    const target = event.target as HTMLElement | null;
    if (target?.closest?.('.cdk-overlay-container')) return;
    const current = this.current;
    if (!current) return;
    // 监听挂在 zone 外：仅确需关闭时才显式进 zone 触发一次变更检测
    this.ngZone.run(() => current.closeByOutsideClick());
  };

  constructor(private readonly ngZone: NgZone) {}

  open(target: AgnoMobilePopoverToggleDirective): void {
    if (this.current && this.current !== target) this.current.closeByOutsideClick();
    this.current = target;
    this.ngZone.runOutsideAngular(() => {
      document.addEventListener('click', this.onDocumentClick);
    });
  }

  close(target: AgnoMobilePopoverToggleDirective): void {
    if (this.current !== target) return;
    this.current = null;
    document.removeEventListener('click', this.onDocumentClick);
  }
}

/**
 * nz-popover 移动端「点开 / 再点关」行为（项目标准模式，沉淀自 l3 看板 / 数字员工页）。
 *
 * 用法：与 `nz-popover` 放在同一元素上，并保持模板绑定
 * `[nzPopoverTrigger]="isMobile ? null : 'hover'"`（移动端禁用原生触发，交给本指令接管）。
 * 开合状态变化（含外部点击关闭、切回桌面、互斥关闭）通过 `(agnoOpenChange)` 通知宿主，
 * 桌面 hover 展示仍走 nz-popover 原生 trigger，不受本指令影响。
 */
@Directive({
  selector: '[agnoMobilePopoverToggle]',
})
export class AgnoMobilePopoverToggleDirective implements OnDestroy {
  /** 移动端手动开合状态变化；桌面 hover 开合不经过这里 */
  @Output() readonly agnoOpenChange = new EventEmitter<boolean>();

  private readonly mobileMq = window.matchMedia(MOBILE_MEDIA_QUERY);
  isMobile = this.mobileMq.matches;
  private opened = false;

  constructor(
    @Optional() @Self() private readonly popover: NzPopoverDirective | null,
    private readonly registry: AgnoMobilePopoverToggleRegistry,
  ) {
    this.mobileMq.addEventListener('change', this.onMqChange);
  }

  ngOnDestroy(): void {
    this.mobileMq.removeEventListener('change', this.onMqChange);
    if (this.opened) this.close();
  }

  private readonly onMqChange = (e: MediaQueryListEvent): void => {
    this.isMobile = e.matches;
    // 切回桌面：关掉手动打开的气泡，交还 hover 触发
    if (!this.isMobile && this.opened) this.close();
  };

  /** 元素点击：stopPropagation 与既有行为对齐；桌面端无副作用（hover 驱动），移动端开/关气泡 */
  @HostListener('click', ['$event'])
  onClick(event: Event): void {
    event.stopPropagation();
    if (!this.isMobile || !this.popover) return;
    if (this.opened) {
      this.close();
      return;
    }
    this.opened = true;
    this.registry.open(this);
    this.popover.show();
    this.agnoOpenChange.emit(true);
  }

  closeByOutsideClick(): void {
    if (!this.opened) return;
    this.close();
  }

  private close(): void {
    this.opened = false;
    this.registry.close(this);
    this.popover?.hide();
    this.agnoOpenChange.emit(false);
  }
}
