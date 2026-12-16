import {
  AfterViewInit,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  NgZone,
  OnDestroy,
} from '@angular/core';
import { Subject, fromEvent, merge } from 'rxjs';
import { debounceTime, takeUntil } from 'rxjs/operators';
import { EXTERNAL_URLS, getImProductName, openExternalUrl } from '@config/app.config.helpers';

const DRAG_THRESHOLD = 4;
const EDGE_GAP = 12;

/**
 * 全局 Im 助手悬浮球（可拖动；点击交互后续再接）。
 */
@Component({
  selector: 'app-im-float-ball',
  templateUrl: './im-float-ball.component.html',
  styleUrls: ['./im-float-ball.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ImFloatBallComponent implements AfterViewInit, OnDestroy {
  readonly imName = getImProductName();
  dragging = false;
  /** 球在屏幕右侧时气泡在左；球在左侧时气泡在右 */
  tipOnLeft = true;

  private destroy$ = new Subject<void>();
  private dragEnd$ = new Subject<void>();
  private posX = 0;
  private posY = 0;
  /** 归一化比例（0–1），用于窗口缩放/缩放时保持相对位置 */
  private ratioX = 0;
  private ratioY = 0;
  private startX = 0;
  private startY = 0;
  private initialLeft = 0;
  private initialTop = 0;
  private hasMoved = false;

  constructor(
    private el: ElementRef<HTMLElement>,
    private zone: NgZone,
    private cdr: ChangeDetectorRef
  ) {}

  ngAfterViewInit(): void {
    this.captureInitialPosition();
    this.bindPointerEvents();
    fromEvent(window, 'resize')
      .pipe(debounceTime(50), takeUntil(this.destroy$))
      .subscribe(() => this.restoreFromRatio());
  }

  ngOnDestroy(): void {
    this.dragEnd$.next();
    this.dragEnd$.complete();
    this.destroy$.next();
    this.destroy$.complete();
    document.body.style.userSelect = '';
    document.body.style.webkitUserSelect = '';
  }

  private hostEl(): HTMLElement {
    return this.el.nativeElement;
  }

  private captureInitialPosition(): void {
    const rect = this.hostEl().getBoundingClientRect();
    this.posX = rect.left;
    this.posY = rect.top;
    this.applyPosition();
  }

  private applyPosition(): void {
    const host = this.hostEl();
    host.style.left = `${this.posX}px`;
    host.style.top = `${this.posY}px`;
    host.style.right = 'auto';
    host.style.bottom = 'auto';
    this.saveRatio();
    this.syncTipSide();
  }

  /** 将当前位置归一化为视口比例，供窗口尺寸变化时还原相对位置 */
  private saveRatio(): void {
    const host = this.hostEl();
    const w = host.offsetWidth || 88;
    const h = host.offsetHeight || 79;
    const maxX = Math.max(1, window.innerWidth - w);
    const maxY = Math.max(1, window.innerHeight - h);
    this.ratioX = Math.min(1, Math.max(0, this.posX / maxX));
    this.ratioY = Math.min(1, Math.max(0, this.posY / maxY));
  }

  private syncTipSide(): void {
    const host = this.hostEl();
    const ballCenterX = this.posX + (host.offsetWidth || 88) / 2;
    const next = ballCenterX >= window.innerWidth / 2;
    if (next === this.tipOnLeft) return;
    this.tipOnLeft = next;
    this.cdr.markForCheck();
  }

  private bindPointerEvents(): void {
    const host = this.hostEl();
    fromEvent<MouseEvent>(host, 'mousedown')
      .pipe(takeUntil(this.destroy$))
      .subscribe((e) => {
        if (e.button !== 0) return;
        e.preventDefault();
        this.onDragStart(e.clientX, e.clientY);
      });

    fromEvent<TouchEvent>(host, 'touchstart')
      .pipe(takeUntil(this.destroy$))
      .subscribe((e) => {
        const touch = e.touches[0];
        if (!touch) return;
        this.onDragStart(touch.clientX, touch.clientY);
      });

    fromEvent<KeyboardEvent>(host, 'keydown')
      .pipe(takeUntil(this.destroy$))
      .subscribe((e) => {
        if (e.key !== 'Enter' && e.key !== ' ') return;
        e.preventDefault();
        this.openImRobot();
      });
  }

  private onDragStart(clientX: number, clientY: number): void {
    this.dragging = true;
    this.hasMoved = false;
    this.startX = clientX;
    this.startY = clientY;
    this.initialLeft = this.posX;
    this.initialTop = this.posY;
    document.body.style.userSelect = 'none';
    document.body.style.webkitUserSelect = 'none';
    this.cdr.markForCheck();
    this.zone.runOutsideAngular(() => this.bindDocumentDrag());
  }

  private bindDocumentDrag(): void {
    this.dragEnd$ = new Subject<void>();

    merge(
      fromEvent<MouseEvent>(document, 'mousemove'),
      fromEvent<TouchEvent>(document, 'touchmove', { passive: false })
    )
      .pipe(takeUntil(this.dragEnd$))
      .subscribe((e) => {
        if (e instanceof TouchEvent) {
          e.preventDefault();
        }
        const cx = e instanceof MouseEvent ? e.clientX : e.touches[0]?.clientX ?? 0;
        const cy = e instanceof MouseEvent ? e.clientY : e.touches[0]?.clientY ?? 0;
        this.updatePosition(cx, cy);
      });

    merge(fromEvent(document, 'mouseup'), fromEvent(document, 'touchend'), fromEvent(document, 'touchcancel'))
      .pipe(takeUntil(this.dragEnd$))
      .subscribe(() => this.onDragEnd());
  }

  private updatePosition(cx: number, cy: number): void {
    const dx = cx - this.startX;
    const dy = cy - this.startY;
    if (Math.abs(dx) > DRAG_THRESHOLD || Math.abs(dy) > DRAG_THRESHOLD) {
      this.hasMoved = true;
    }
    if (!this.hasMoved) return;

    this.posX = this.initialLeft + dx;
    this.posY = this.initialTop + dy;
    this.clampToViewport();
  }

  private clampToViewport(): void {
    const host = this.hostEl();
    const w = host.offsetWidth || 88;
    const h = host.offsetHeight || 79;
    const maxX = Math.max(EDGE_GAP, window.innerWidth - w - EDGE_GAP);
    const maxY = Math.max(EDGE_GAP, window.innerHeight - h - EDGE_GAP);
    this.posX = Math.min(maxX, Math.max(EDGE_GAP, this.posX));
    this.posY = Math.min(maxY, Math.max(EDGE_GAP, this.posY));
    this.applyPosition();
  }

  /** 窗口缩放/缩放时按归一化比例还原相对位置 */
  private restoreFromRatio(): void {
    const host = this.hostEl();
    const w = host.offsetWidth || 88;
    const h = host.offsetHeight || 79;
    const maxX = Math.max(EDGE_GAP, window.innerWidth - w - EDGE_GAP);
    const maxY = Math.max(EDGE_GAP, window.innerHeight - h - EDGE_GAP);
    this.posX = Math.min(maxX, Math.max(EDGE_GAP, this.ratioX * (window.innerWidth - w)));
    this.posY = Math.min(maxY, Math.max(EDGE_GAP, this.ratioY * (window.innerHeight - h)));
    this.applyPosition();
  }

  private onDragEnd(): void {
    this.dragEnd$.next();
    this.dragEnd$.complete();
    document.body.style.userSelect = '';
    document.body.style.webkitUserSelect = '';
    this.zone.run(() => {
      this.dragging = false;
      this.cdr.markForCheck();
      if (!this.hasMoved) {
        this.openImRobot();
      }
    });
  }

  private openImRobot(): void {
    openExternalUrl(EXTERNAL_URLS.im.floatBall, 'noopener,noreferrer');
  }
}
