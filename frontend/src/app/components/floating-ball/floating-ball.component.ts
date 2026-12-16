import { Component, OnInit, OnDestroy, NgZone, ElementRef, inject } from '@angular/core';
import { Subject, fromEvent, merge } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { LiveStreamPanelStore, LiveStreamItem, StreamItemState, liveStreamNewItem$ } from '../../services/live-stream/live-stream-panel.store';

/** 气泡通知项 */
interface BubbleItem {
  id: number;
  message: string;
  visible: boolean;
}

const DRAG_THRESHOLD = 4;
const PANEL_WIDTH = 300;
const PANEL_HEIGHT = 400;
const BALL_SIZE = 64;
const EDGE_GAP = 16;

@Component({
  selector: 'app-floating-ball',
  templateUrl: './floating-ball.component.html',
  styleUrls: ['./floating-ball.component.less'],
})
export class FloatingBallComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private dragEnd$ = new Subject<void>();

  readonly store = inject(LiveStreamPanelStore);

  private zone = inject(NgZone);
  private el = inject(ElementRef<HTMLElement>);

  dragging = false;
  posX = 0;
  posY = 0;

  private startX = 0;
  private startY = 0;
  private initialLeft = 0;
  private initialTop = 0;
  private hasMoved = false;
  private anchorEl: HTMLElement | null = null;

  bubbles: BubbleItem[] = [];
  private bubbleIdSeq = 0;
  private readonly BUBBLE_DURATION = 5000;
  private readonly BUBBLE_MAX = 5;

  expanded = false;

  constructor() {}

  ngOnInit(): void {
    this.setInitialPosition();
    this.bindHostEvents();
    this.watchStream();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /* ========================================
     位置计算
     ======================================== */

  private setInitialPosition(): void {
    this.posX = window.innerWidth - BALL_SIZE - 32;
    // Im 球默认贴底（高 79、底边距 32），直播球叠在它上方
    this.posY = window.innerHeight - BALL_SIZE - 32 - 79 - 20;
  }

  get bubbleFlip(): boolean {
    return this.posX < window.innerWidth / 2;
  }

  get stackUp(): boolean {
    return this.posY > window.innerHeight / 2;
  }

  /* ========================================
     监听 store 新流 → 触发气泡通知
     ======================================== */

  private watchStream(): void {
    liveStreamNewItem$
      .pipe(takeUntil(this.destroy$))
      .subscribe(() => {
        this.showNotification('收到新的直播推流消息');
      });
  }

  /* ========================================
     拖拽
     ======================================== */

  private bindHostEvents(): void {
    const anchor = this.el.nativeElement.querySelector('.floating-ball__anchor') as HTMLElement;
    if (!anchor) return;
    this.anchorEl = anchor;

    fromEvent<MouseEvent>(anchor, 'mousedown')
      .pipe(takeUntil(this.destroy$))
      .subscribe((e) => this.onDragStart(e.clientX, e.clientY));

    fromEvent<TouchEvent>(anchor, 'touchstart')
      .pipe(takeUntil(this.destroy$))
      .subscribe((e) => {
        const touch = e.touches[0];
        if (touch) this.onDragStart(touch.clientX, touch.clientY);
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
    this.zone.runOutsideAngular(() => this.bindDocumentDrag());
  }

  private bindDocumentDrag(): void {
    this.dragEnd$ = new Subject<void>();

    merge(
      fromEvent<MouseEvent>(document, 'mousemove').pipe(takeUntil(this.dragEnd$)),
      fromEvent<TouchEvent>(document, 'touchmove').pipe(takeUntil(this.dragEnd$))
    ).subscribe((e) => {
      const cx = e instanceof MouseEvent ? e.clientX : (e as TouchEvent).touches[0]?.clientX ?? 0;
      const cy = e instanceof MouseEvent ? e.clientY : (e as TouchEvent).touches[0]?.clientY ?? 0;
      this.updatePosition(cx, cy);
    });

    merge(fromEvent(document, 'mouseup'), fromEvent(document, 'touchend'))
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

    const size = this.expanded ? PANEL_WIDTH : BALL_SIZE;
    const maxX = window.innerWidth - size - EDGE_GAP;
    const maxY = window.innerHeight - (this.expanded ? PANEL_HEIGHT : BALL_SIZE) - EDGE_GAP;
    this.posX = Math.min(maxX, Math.max(EDGE_GAP, this.initialLeft + dx));
    this.posY = Math.min(maxY, Math.max(EDGE_GAP, this.initialTop + dy));
    if (this.anchorEl) {
      this.anchorEl.style.left = `${this.posX}px`;
      this.anchorEl.style.top = `${this.posY}px`;
    }
  }

  private onDragEnd(): void {
    this.dragging = false;
    this.dragEnd$.next();
    this.dragEnd$.complete();
    document.body.style.userSelect = '';
    document.body.style.webkitUserSelect = '';
    this.zone.run(() => {
      if (!this.hasMoved && !this.expanded) {
        this.expand();
      }
    });
  }

  /* ========================================
     展开 / 收起
     ======================================== */

  /** 展开前保存球的坐标，收起时还原 */
  private ballPosX = 0;
  private ballPosY = 0;

  private expand(): void {
    this.ballPosX = this.posX;
    this.ballPosY = this.posY;

    if (this.posX + PANEL_WIDTH > window.innerWidth - EDGE_GAP) {
      this.posX = window.innerWidth - PANEL_WIDTH - EDGE_GAP;
    }
    if (this.posY + PANEL_HEIGHT > window.innerHeight - EDGE_GAP) {
      this.posY = window.innerHeight - PANEL_HEIGHT - EDGE_GAP;
    }
    if (this.anchorEl) {
      this.anchorEl.style.left = `${this.posX}px`;
      this.anchorEl.style.top = `${this.posY}px`;
    }
    this.expanded = true;
  }

  collapse(): void {
    this.posX = this.ballPosX;
    this.posY = this.ballPosY;
    if (this.anchorEl) {
      this.anchorEl.style.left = `${this.posX}px`;
      this.anchorEl.style.top = `${this.posY}px`;
    }
    this.expanded = false;
  }

  /* ========================================
     直播窗口开关（快捷面板按钮）
     ======================================== */

  toggleLivePanel(): void {
    this.store.setPanelVisible(!this.store.panelVisible());
  }

  /** 点击流条目：打开直播窗口并切到对应 tab */
  openStreamInPanel(stream: string): void {
    this.store.setPanelVisible(true);
    this.store.setActiveStreamId(stream);
  }

  /* ========================================
     气泡通知
     ======================================== */

  showNotification(message: string): void {
    const item: BubbleItem = { id: ++this.bubbleIdSeq, message, visible: true };
    this.bubbles = [item, ...this.bubbles];

    if (this.bubbles.length > this.BUBBLE_MAX) {
      this.bubbles = this.bubbles.slice(0, this.BUBBLE_MAX);
    }

    setTimeout(() => this.dismissBubble(item.id), this.BUBBLE_DURATION);
  }

  private dismissBubble(id: number): void {
    const idx = this.bubbles.findIndex((b) => b.id === id);
    if (idx < 0) return;

    const updated = [...this.bubbles];
    updated[idx] = { ...updated[idx], visible: false };
    this.bubbles = updated;

    setTimeout(() => {
      this.bubbles = this.bubbles.filter((b) => b.id !== id);
    }, 300);
  }

  onBubbleClick(id: number): void {
    this.dismissBubble(id);
  }

  trackById(_: number, item: BubbleItem): number {
    return item.id;
  }

  streamTrackBy(_: number, item: LiveStreamItem): string {
    return item.stream;
  }

  shortId(stream: string): string {
    return stream.slice(-6);
  }

  stateLabel(state: StreamItemState): string {
    return state === 'live' ? '直播' : state === 'video' ? '录像' : '中断';
  }
}
