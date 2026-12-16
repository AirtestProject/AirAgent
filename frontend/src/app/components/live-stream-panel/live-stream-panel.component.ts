import {
  AfterViewInit,
  Component,
  OnInit,
  OnDestroy,
  NgZone,
  ElementRef,
  ViewChild,
  ViewChildren,
  QueryList,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  inject,
  effect,
} from '@angular/core';
import { DomSanitizer, SafeResourceUrl } from '@angular/platform-browser';
import { CdkDragDrop, moveItemInArray } from '@angular/cdk/drag-drop';
import { Subject, fromEvent, merge } from 'rxjs';
import { takeUntil, filter } from 'rxjs/operators';
import {
  LiveStreamPanelStore,
  LiveStreamItem,
  LiveDisplayMode,
  liveStreamNewItem$,
} from '../../services/live-stream/live-stream-panel.store';
import { TaskInfoStreamService } from '../../services/live-stream/task-info-stream.service';

const PANEL_DEFAULT_WIDTH = 520;
/** 内容区 360 + header 48 */
const PANEL_DEFAULT_HEIGHT = 408;
const PANEL_MIN_WIDTH = 360;
const PANEL_MIN_HEIGHT = 280;
const EDGE_GAP = 16;
const DRAG_THRESHOLD = 4;

@Component({
  selector: 'app-live-stream-panel',
  templateUrl: './live-stream-panel.component.html',
  styleUrls: ['./live-stream-panel.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class LiveStreamPanelComponent implements OnInit, AfterViewInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private dragEnd$ = new Subject<void>();
  private resizeEnd$ = new Subject<void>();

  readonly store = inject(LiveStreamPanelStore);
  private zone = inject(NgZone);
  private el = inject(ElementRef<HTMLElement>);
  private sanitizer = inject(DomSanitizer);
  private cdr = inject(ChangeDetectorRef);
  private taskInfoStream = inject(TaskInfoStreamService);

  readonly whepHostSrc: SafeResourceUrl;

  @ViewChild('tabbarScroll') tabbarScrollRef?: ElementRef<HTMLDivElement>;
  showTabScrollLeft = false;
  showTabScrollRight = false;
  private tabbarResizeObserver?: ResizeObserver;
  private readonly tabbarScrollStep = 140;

  /** 仅追加、按当前 session 管理的 iframe DOM 顺序 */
  stableStreams: LiveStreamItem[] = [];

  /** 视觉排序映射：stream → CSS order 值 */
  slotOrderMap = new Map<string, number>();

  /**
   * iframe 已发出 ready（可安全 postMessage）。
   * session 切换 / 离开 live 时清理，避免 iframe 重建后无法再次 init。
   */
  private readyFrames = new Set<string>();

  /**
   * 已成功发出带 liveStreamUrl 的 init（才会触发 WHEP POST）。
   * 注意：不能在 URL 尚未就绪时提前标记，否则会永久跳过 init → 黑屏且无 /rtc/v1/whep 请求。
   */
  private initializedFrames = new Set<string>();

  /** tab 模式 unmute 状态 */
  activeUnmuted = false;

  /** stack 模式自定义拖拽 —— 正在拖拽的 stream */
  /** 当前最大化显示的 stream（null = 无最大化） */
  maximizedStream: string | null = null;

  /** stack 拖拽进行中 → iframe pointer-events:none 防止吞 mouse events */
  stackSortDragging = false;

  /* ========================================
     tab 栏 CDK 排序（仅标签，不含 iframe）
     ======================================== */

  onTabDrop(event: CdkDragDrop<LiveStreamItem[]>): void {
    const current = [...this.store.visibleStreams()];
    moveItemInArray(current, event.previousIndex, event.currentIndex);
    this.store.reorder(current.map((s) => s.stream));
    requestAnimationFrame(() => this.checkTabbarScrollButtons());
  }

  onTabbarScroll(): void {
    this.checkTabbarScrollButtons();
  }

  scrollTabbar(direction: -1 | 1): void {
    const el = this.tabbarScrollRef?.nativeElement;
    if (!el) return;
    el.scrollBy({ left: direction * this.tabbarScrollStep, behavior: 'smooth' });
    window.setTimeout(() => this.checkTabbarScrollButtons(), 280);
  }

  private checkTabbarScrollButtons(): void {
    const el = this.tabbarScrollRef?.nativeElement;
    if (!el || this.store.displayMode() !== 'tab') {
      if (this.showTabScrollLeft || this.showTabScrollRight) {
        this.showTabScrollLeft = false;
        this.showTabScrollRight = false;
        this.cdr.markForCheck();
      }
      return;
    }
    const { scrollLeft, scrollWidth, clientWidth } = el;
    const nextLeft = scrollLeft > 1;
    const nextRight = scrollLeft < scrollWidth - clientWidth - 1;
    if (nextLeft !== this.showTabScrollLeft || nextRight !== this.showTabScrollRight) {
      this.showTabScrollLeft = nextLeft;
      this.showTabScrollRight = nextRight;
      this.cdr.markForCheck();
    }
  }

  private ensureTabbarResizeObserver(): void {
    const el = this.tabbarScrollRef?.nativeElement;
    if (!el) return;
    if (this.tabbarResizeObserver) {
      this.tabbarResizeObserver.disconnect();
    }
    this.tabbarResizeObserver = new ResizeObserver(() => {
      this.checkTabbarScrollButtons();
    });
    this.tabbarResizeObserver.observe(el);
  }

  /* ========================================
     stack 模式 CDK 排序
     DOM 搬移 → iframe 重载 → 清 initializedFrames → (load) 重新 init → WHEP 重连
     ======================================== */

  onStackDragStarted(): void {
    this.stackSortDragging = true;
    this.cdr.markForCheck();
  }

  onStackDrop(event: CdkDragDrop<LiveStreamItem[]>): void {
    this.stackSortDragging = false;

    if (event.previousIndex === event.currentIndex) {
      this.cdr.markForCheck();
      return;
    }

    // 清除受影响区间内所有 live iframe 的初始化记录
    // Angular *ngFor trackBy 仍会移动 DOM → iframe 重载 → ready/load 重新 init
    const minIdx = Math.min(event.previousIndex, event.currentIndex);
    const maxIdx = Math.max(event.previousIndex, event.currentIndex);
    this.stableStreams
      .slice(minIdx, maxIdx + 1)
      .forEach((s) => {
        this.readyFrames.delete(s.stream);
        this.initializedFrames.delete(s.stream);
      });

    // 同步更新 stableStreams 顺序（CDK 需要数据层也变化才能正确动画）
    const stable = [...this.stableStreams];
    moveItemInArray(stable, event.previousIndex, event.currentIndex);
    this.stableStreams = stable;

    const storeArr = [...this.store.streams()];
    moveItemInArray(storeArr, event.previousIndex, event.currentIndex);
    this.store.reorder(storeArr.map((s) => s.stream));

    this.cdr.markForCheck();
  }
  dragging = false;
  resizing = false;
  posX = 0;
  posY = 0;
  panelWidthPx = PANEL_DEFAULT_WIDTH;
  panelHeightPx = PANEL_DEFAULT_HEIGHT;
  private startX = 0;
  private startY = 0;
  private initialLeft = 0;
  private initialTop = 0;
  private initialWidth = 0;
  private initialHeight = 0;
  private hasMoved = false;
  private anchorEl: HTMLElement | null = null;

  @ViewChildren('liveFrame') liveFrames!: QueryList<ElementRef<HTMLIFrameElement>>;

  constructor() {
    this.whepHostSrc = this.sanitizer.bypassSecurityTrustResourceUrl('/assets/whep-player-host.html');

    // streams 变化时更新 slotOrderMap（CSS order）
    effect(() => {
      const streams = this.store.streams();
      const map = new Map<string, number>();
      streams.forEach((s, i) => map.set(s.stream, i));
      this.slotOrderMap = map;
      this.cdr.markForCheck();
    });

    // tab 数量 / 顺序变化后重新检测是否超框
    effect(() => {
      this.store.visibleStreams();
      this.store.displayMode();
      requestAnimationFrame(() => this.checkTabbarScrollButtons());
    });
  }

  ngAfterViewInit(): void {
    this.ensureTabbarResizeObserver();
    this.checkTabbarScrollButtons();
  }

  ngOnInit(): void {
    this.setInitialPosition();
    this.anchorEl = this.el.nativeElement.querySelector('.live-panel__anchor') as HTMLElement;
    this.bindFrameMessages();
    this.bindStableStreams();
    fromEvent<KeyboardEvent>(document, 'keydown')
      .pipe(
        takeUntil(this.destroy$),
        filter((e) => e.key === 'Escape' && this.maximizedStream !== null)
      )
      .subscribe(() => {
        this.maximizedStream = null;
        this.showFullscreenHint = false;
        if (this.fullscreenHintTimer !== null) {
          clearTimeout(this.fullscreenHintTimer);
          this.fullscreenHintTimer = null;
        }
        this.cdr.markForCheck();
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    this.dragEnd$.next();
    this.dragEnd$.complete();
    this.resizeEnd$.next();
    this.resizeEnd$.complete();
    this.tabbarResizeObserver?.disconnect();
    this.tabbarResizeObserver = undefined;
    if (this.fullscreenHintTimer !== null) clearTimeout(this.fullscreenHintTimer);
  }

  /* ========================================
     stableStreams — 只追加，永不重排
     ======================================== */

  private bindStableStreams(): void {
    liveStreamNewItem$.pipe(takeUntil(this.destroy$)).subscribe((stream) => {
      const item = this.store.streams().find((s) => s.stream === stream);
      if (!item) return;

      // 如果 stableStreams 里有来自其他 session 的旧数据，先断开 WHEP 再清空
      if (this.stableStreams.some((s) => s.sessionId !== item.sessionId)) {
        // 通知旧 live iframe 断开 WebRTC 连接，释放资源
        this.stableStreams
          .filter((s) => s.state === 'live')
          .forEach((s) => this.sendToFrame(s.stream, 'disconnect', {}));
        this.stableStreams = [];
        this.readyFrames.clear();
        this.initializedFrames.clear();
      }

      if (!this.stableStreams.some((s) => s.stream === stream)) {
        this.stableStreams = [...this.stableStreams, item];
        this.cdr.markForCheck();
      }
    });

    // state 变化（live→video / live→error）时同步 stableStreams 中的 item（不改顺序）
    // 离开 live 态前显式断开 WHEP，避免重连（满足"不重连直播流"要求）
    this.taskInfoStream.changed$.pipe(takeUntil(this.destroy$)).subscribe((stream) => {
      const updated = this.store.streams().find((s) => s.stream === stream);
      if (!updated) return;
      const idx = this.stableStreams.findIndex((s) => s.stream === stream);
      if (idx < 0) return;
      const prev = this.stableStreams[idx];
      if (prev.state === 'live' && updated.state !== 'live') {
        this.sendToFrame(stream, 'disconnect', {});
        // iframe 将被 *ngIf 销毁；清标记以便再次进入 live 时能重新 init → 发 WHEP
        this.readyFrames.delete(stream);
        this.initializedFrames.delete(stream);
      }
      const next = [...this.stableStreams];
      next[idx] = { ...updated };
      this.stableStreams = next;
      this.cdr.markForCheck();

      // URL 晚到 / iframe 已 ready 但尚未 init：补发，避免黑屏且 Network 无 whep POST
      if (updated.state === 'live') {
        this.tryInitFrame(stream);
      }
    });
  }

  /* ========================================
     尺寸 / 位置
     ======================================== */

  private maxPanelWidth(): number {
    return Math.max(PANEL_MIN_WIDTH, window.innerWidth - EDGE_GAP * 2);
  }

  private maxPanelHeight(): number {
    return Math.max(PANEL_MIN_HEIGHT, window.innerHeight - EDGE_GAP * 2);
  }

  private clampPanelSize(width: number, height: number): { width: number; height: number } {
    return {
      width: Math.min(this.maxPanelWidth(), Math.max(PANEL_MIN_WIDTH, Math.round(width))),
      height: Math.min(this.maxPanelHeight(), Math.max(PANEL_MIN_HEIGHT, Math.round(height))),
    };
  }

  private clampPanelPosition(): void {
    const maxX = Math.max(EDGE_GAP, window.innerWidth - this.panelWidthPx - EDGE_GAP);
    const maxY = Math.max(EDGE_GAP, window.innerHeight - this.panelHeightPx - EDGE_GAP);
    this.posX = Math.min(maxX, Math.max(EDGE_GAP, this.posX));
    this.posY = Math.min(maxY, Math.max(EDGE_GAP, this.posY));
    if (this.anchorEl) {
      this.anchorEl.style.left = `${this.posX}px`;
      this.anchorEl.style.top = `${this.posY}px`;
    }
  }

  private applyPanelSizeToDom(): void {
    if (!this.anchorEl) return;
    this.anchorEl.style.width = `${this.panelWidthPx}px`;
    this.anchorEl.style.height = `${this.panelHeightPx}px`;
  }

  private setInitialPosition(): void {
    this.posX = EDGE_GAP;
    this.posY = Math.round((window.innerHeight - this.panelHeightPx) / 2);
  }

  /* ========================================
     窗口拖拽（header 区域）
     ======================================== */

  onDragStart(clientX: number, clientY: number): void {
    if (this.resizing) return;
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
      .subscribe(() => this.onWindowDragEnd());
  }

  private updatePosition(cx: number, cy: number): void {
    if (!this.dragging) return;
    const dx = cx - this.startX;
    const dy = cy - this.startY;
    if (Math.abs(dx) > DRAG_THRESHOLD || Math.abs(dy) > DRAG_THRESHOLD) {
      this.hasMoved = true;
    }
    if (!this.hasMoved) return;
    const maxX = Math.max(EDGE_GAP, window.innerWidth - this.panelWidthPx - EDGE_GAP);
    const maxY = Math.max(EDGE_GAP, window.innerHeight - this.panelHeightPx - EDGE_GAP);
    this.posX = Math.min(maxX, Math.max(EDGE_GAP, this.initialLeft + dx));
    this.posY = Math.min(maxY, Math.max(EDGE_GAP, this.initialTop + dy));
    if (this.anchorEl) {
      this.anchorEl.style.left = `${this.posX}px`;
      this.anchorEl.style.top = `${this.posY}px`;
    }
  }

  private onWindowDragEnd(): void {
    this.dragging = false;
    this.dragEnd$.next();
    this.dragEnd$.complete();
    document.body.style.userSelect = '';
    document.body.style.webkitUserSelect = '';
    this.zone.run(() => this.cdr.markForCheck());
  }

  /* ========================================
     窗口缩放（右下角把手）
     ======================================== */

  onResizeStart(event: MouseEvent | TouchEvent): void {
    event.preventDefault();
    event.stopPropagation();
    if (this.dragging) return;

    const point = event instanceof MouseEvent
      ? { x: event.clientX, y: event.clientY }
      : { x: event.touches[0]?.clientX ?? 0, y: event.touches[0]?.clientY ?? 0 };

    this.resizing = true;
    this.startX = point.x;
    this.startY = point.y;
    this.initialWidth = this.panelWidthPx;
    this.initialHeight = this.panelHeightPx;
    document.body.style.userSelect = 'none';
    document.body.style.webkitUserSelect = 'none';
    document.body.style.cursor = 'nwse-resize';
    this.cdr.markForCheck();
    this.zone.runOutsideAngular(() => this.bindDocumentResize());
  }

  private bindDocumentResize(): void {
    this.resizeEnd$ = new Subject<void>();
    merge(
      fromEvent<MouseEvent>(document, 'mousemove').pipe(takeUntil(this.resizeEnd$)),
      fromEvent<TouchEvent>(document, 'touchmove').pipe(takeUntil(this.resizeEnd$))
    ).subscribe((e) => {
      const cx = e instanceof MouseEvent ? e.clientX : (e as TouchEvent).touches[0]?.clientX ?? 0;
      const cy = e instanceof MouseEvent ? e.clientY : (e as TouchEvent).touches[0]?.clientY ?? 0;
      this.updateResize(cx, cy);
    });
    merge(fromEvent(document, 'mouseup'), fromEvent(document, 'touchend'))
      .pipe(takeUntil(this.resizeEnd$))
      .subscribe(() => this.onResizeEnd());
  }

  private updateResize(cx: number, cy: number): void {
    if (!this.resizing) return;
    const next = this.clampPanelSize(
      this.initialWidth + (cx - this.startX),
      this.initialHeight + (cy - this.startY)
    );
    // 右下角缩放：不越过视口右/下边界
    const maxW = Math.max(PANEL_MIN_WIDTH, window.innerWidth - this.posX - EDGE_GAP);
    const maxH = Math.max(PANEL_MIN_HEIGHT, window.innerHeight - this.posY - EDGE_GAP);
    this.panelWidthPx = Math.min(next.width, maxW);
    this.panelHeightPx = Math.min(next.height, maxH);
    this.applyPanelSizeToDom();
  }

  private onResizeEnd(): void {
    this.resizing = false;
    this.resizeEnd$.next();
    this.resizeEnd$.complete();
    document.body.style.userSelect = '';
    document.body.style.webkitUserSelect = '';
    document.body.style.cursor = '';
    this.zone.run(() => {
      this.clampPanelPosition();
      this.checkTabbarScrollButtons();
      this.cdr.markForCheck();
    });
  }

  /* ========================================
     面板操作
     ======================================== */

  showFullscreenHint = false;
  private fullscreenHintTimer: ReturnType<typeof setTimeout> | null = null;

  toggleMaximize(stream: string): void {
    const entering = this.maximizedStream !== stream;
    this.maximizedStream = entering ? stream : null;
    if (entering) {
      this.showFullscreenHint = true;
      this.cdr.markForCheck();
      if (this.fullscreenHintTimer !== null) clearTimeout(this.fullscreenHintTimer);
      this.fullscreenHintTimer = setTimeout(() => {
        this.showFullscreenHint = false;
        this.fullscreenHintTimer = null;
        this.cdr.markForCheck();
      }, 3000);
    } else {
      this.showFullscreenHint = false;
      if (this.fullscreenHintTimer !== null) {
        clearTimeout(this.fullscreenHintTimer);
        this.fullscreenHintTimer = null;
      }
    }
  }

  close(): void {
    this.store.setPanelVisible(false);
  }

  toggleMode(): void {
    const next: LiveDisplayMode = this.store.displayMode() === 'tab' ? 'stack' : 'tab';
    this.store.setDisplayMode(next);
    // 切换模式保留用户缩放尺寸，仅把窗口钳回视口
    this.clampPanelPosition();
    requestAnimationFrame(() => {
      this.ensureTabbarResizeObserver();
      this.checkTabbarScrollButtons();
    });
    this.cdr.markForCheck();
  }

  selectTab(stream: string): void {
    if (this.store.activeStreamId() === stream) return;
    this.muteFrame(this.store.activeStreamId());
    this.activeUnmuted = false;
    this.store.setActiveStreamId(stream);
  }

  toggleMute(): void {
    const stream = this.store.activeStreamId();
    if (!stream) return;
    this.activeUnmuted = !this.activeUnmuted;
    this.sendToFrame(stream, 'setMuted', { muted: !this.activeUnmuted });
  }

  /* ========================================
     iframe 管理
     ======================================== */

  /**
   * 监听 whep-player-host 的 ready（与 OBS 播放器一致）。
   * 仅靠 (load) 时，若 load 早于 URL 就绪会永久跳过 init；ready + changed$ 可补发。
   */
  private bindFrameMessages(): void {
    this.zone.runOutsideAngular(() => {
      fromEvent<MessageEvent>(window, 'message')
        .pipe(takeUntil(this.destroy$))
        .subscribe((event) => {
          if (event.origin !== window.location.origin) return;
          const data = event.data as { type?: string } | null;
          if (!data || data.type !== 'ready') return;

          const stream = this.findStreamByFrameWindow(event.source);
          if (!stream) return;

          this.zone.run(() => {
            this.readyFrames.add(stream);
            this.tryInitFrame(stream);
          });
        });
    });
  }

  /** iframe load 兜底：文档已加载时也尝试 init（ready 可能已先到） */
  onFrameLoad(_frame: HTMLIFrameElement, stream: string): void {
    this.tryInitFrame(stream);
  }

  /**
   * 仅在具备 liveStreamUrl + contentWindow 时发送 init。
   * 只有 iframe 已 ready 时才写入 initializedFrames，避免 load 阶段 postMessage 丢失后被永久跳过。
   */
  private tryInitFrame(stream: string): void {
    if (!stream || this.initializedFrames.has(stream)) return;

    const data = this.taskInfoStream.getState(stream);
    if (!data?.liveStreamUrl || data.error || data.videoUrl) return;

    const item = this.stableStreams.find((s) => s.stream === stream);
    if (!item || item.state !== 'live') return;

    const frame = this.findFrame(stream);
    const win = frame?.contentWindow;
    if (!win) return;

    win.postMessage(
      { action: 'init', payload: { streamUrl: data.liveStreamUrl, muted: true, autoConnect: true } },
      window.location.origin
    );

    // ready 未确认前不落盘：后续 ready / changed$ 仍可补发
    if (this.readyFrames.has(stream)) {
      this.initializedFrames.add(stream);
    }
  }

  private findStreamByFrameWindow(source: MessageEventSource | null): string | null {
    if (!source) return null;
    const frames = this.liveFrames?.toArray() ?? [];
    for (const ref of frames) {
      if (ref.nativeElement.contentWindow === source) {
        return ref.nativeElement.dataset['streamId'] ?? null;
      }
    }
    return null;
  }

  private sendToFrame(stream: string | null, action: string, payload: Record<string, unknown>): void {
    if (!stream) return;
    const frame = this.findFrame(stream);
    frame?.contentWindow?.postMessage({ action, payload }, window.location.origin);
  }

  private muteFrame(stream: string | null): void {
    if (!stream) return;
    this.sendToFrame(stream, 'setMuted', { muted: true });
  }

  private findFrame(stream: string): HTMLIFrameElement | null {
    const frames = this.liveFrames?.toArray() ?? [];
    return frames.find((ref) => ref.nativeElement.dataset['streamId'] === stream)?.nativeElement ?? null;
  }

  /* ========================================
     模板工具
     ======================================== */

  trackByStream(_: number, item: LiveStreamItem): string {
    return item.stream;
  }

  shortId(stream: string): string {
    return stream.slice(-6);
  }
}
