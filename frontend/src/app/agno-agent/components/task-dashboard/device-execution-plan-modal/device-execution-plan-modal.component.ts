import {
  AfterViewInit,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  HostListener,
  Inject,
  OnDestroy,
  OnInit,
  Optional,
  ViewChild,
  effect,
  inject,
} from '@angular/core';
import { NZ_MODAL_DATA, NzModalRef } from 'ng-zorro-antd/modal';
import { Subject, takeUntil } from 'rxjs';
import { TestAgentExecutionService } from '../../../../services/task-dashboard/test-agent-execution.service';
import { TestAgentExecutionStore } from '../../../store/test-agent-execution.store';
import { buildTestAgentSessionUrl, EXTERNAL_URLS, hasConfiguredUrl, openExternalUrl } from '@config/app.config.helpers';
import {
  DevicePlanView,
  DeviceTestPlan,
  MindNode,
  TestCase,
  ZOOM_MAX,
  ZOOM_MIN,
  ZOOM_STEP_BUTTON,
  ZOOM_STEP_WHEEL,
} from './device-execution-plan.types';
import { MindTreeExpandedState } from './mind-tree-expanded-state';

/** 弹窗外部传入参数（通过 NzModalService.create 的 nzData） */
export interface DeviceExecutionPlanModalData {
  /** 关联的 ChatSession session_id（=== qa_agent_session_id） */
  sessionId: string;
}

/**
 * 设备执行计划弹窗
 *
 * 内部两视图：
 * - list   设备 + 用例列表（按 device_id 分组）
 * - detail 单个用例的执行思维导图（左侧 sidebar 列表 + 右侧 mind-tree）
 *
 * 数据来源：TestAgentExecutionStore（signalStore）
 *  - 列表：WS subscribe → TestAgentExecutionList event → store.applyExecutionList
 *  - 详情：HTTP getRaw + WS TestAgentStart 推送均会回填 detail
 *  - 实时：TestAgentStep / TestAgentEnd 推送自动更新节点状态
 *
 * 关闭策略：
 * - Esc / mask 不关闭（NzModalRef 配置项）
 * - 仅头部右上角自绘 X 按钮可关闭
 * - 详情视图的"返回"按钮只切回列表视图，不关闭弹窗
 */
@Component({
  selector: 'app-device-execution-plan-modal',
  templateUrl: './device-execution-plan-modal.component.html',
  styleUrls: ['./device-execution-plan-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
  // 组件级 provider：思维导图节点的展开状态在弹窗实例间隔离，关闭重开重置
  providers: [MindTreeExpandedState],
})
export class DeviceExecutionPlanModalComponent implements OnInit, OnDestroy, AfterViewInit {
  /**
   * 关联的 ChatSession session_id（=== qa_agent_session_id）
   * 通过 NzModalService.create 的 nzData 传入；@Optional 兜底以便单独渲染时不报错
   */
  private readonly sessionId: string | null;

  /** 当前视图 */
  view: DevicePlanView = 'list';
  readonly canOpenTestAgent = hasConfiguredUrl(EXTERNAL_URLS.testAgent.origin);

  /** sidebar 中折叠的设备组 id 集合（默认全部展开） */
  collapsedDevices = new Set<string>();

  /** 思维导图画布元素引用（用于拖拽平移 + 缩放计算） */
  @ViewChild('mindCanvas') mindCanvasRef?: ElementRef<HTMLElement>;
  /** 缩放包装层引用（尺寸 = 内容自然尺寸 × zoom，撑开 viewport scrollWidth/Height） */
  @ViewChild('mindmapWrapper') mindmapWrapperRef?: ElementRef<HTMLElement>;
  /** mindmap 内容引用（应用 transform: scale） */
  @ViewChild('mindmapEl') mindmapElRef?: ElementRef<HTMLElement>;

  /** 用例详情全屏状态 */
  isFullscreen = false;

  /** 缩放比例（1 = 100%，范围 ZOOM_MIN–ZOOM_MAX） */
  zoomLevel = 1;

  /** 内容自然尺寸（不受 transform 影响，由 ResizeObserver 维护） */
  private naturalWidth = 0;
  private naturalHeight = 0;
  /** 监听 mindmap 内容尺寸变化（节点展开/折叠 / 树切换） */
  private resizeObserver?: ResizeObserver;

  /** 拖拽平移状态 */
  private isPanning = false;
  private panStart = { x: 0, y: 0, scrollLeft: 0, scrollTop: 0 };

  /**
   * TestAgent 执行记录全局 store（signalStore 工厂返回类，
   * 不能作为构造函数 DI 类型 token，使用 inject() 字段方式）
   */
  readonly store = inject(TestAgentExecutionStore);

  private readonly destroy$ = new Subject<void>();

  constructor(
    private modalRef: NzModalRef,
    private cdr: ChangeDetectorRef,
    private elementRef: ElementRef<HTMLElement>,
    private testAgentExecutionService: TestAgentExecutionService,
    @Optional() @Inject(NZ_MODAL_DATA) modalData?: DeviceExecutionPlanModalData
  ) {
    this.sessionId = modalData?.sessionId ?? null;

    // OnPush + 模板用 getter 间接读 signal —— signal 变更不会自动触发组件 CD
    // 显式 effect 监听 store 关键 signal 变更，主动 markForCheck 让模板重渲染
    effect(() => {
      // 读这些 signal 注册依赖
      this.store.devicePlans();
      this.store.activeCaseId();
      this.store.activeCaseDetail();
      this.store.activeDeviceName();
      this.store.loading();
      this.store.loadError();
      this.store.activeDetailLoading();
      this.store.activeDetailError();
      this.cdr.markForCheck();
    });
  }

  ngOnInit(): void {
    if (this.sessionId) {
      this.testAgentExecutionService.subscribeSession(this.sessionId);
    } else {
      console.warn('[DevicePlanModal] sessionId 未传入，无法订阅 TestAgent 执行记录');
    }
  }

  ngAfterViewInit(): void {
    // mindmapEl 在 *ngIf="activeCaseDetail" 控制下出现/消失；
    // 实际启动 observer 在 scheduleObserveContent 中按需触发
  }

  ngOnDestroy(): void {
    this.stopObservingContent();
    // 关闭弹窗时取消订阅，避免后台累积事件 + 释放 store 状态
    this.testAgentExecutionService.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ---------------------------------------------------------------------------
  // 视图状态查询（template 直接调 store signal）
  // ---------------------------------------------------------------------------

  get devicePlans(): DeviceTestPlan[] {
    return this.store.devicePlans();
  }

  get activeCaseId(): string | null {
    return this.store.activeCaseId();
  }

  get activeCase(): TestCase | undefined {
    return this.store.activeCase();
  }

  get activeCaseDetail(): MindNode | undefined {
    return this.store.activeCaseDetail();
  }

  get activeDeviceName(): string {
    return this.store.activeDeviceName();
  }

  get loading(): boolean {
    return this.store.loading();
  }

  get loadError(): string | null {
    return this.store.loadError();
  }

  get activeDetailLoading(): boolean {
    return this.store.activeDetailLoading();
  }

  get activeDetailError(): string | null {
    return this.store.activeDetailError();
  }

  // ---------------------------------------------------------------------------
  // 缩放派生（template binding）
  // ---------------------------------------------------------------------------

  /** 缩放百分比（圆整后展示） */
  get zoomPercent(): number {
    return Math.round(this.zoomLevel * 100);
  }

  get canZoomIn(): boolean {
    return this.zoomLevel < ZOOM_MAX - 1e-3;
  }

  get canZoomOut(): boolean {
    return this.zoomLevel > ZOOM_MIN + 1e-3;
  }

  // ---------------------------------------------------------------------------
  // 视图切换
  // ---------------------------------------------------------------------------

  /** 列表视图：点击用例卡片 → 切到详情 */
  openDetail(testCase: TestCase): void {
    this.store.setActiveCaseId(testCase.id);
    this.view = 'detail';
    this.ensureDetailLoaded(testCase);
    this.cdr.markForCheck();
    // mindmap *ngIf 在下一轮 CD 后挂载 → 等 DOM 后启动 observer + 居中
    this.scheduleObserveContent();
    this.recenterCanvas(false);
  }

  /** 详情视图：← 返回到列表 */
  backToList(): void {
    this.view = 'list';
    this.stopObservingContent();
    this.cdr.markForCheck();
  }

  /** 详情视图：sidebar 切换其它用例（不切回列表） */
  selectCaseInSidebar(testCase: TestCase): void {
    this.store.setActiveCaseId(testCase.id);
    this.ensureDetailLoaded(testCase);
    this.cdr.markForCheck();
    // 切换 case 后内容树替换，需重新观测 + 居中
    this.scheduleObserveContent();
    this.recenterCanvas(true);
  }

  /**
   * 确保用例详情已加载：
   * - 已有 detail（来自 TestAgentStart 推送）：跳过
   * - 缺 detail 但有 dbId（列表项）：HTTP 拉取
   * - 缺 detail 且无 dbId：跳过（运行期新启动用例必有 TestAgentStart 推送 detail）
   */
  private ensureDetailLoaded(testCase: TestCase): void {
    if (testCase.detail) return;
    if (!testCase.dbId) return;
    this.testAgentExecutionService
      .loadDetail(testCase.id, testCase.dbId)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.cdr.markForCheck();
          // HTTP 详情到达后内容刚渲染，重新观测 + 居中
          this.scheduleObserveContent();
          this.recenterCanvas(true);
        },
        error: () => this.cdr.markForCheck(),
      });
  }

  /**
   * 把思维导图画布滚到几何中心
   *
   * 时机：
   * - 进入详情视图 / 切换 case / 详情加载完成
   * - 重置缩放后
   *
   * @param smooth 是否平滑滚动（用户主动触发用 true；自动触发可选）
   */
  recenterCanvas(smooth = true): void {
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        const viewport = this.mindCanvasRef?.nativeElement;
        if (!viewport) return;
        const targetLeft = (viewport.scrollWidth - viewport.clientWidth) / 2;
        const targetTop = (viewport.scrollHeight - viewport.clientHeight) / 2;
        if (smooth) {
          try {
            viewport.scrollTo({ left: targetLeft, top: targetTop, behavior: 'smooth' });
          } catch {
            viewport.scrollLeft = targetLeft;
            viewport.scrollTop = targetTop;
          }
        } else {
          viewport.scrollLeft = targetLeft;
          viewport.scrollTop = targetTop;
        }
      });
    });
  }

  // ---------------------------------------------------------------------------
  // 缩放（xmind 习惯）
  // ---------------------------------------------------------------------------

  /**
   * Ctrl + 鼠标滚轮缩放，以鼠标位置为中心（xmind 标志性交互）
   *
   * - 普通滚轮（无 ctrlKey/metaKey）：放行，让 viewport 自然滚动
   * - Ctrl + 滚轮：preventDefault，按 deltaY 方向缩放
   * - 焦点跟随：保持鼠标指向的内容坐标在缩放前后视口位置不变
   */
  onCanvasWheel(event: WheelEvent): void {
    if (!event.ctrlKey && !event.metaKey) return;
    event.preventDefault();
    const factor = event.deltaY < 0 ? ZOOM_STEP_WHEEL : 1 / ZOOM_STEP_WHEEL;
    this.applyZoomAt(this.zoomLevel * factor, event.clientX, event.clientY);
  }

  /** 放大（视口中心为锚） */
  zoomIn(): void {
    if (!this.canZoomIn) return;
    this.applyZoomAtCenter(this.zoomLevel * ZOOM_STEP_BUTTON);
  }

  /** 缩小（视口中心为锚） */
  zoomOut(): void {
    if (!this.canZoomOut) return;
    this.applyZoomAtCenter(this.zoomLevel / ZOOM_STEP_BUTTON);
  }

  /** 重置到 100% 并居中 */
  resetZoom(): void {
    this.applyZoomAtCenter(1);
    this.recenterCanvas(true);
  }

  /**
   * 适合屏幕：缩放到内容刚好填满 viewport（不放大，仅缩到适合）
   */
  fitToScreen(): void {
    const viewport = this.mindCanvasRef?.nativeElement;
    if (!viewport || this.naturalWidth === 0 || this.naturalHeight === 0) return;
    const fitW = (viewport.clientWidth - 32) / this.naturalWidth;
    const fitH = (viewport.clientHeight - 32) / this.naturalHeight;
    const fit = Math.min(fitW, fitH, 1); // 不放大，最多 1
    this.applyZoomAtCenter(fit);
    this.recenterCanvas(true);
  }

  /** 用视口中心做锚点应用缩放 */
  private applyZoomAtCenter(targetZoom: number): void {
    const viewport = this.mindCanvasRef?.nativeElement;
    if (!viewport) return;
    const rect = viewport.getBoundingClientRect();
    const cx = rect.left + viewport.clientWidth / 2;
    const cy = rect.top + viewport.clientHeight / 2;
    this.applyZoomAt(targetZoom, cx, cy);
  }

  /**
   * 以指定屏幕坐标为锚点应用缩放，并补偿 scroll 让锚点逻辑坐标不变
   *
   * @param targetZoom 目标缩放比例（会被 clamp）
   * @param clientX    锚点屏幕 X
   * @param clientY    锚点屏幕 Y
   */
  private applyZoomAt(targetZoom: number, clientX: number, clientY: number): void {
    const viewport = this.mindCanvasRef?.nativeElement;
    if (!viewport) return;
    const newZoom = this.clampZoom(targetZoom);
    if (Math.abs(newZoom - this.zoomLevel) < 1e-3) return;

    const rect = viewport.getBoundingClientRect();
    const px = clientX - rect.left; // 锚点在 viewport 内的 x
    const py = clientY - rect.top;
    // 锚点在内容自身坐标系中的位置（不受 wrapper offset 影响，因为 wrapper 在 viewport 左上角）
    const contentX = (viewport.scrollLeft + px) / this.zoomLevel;
    const contentY = (viewport.scrollTop + py) / this.zoomLevel;

    this.zoomLevel = newZoom;
    this.applyWrapperSize();

    // 焦点跟随：缩放后 contentX*newZoom 应仍位于 px 处
    viewport.scrollLeft = contentX * newZoom - px;
    viewport.scrollTop = contentY * newZoom - py;

    this.cdr.markForCheck();
  }

  private clampZoom(z: number): number {
    return Math.min(ZOOM_MAX, Math.max(ZOOM_MIN, z));
  }

  // ---------------------------------------------------------------------------
  // 内容尺寸观测（ResizeObserver）— mindmap 出现 / 节点展开折叠时同步 wrapper
  // ---------------------------------------------------------------------------

  /** 计划在下一帧启动 observer（mindmap 由 *ngIf 控制，需要等 DOM 渲染） */
  private scheduleObserveContent(): void {
    requestAnimationFrame(() => {
      requestAnimationFrame(() => this.startObservingContent());
    });
  }

  private startObservingContent(): void {
    this.stopObservingContent();
    const el = this.mindmapElRef?.nativeElement;
    if (!el) return;
    this.resizeObserver = new ResizeObserver(() => {
      this.updateNaturalSize();
      this.applyWrapperSize();
    });
    this.resizeObserver.observe(el);
    this.updateNaturalSize();
    this.applyWrapperSize();
  }

  private stopObservingContent(): void {
    this.resizeObserver?.disconnect();
    this.resizeObserver = undefined;
  }

  private updateNaturalSize(): void {
    const el = this.mindmapElRef?.nativeElement;
    if (!el) return;
    // scrollWidth/Height 反映 layout（不受 transform 影响）
    this.naturalWidth = el.scrollWidth;
    this.naturalHeight = el.scrollHeight;
  }

  private applyWrapperSize(): void {
    const wrapper = this.mindmapWrapperRef?.nativeElement;
    if (!wrapper) return;
    wrapper.style.width = this.naturalWidth * this.zoomLevel + 'px';
    wrapper.style.height = this.naturalHeight * this.zoomLevel + 'px';
  }

  // ---------------------------------------------------------------------------
  // 键盘快捷键（Ctrl + +/-/0）
  // ---------------------------------------------------------------------------

  @HostListener('document:keydown', ['$event'])
  onKeyDown(event: KeyboardEvent): void {
    if (this.view !== 'detail') return;
    if (!event.ctrlKey && !event.metaKey) return;
    // 仅当 modal 处于活跃状态（fullscreenElement 包含 modal 或 modal 在 DOM 顶层）才响应
    // 简化：因 view==='detail' 已收敛，且键带修饰符，冲突概率低
    if (event.key === '=' || event.key === '+') {
      event.preventDefault();
      this.zoomIn();
    } else if (event.key === '-' || event.key === '_') {
      event.preventDefault();
      this.zoomOut();
    } else if (event.key === '0') {
      event.preventDefault();
      this.resetZoom();
    }
  }

  /** 重试列表加载 */
  retryLoadList(): void {
    if (!this.sessionId) return;
    this.testAgentExecutionService.subscribeSession(this.sessionId);
  }

  /** 重试详情加载 */
  retryLoadDetail(): void {
    const c = this.activeCase;
    if (!c || !c.dbId) return;
    this.ensureDetailLoaded({ ...c, detail: undefined });
  }

  /** sidebar 折叠/展开某个设备 */
  toggleDeviceCollapse(deviceId: string, event: MouseEvent): void {
    event.stopPropagation();
    if (this.collapsedDevices.has(deviceId)) {
      this.collapsedDevices.delete(deviceId);
    } else {
      this.collapsedDevices.add(deviceId);
    }
    this.cdr.markForCheck();
  }

  isDeviceCollapsed(deviceId: string): boolean {
    return this.collapsedDevices.has(deviceId);
  }

  openTestAgentLink(testCaseId: string, event: MouseEvent): void {
    event.stopPropagation();
    openExternalUrl(buildTestAgentSessionUrl(testCaseId), 'noopener,noreferrer');
  }

  /** 关闭整个弹窗 */
  close(): void {
    this.modalRef.close();
  }

  // ---------------------------------------------------------------------------
  // 全屏 / 拖拽（保持原实现）
  // ---------------------------------------------------------------------------

  /**
   * 切换用例详情全屏：调用浏览器原生 Fullscreen API。
   */
  toggleFullscreen(): void {
    const modalEl = this.elementRef.nativeElement.closest('.ant-modal') as HTMLElement | null;
    if (!modalEl) return;

    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    } else {
      modalEl.requestFullscreen().catch((err) => {
        console.warn('[DevicePlan] requestFullscreen 失败:', err);
      });
    }
  }

  @HostListener('document:fullscreenchange')
  onFullscreenChange(): void {
    this.isFullscreen = !!document.fullscreenElement;
    this.cdr.markForCheck();
  }

  /**
   * 思维导图画布拖拽平移
   */
  onCanvasMouseDown(event: MouseEvent): void {
    if (event.button !== 0) return;
    const target = event.target as HTMLElement;
    if (target.closest('.mind-node__label, button, a, input, [role="button"]')) {
      return;
    }
    const el = this.mindCanvasRef?.nativeElement;
    if (!el) return;

    this.isPanning = true;
    this.panStart = {
      x: event.clientX,
      y: event.clientY,
      scrollLeft: el.scrollLeft,
      scrollTop: el.scrollTop,
    };
    el.classList.add('is-panning');
    event.preventDefault();
  }

  @HostListener('document:mousemove', ['$event'])
  onDocumentMouseMove(event: MouseEvent): void {
    if (!this.isPanning) return;
    const el = this.mindCanvasRef?.nativeElement;
    if (!el) return;
    const dx = event.clientX - this.panStart.x;
    const dy = event.clientY - this.panStart.y;
    el.scrollLeft = this.panStart.scrollLeft - dx;
    el.scrollTop = this.panStart.scrollTop - dy;
  }

  @HostListener('document:mouseup')
  @HostListener('document:mouseleave')
  onDocumentMouseUp(): void {
    if (!this.isPanning) return;
    this.isPanning = false;
    this.mindCanvasRef?.nativeElement?.classList.remove('is-panning');
  }

  trackByDeviceId = (_: number, plan: DeviceTestPlan): string => plan.deviceId;
  trackByCaseId = (_: number, c: TestCase): string => c.id;
}
