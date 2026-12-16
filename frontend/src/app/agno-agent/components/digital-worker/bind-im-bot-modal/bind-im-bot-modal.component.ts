import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  Inject,
  OnDestroy,
  OnInit,
  Optional,
} from '@angular/core';
import { Observable, Subject, Subscription, from, interval, of, throwError } from 'rxjs';
import { catchError, debounceTime, map, startWith, switchMap, takeUntil, tap } from 'rxjs/operators';
import { NZ_MODAL_DATA, NzModalRef } from 'ng-zorro-antd/modal';
import { NzTreeNodeOptions } from 'ng-zorro-antd/tree';
import {
  DwBoundRobot,
  hydrateBoundRobot,
  IM_WORKER_QRCODE_EXPIRE_SECONDS,
  ImOnboardScopeOptions,
  ImScopeDepartment,
  resolveImBindStatus,
} from '@domain/digital-worker';
import { DigitalWorkerService } from '../../../../services/digital-worker/digital-worker.service';
import { ImWorkerService } from '../../../../services/digital-worker/im-worker.service';
import { getImProductName } from '@config/app.config.helpers';

export interface BindImBotModalData {
  workerId: number;
  groupName?: string;
}

export interface BindImBotModalCloseResult {
  scanned?: boolean;
  status?: string;
  boundRobot?: DwBoundRobot | null;
}

type BindPhase = 'loading' | 'waiting' | 'expired' | 'error';

const SCAN_POLL_INTERVAL_MS = 2000;
/** 勾选变化后等待多久再重新生成二维码 */
const SCOPE_CHANGE_DEBOUNCE_MS = 600;
/** 申请二维码时 deptIds 数量上限 */
export const SCOPE_MAX_DEPT_IDS = 50;

/**
 * 绑定 Im 机器人：拉取申请二维码、倒计时，扫码后轮询员工详情直至进入审核中。
 */
@Component({
  selector: 'app-bind-im-bot-modal',
  templateUrl: './bind-im-bot-modal.component.html',
  styleUrls: ['./bind-im-bot-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class BindImBotModalComponent implements OnInit, OnDestroy {
  readonly workerId: number;
  readonly groupName: string;
  readonly imName = getImProductName();

  phase: BindPhase = 'loading';
  qrDataUrl = '';
  remainLabel = '00:00';
  errorText = '';
  statusLabel = '加载中';

  /** 可见范围部门树（可能多个根节点） */
  scopeTree: NzTreeNodeOptions[] = [];
  scopeCheckedKeys: string[] = [];
  /** 实际提交的 deptIds：父子联动勾选后只保留最上层节点 */
  scopeSubmitKeys: string[] = [];
  readonly scopeMax = SCOPE_MAX_DEPT_IDS;
  scopeOverLimit = false;
  scopeExpandedKeys: string[] = [];
  scopeWarning = '';

  private scopeLoaded = false;
  private scopeParentMap = new Map<string, string>();
  private scopeChange$ = new Subject<void>();
  private destroy$ = new Subject<void>();
  private disposed = false;
  private expiredAtMs = 0;
  private fetchSeq = 0;
  private timerId: ReturnType<typeof setInterval> | null = null;
  private pollSub: Subscription | null = null;

  constructor(
    private modalRef: NzModalRef,
    private cdr: ChangeDetectorRef,
    private imWorker: ImWorkerService,
    private dwService: DigitalWorkerService,
    @Optional() @Inject(NZ_MODAL_DATA) data?: BindImBotModalData
  ) {
    this.workerId = data?.workerId ?? 0;
    this.groupName = data?.groupName ?? '';
  }

  ngOnInit(): void {
    this.scopeChange$
      .pipe(debounceTime(SCOPE_CHANGE_DEBOUNCE_MS), takeUntil(this.destroy$))
      .subscribe(() => this.fetchQrcode());
    this.fetchQrcode();
  }

  ngOnDestroy(): void {
    this.disposed = true;
    this.stopTimer();
    this.stopScanPoll();
    this.destroy$.next();
    this.destroy$.complete();
  }

  close(): void {
    this.stopScanPoll();
    this.modalRef.close();
  }

  retry(): void {
    this.fetchQrcode();
  }

  /** 勾选变化：旧二维码携带的范围已过时，立即作废，防抖后按新范围重新生成 */
  onScopeCheckedChange(rawKeys: Array<string | number>): void {
    const keys = rawKeys.map(String);
    const same =
      keys.length === this.scopeCheckedKeys.length && keys.every((k) => this.scopeCheckedKeys.includes(k));
    if (same) return;
    this.scopeCheckedKeys = keys;
    this.scopeSubmitKeys = this.keepTopmostKeys(keys);
    this.scopeOverLimit = this.scopeSubmitKeys.length > SCOPE_MAX_DEPT_IDS;
    this.fetchSeq++;
    this.stopTimer();
    this.stopScanPoll();
    this.qrDataUrl = '';
    if (this.scopeOverLimit) {
      this.phase = 'error';
      this.statusLabel = '超出上限';
      this.errorText = this.scopeLimitMessage();
      this.cdr.markForCheck();
      return;
    }
    this.phase = 'loading';
    this.statusLabel = '加载中';
    this.errorText = '';
    this.cdr.markForCheck();
    this.scopeChange$.next();
  }

  private scopeLimitMessage(): string {
    return `可见范围最多选择 ${SCOPE_MAX_DEPT_IDS} 个部门（当前 ${this.scopeSubmitKeys.length} 个），请减少勾选`;
  }

  private applyScopeOptions(opts: ImOnboardScopeOptions | null): void {
    this.scopeLoaded = true;
    if (!opts) return;
    const departments = opts.departments ?? [];
    const defaults = new Set(opts.defaultSelectedDeptIds ?? []);
    this.scopeTree = this.toTreeNodes(departments);
    this.scopeParentMap = this.buildParentMap(departments);
    this.scopeCheckedKeys = [...defaults];
    this.scopeSubmitKeys = this.keepTopmostKeys(this.scopeCheckedKeys);
    this.scopeOverLimit = this.scopeSubmitKeys.length > SCOPE_MAX_DEPT_IDS;
    this.scopeExpandedKeys = this.collectExpandedKeys(departments, defaults);
    this.scopeWarning = opts.complete === false ? opts.warningMessage || '部门列表可能不完整' : '';
  }

  private buildParentMap(departments: ImScopeDepartment[]): Map<string, string> {
    const map = new Map<string, string>();
    const walk = (node: ImScopeDepartment, parentId: string | null): void => {
      if (parentId) map.set(node.deptId, parentId);
      (node.children ?? []).forEach((c) => walk(c, node.deptId));
    };
    departments.forEach((d) => walk(d, null));
    return map;
  }

  /** 剔除祖先已在勾选集合中的节点，只保留最上层（父节点） */
  private keepTopmostKeys(keys: string[]): string[] {
    const checked = new Set(keys);
    return keys.filter((key) => {
      let parent = this.scopeParentMap.get(key);
      while (parent) {
        if (checked.has(parent)) return false;
        parent = this.scopeParentMap.get(parent);
      }
      return true;
    });
  }

  private toTreeNodes(list: ImScopeDepartment[]): NzTreeNodeOptions[] {
    return (list ?? []).map((d) => ({
      key: d.deptId,
      title: d.name,
      disableCheckbox: !d.selectable,
      isLeaf: !d.children?.length,
      children: this.toTreeNodes(d.children),
    }));
  }

  /** 展开根节点，以及默认勾选节点的所有祖先，保证默认勾选项可见 */
  private collectExpandedKeys(departments: ImScopeDepartment[], selected: Set<string>): string[] {
    const expanded = new Set<string>(departments.map((d) => d.deptId));
    const walk = (node: ImScopeDepartment, path: string[]): void => {
      if (selected.has(node.deptId)) path.forEach((k) => expanded.add(k));
      (node.children ?? []).forEach((c) => walk(c, [...path, node.deptId]));
    };
    departments.forEach((d) => walk(d, []));
    return [...expanded];
  }

  private fetchQrcode(): void {
    if (!this.workerId) {
      this.phase = 'error';
      this.errorText = '缺少数字员工信息';
      this.statusLabel = '获取失败';
      this.cdr.markForCheck();
      return;
    }

    this.stopTimer();
    this.stopScanPoll();
    this.phase = 'loading';
    this.statusLabel = '加载中';
    this.errorText = '';
    this.qrDataUrl = '';
    this.cdr.markForCheck();

    const seq = ++this.fetchSeq;
    const scope$: Observable<unknown> = this.scopeLoaded
      ? of(null)
      : this.imWorker.getOnboardScopeOptions(this.workerId).pipe(
          tap((opts) => this.applyScopeOptions(opts)),
          // 可见范围选项拉取失败不阻断二维码，降级为不传 deptIds
          catchError(() => of(null))
        );
    scope$
      .pipe(
        switchMap(() => {
          this.cdr.markForCheck();
          if (this.scopeOverLimit) {
            return throwError(() => new Error(this.scopeLimitMessage()));
          }
          return this.imWorker.createOnboardQrcode(
            this.workerId,
            IM_WORKER_QRCODE_EXPIRE_SECONDS,
            // scope-options 加载失败（无树）时不传；有树则按勾选传，空数组 = 仅本人可见
            this.scopeTree.length ? this.scopeSubmitKeys : undefined
          );
        }),
        switchMap((res) =>
          from(this.renderQr(res.qrcodeContent)).pipe(map((dataUrl) => ({ res, dataUrl })))
        ),
        takeUntil(this.destroy$)
      )
      .subscribe({
        next: ({ res, dataUrl }) => {
          if (this.disposed || seq !== this.fetchSeq) return;
          this.qrDataUrl = dataUrl;
          this.phase = 'waiting';
          this.statusLabel = '等待扫码';
          this.startCountdown(res.qrcodeExpiredAt);
          this.startScanPoll();
          this.cdr.markForCheck();
        },
        error: (err) => {
          if (this.disposed || seq !== this.fetchSeq) return;
          this.phase = 'error';
          this.statusLabel = '获取失败';
          this.errorText = ImWorkerService.extractErrorMessage(err);
          this.cdr.markForCheck();
        },
      });
  }

  /** 二维码展示后轮询员工详情，扫码进入审核中则关弹窗；用户关闭时由 destroy/close 停轮询 */
  private startScanPoll(): void {
    this.stopScanPoll();
    if (!this.workerId) return;
    this.pollSub = interval(SCAN_POLL_INTERVAL_MS)
      .pipe(
        startWith(0),
        switchMap(() =>
          this.dwService.getWorkerDetail(this.workerId, { groupName: this.groupName || undefined }).pipe(
            catchError(() => of(null))
          )
        ),
        takeUntil(this.destroy$)
      )
      .subscribe((detail) => {
        if (this.disposed || !detail) return;
        const bound = hydrateBoundRobot(detail);
        const status = resolveImBindStatus({ ...detail, boundRobot: bound });
        if (status !== 'binding' && status !== 'success') return;
        this.stopScanPoll();
        this.modalRef.close({ scanned: true, status, boundRobot: bound });
      });
  }

  private stopScanPoll(): void {
    this.pollSub?.unsubscribe();
    this.pollSub = null;
  }

  private async renderQr(content: string): Promise<string> {
    const raw = (content || '').trim();
    if (!raw) {
      throw new Error('二维码内容为空');
    }
    if (/^data:image\//i.test(raw)) {
      return raw;
    }
    const mod = (await import('qrcode')) as {
      toDataURL?: (text: string, options?: Record<string, unknown>) => Promise<string>;
      default?: { toDataURL: (text: string, options?: Record<string, unknown>) => Promise<string> };
    };
    const toDataURL = mod.toDataURL ?? mod.default?.toDataURL;
    if (!toDataURL) {
      throw new Error('二维码组件加载失败');
    }
    return toDataURL(raw, {
      width: 220,
      margin: 1,
      errorCorrectionLevel: 'M',
      color: { dark: '#0F172A', light: '#FFFFFF' },
    });
  }

  private startCountdown(expiredAt: string): void {
    const parsed = Date.parse(expiredAt);
    this.expiredAtMs = Number.isFinite(parsed)
      ? parsed
      : Date.now() + IM_WORKER_QRCODE_EXPIRE_SECONDS * 1000;
    this.tickCountdown();
    this.timerId = setInterval(() => this.tickCountdown(), 1000);
  }

  private tickCountdown(): void {
    const remain = Math.max(0, Math.floor((this.expiredAtMs - Date.now()) / 1000));
    const mm = String(Math.floor(remain / 60)).padStart(2, '0');
    const ss = String(remain % 60).padStart(2, '0');
    this.remainLabel = `${mm}:${ss}`;
    if (remain <= 0 && this.phase === 'waiting') {
      this.phase = 'expired';
      this.statusLabel = '已过期';
      this.stopTimer();
    }
    this.cdr.markForCheck();
  }

  private stopTimer(): void {
    if (this.timerId) {
      clearInterval(this.timerId);
      this.timerId = null;
    }
  }
}
