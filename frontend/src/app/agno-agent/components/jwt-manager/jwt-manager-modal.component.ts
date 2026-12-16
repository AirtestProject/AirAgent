import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  OnDestroy,
  OnInit,
  TemplateRef,
  ViewChild,
} from '@angular/core';

export interface AllWorkersEntry {
  keyName: string;
  keyId: number;
  workers: import('../../../services/jwt/jwt-key.service').JwtLinkedWorker[];
}
import { Subject } from 'rxjs';
import { catchError, takeUntil } from 'rxjs/operators';
import { HttpErrorResponse } from '@angular/common/http';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { JwtBoundWorker, JwtKey, JwtLinkedWorker, JwtKeyService } from '../../../services/jwt/jwt-key.service';
import { GlobalStateService } from '../../../services/core/globalState.service';

/** 子弹窗 nzZIndex，高于个人偏好主窗（1050） */
const SUB_Z = 1100;

@Component({
  selector: 'app-jwt-manager-modal',
  templateUrl: './jwt-manager-modal.component.html',
  styleUrls: ['./jwt-manager-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class JwtManagerModalComponent implements OnInit, OnDestroy {
  keys: JwtKey[] = [];
  loading = false;
  error = false;

  createName = '';
  createError = '';
  createSubmitting = false;

  renameTarget: JwtKey | null = null;
  renameName = '';
  renameError = '';
  renameSubmitting = false;

  deleteTarget: JwtKey | null = null;
  deleteBoundWorkers: JwtBoundWorker[] = [];
  deleteError = '';
  deleteState: 'confirm' | 'bound' = 'confirm';
  deleteSubmitting = false;

  unbindTarget: JwtKey | null = null;
  unbindSubmitting = false;

  private destroy$ = new Subject<void>();

  /** 全部关联员工汇总（传给弹窗模板） */
  allWorkersEntries: AllWorkersEntry[] = [];

  @ViewChild('allWorkersTpl', { static: true }) allWorkersTpl!: TemplateRef<void>;

  constructor(
    private jwtKeyService: JwtKeyService,
    private modal: NzModalService,
    private message: NzMessageService,
    private cdr: ChangeDetectorRef,
    private globalState: GlobalStateService,
  ) {}

  ngOnInit(): void {
    this.fetchKeys();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ============ 数据请求 ============
  fetchKeys(): void {
    this.loading = true;
    this.error = false;
    this.cdr.markForCheck();

    this.jwtKeyService
      .list()
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (list) => {
          this.keys = list ?? [];
          this.loading = false;
          this.cdr.markForCheck();
        },
        error: () => {
          this.loading = false;
          this.error = true;
          this.cdr.markForCheck();
        },
      });
  }

  // ============ 复制 ============
  async copyPublicKey(key: JwtKey): Promise<void> {
    const ok = await this.copyText(key.publicKeyPem);
    this.message[ok ? 'success' : 'error'](ok ? '公钥已复制' : '复制失败，请手动选择复制');
  }

  downloadJwks(key: JwtKey): void {
    const content = JSON.stringify(key.jwks, null, 2);
    const blob = new Blob([content], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `jwks-${key.name}.json`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
    this.message.success('JWKS 文件已下载');
  }

  private async copyText(text: string): Promise<boolean> {
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        return true;
      }
    } catch { /* fallback */ }
    try {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      return ok;
    } catch {
      return false;
    }
  }

  // ============ 新建弹窗 ============
  openCreate(tpl: TemplateRef<unknown>): void {
    this.createName = '';
    this.createError = '';
    this.createSubmitting = false;
    const ref = this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzZIndex: SUB_Z,
    });
    // 注入 modalRef 供模板 let-ref 使用
    ref.componentInstance;
  }

  submitCreate(ref: NzModalRef): void {
    const name = (this.createName || '').trim();
    if (!name) { this.createError = '密钥名称不能为空'; this.cdr.markForCheck(); return; }
    if (name.length > 64) { this.createError = '名称不超过 64 字符'; this.cdr.markForCheck(); return; }
    this.createError = '';
    this.createSubmitting = true;
    this.cdr.markForCheck();

    this.jwtKeyService.create(name).pipe(
      takeUntil(this.destroy$),
      catchError((err: HttpErrorResponse) => {
        this.createSubmitting = false;
        this.createError = err.status === 400 && err.error?.error ? err.error.error : '创建失败，请稍后重试';
        this.cdr.markForCheck();
        throw err;
      }),
    ).subscribe({
      next: () => {
        this.createSubmitting = false;
        this.message.success('密钥已创建');
        this.globalState.notify('agno.jwtKeysChanged', Date.now());
        ref.close();
        this.fetchKeys();
      },
      error: () => {},
    });
  }

  // ============ 重命名弹窗 ============
  openRename(key: JwtKey, tpl: TemplateRef<unknown>): void {
    this.renameTarget = key;
    this.renameName = key.name;
    this.renameError = '';
    this.renameSubmitting = false;
    this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzZIndex: SUB_Z,
    });
  }

  submitRename(ref: NzModalRef): void {
    if (!this.renameTarget) return;
    const name = (this.renameName || '').trim();
    if (!name) { this.renameError = '密钥名称不能为空'; this.cdr.markForCheck(); return; }
    if (name.length > 64) { this.renameError = '名称不超过 64 字符'; this.cdr.markForCheck(); return; }
    this.renameError = '';
    this.renameSubmitting = true;
    this.cdr.markForCheck();

    this.jwtKeyService.rename(this.renameTarget.id, name).pipe(
      takeUntil(this.destroy$),
      catchError((err: HttpErrorResponse) => {
        this.renameSubmitting = false;
        this.renameError = err.status === 400 && err.error?.error ? err.error.error : '重命名失败，请稍后重试';
        this.cdr.markForCheck();
        throw err;
      }),
    ).subscribe({
      next: () => {
        this.renameSubmitting = false;
        this.message.success('已重命名');
        this.globalState.notify('agno.jwtKeysChanged', Date.now());
        ref.close();
        this.fetchKeys();
      },
      error: () => {},
    });
  }

  // ============ 解绑弹窗 ============
  openUnbind(key: JwtKey, tpl: TemplateRef<unknown>): void {
    this.unbindTarget = key;
    this.unbindSubmitting = false;
    this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzZIndex: SUB_Z,
    });
  }

  submitUnbind(ref: NzModalRef): void {
    if (!this.unbindTarget) return;
    this.unbindSubmitting = true;
    this.cdr.markForCheck();

    this.jwtKeyService.unbindWorkers(this.unbindTarget.id).pipe(
      takeUntil(this.destroy$),
      catchError((err: HttpErrorResponse) => {
        this.unbindSubmitting = false;
        this.message.error(err.error?.error || '解绑失败，请稍后重试');
        this.cdr.markForCheck();
        throw err;
      }),
    ).subscribe({
      next: () => {
        this.unbindSubmitting = false;
        this.message.success('已解绑所有关联数字员工');
        this.globalState.notify('agno.jwtKeysChanged', Date.now());
        ref.close();
        this.fetchKeys();
      },
      error: () => {},
    });
  }

  // ============ 删除弹窗 ============
  openDelete(key: JwtKey, tpl: TemplateRef<unknown>): void {
    this.deleteTarget = key;
    this.deleteBoundWorkers = [];
    this.deleteError = '';
    this.deleteState = 'confirm';
    this.deleteSubmitting = false;
    this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzZIndex: SUB_Z,
    });
  }

  submitDelete(ref: NzModalRef): void {
    if (!this.deleteTarget) return;
    this.deleteSubmitting = true;
    this.deleteError = '';
    this.cdr.markForCheck();

    this.jwtKeyService.delete(this.deleteTarget.id).pipe(
      takeUntil(this.destroy$),
      catchError((err: HttpErrorResponse) => {
        this.deleteSubmitting = false;
        if (err.status === 400) {
          const body = err.error || {};
          if (Array.isArray(body.boundWorkers) && body.boundWorkers.length > 0) {
            this.deleteBoundWorkers = body.boundWorkers;
            this.deleteState = 'bound';
          } else {
            this.deleteError = body.error || '删除失败，密钥可能仍被绑定';
          }
        } else {
          this.deleteError = '删除失败，请稍后重试';
        }
        this.cdr.markForCheck();
        throw err;
      }),
    ).subscribe({
      next: () => {
        this.deleteSubmitting = false;
        this.message.success('密钥已删除');
        this.globalState.notify('agno.jwtKeysChanged', Date.now());
        ref.close();
        this.fetchKeys();
      },
      error: () => {},
    });
  }

  // ============ 工具 ============
  openAllWorkersModal(): void {
    this.allWorkersEntries = this.keys
      .filter((k) => k.linkedWorkers && k.linkedWorkers.length > 0)
      .map((k) => ({ keyName: k.name, keyId: k.id, workers: k.linkedWorkers! }));
    this.modal.create({
      nzTitle: '所有关联数字员工',
      nzContent: this.allWorkersTpl,
      nzFooter: null,
      nzClosable: true,
      nzMaskClosable: true,
      nzCentered: false,
      nzWidth: 520,
      nzZIndex: SUB_Z,
      nzStyle: { top: '80px' },
    });
  }

  truncateKid(kid: string): string {
    if (!kid) return '';
    return kid.length > 12 ? kid.slice(0, 12) + '…' : kid;
  }

  formatTime(iso: string): string {
    if (!iso) return '';
    const d = new Date(iso);
    if (isNaN(d.getTime())) return iso;
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  workerAvatarColor(name: string): string {
    let hash = 0;
    for (let i = 0; i < name.length; i++) {
      hash = name.charCodeAt(i) + ((hash << 5) - hash);
    }
    return `hsl(${Math.abs(hash) % 360}, 55%, 62%)`;
  }

  trackByKey(_: number, k: JwtKey): number {
    return k.id;
  }

  trackByWorker(_: number, w: JwtLinkedWorker): number {
    return w.id;
  }
}
