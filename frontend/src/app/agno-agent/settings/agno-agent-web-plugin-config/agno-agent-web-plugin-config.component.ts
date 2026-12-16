import { Component, NgZone, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { Subject, debounceTime, distinctUntilChanged, finalize, takeUntil } from 'rxjs';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { PluginAccessType, PluginVisibility, WebPluginRecord } from '../../../domain/plugin/plugin.types';
import { WebPluginService } from '../../../services/settings/web-plugin.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { FileUploadService } from '../../../services/chat/file-upload.service';

@Component({
  selector: 'app-agno-agent-web-plugin-config',
  templateUrl: './agno-agent-web-plugin-config.component.html',
  styleUrls: ['./agno-agent-web-plugin-config.component.less'],
})
export class AgnoAgentWebPluginConfigComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private readonly search$ = new Subject<string>();

  plugins: WebPluginRecord[] = [];
  loading = false;
  errorText = '';
  saving = false;
  deletingId: string | number | null = null;
  detailLoading = false;

  searchName = '';
  filterVisibility: '' | PluginVisibility = '';
  fetchingPublicKey = false;

  modalVisible = false;
  modalMode: 'create' | 'edit' = 'create';
  editingPluginId: string | number | null = null;
  formName = '';
  formUrl = '';
  formDescription = '';
  formVisibility: PluginVisibility = 'private';
  formEnabled = true;
  formAccessType: PluginAccessType = 'web_url';
  formBackendBaseUrl = '';

  sdkUploading = false;
  sdkUploadPercent = 0;
  sdkFileName = '';

  detailModalVisible = false;
  detailPlugin: WebPluginRecord | null = null;
  confirmDeleteTarget = '';
  @ViewChild('deleteConfirmTpl', { static: true }) deleteConfirmTpl!: TemplateRef<unknown>;

  readonly visibilityOptions: { value: PluginVisibility; label: string }[] = [
    { value: 'private', label: '仅自己' },
    { value: 'group', label: '组可见' },
  ];

  trackByPluginId = (_: number, item: WebPluginRecord): string => String(item.id);

  constructor(
    private webPluginService: WebPluginService,
    private userRole: UserRoleService,
    private msg: NzMessageService,
    private modal: NzModalService,
    private fileUpload: FileUploadService,
    private ngZone: NgZone,
  ) {}

  ngOnInit(): void {
    this.search$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe(() => this.loadPlugins());

    this.loadPlugins();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  get groupName(): string {
    return this.userRole.selectTeam || '';
  }

  /** 模板绑定：O(1) 字符串拼接，允许直接调用 */
  get jwtButtonLabel(): string {
    return this.groupName ? `获取${this.groupName}组JWT公钥` : '获取平台JWT公钥';
  }

  loadPlugins(): void {
    if (!this.groupName) {
      this.plugins = [];
      this.errorText = '请先选择项目组。';
      return;
    }
    this.loading = true;
    this.errorText = '';
    this.webPluginService
      .list(this.groupName, {
        name: this.searchName,
        visibility: this.filterVisibility,
      })
      .pipe(finalize(() => (this.loading = false)))
      .subscribe({
        next: (data: WebPluginRecord[] | { results?: WebPluginRecord[] }) => {
          const list = Array.isArray(data) ? data : data?.results ?? [];
          this.plugins = list;
        },
        error: (e: unknown) => {
          console.error('[WebPluginConfig] loadPlugins', e);
          this.plugins = [];
          this.errorText = '加载 Web 插件列表失败，请稍后重试。';
        },
      });
  }

  onSearchInput(): void {
    this.search$.next(this.searchName);
  }

  onVisibilityFilterChange(): void {
    this.loadPlugins();
  }

  fetchJwtPublicKey(): void {
    if (!this.groupName) {
      this.msg.warning('请先选择项目组');
      return;
    }
    this.fetchingPublicKey = true;
    this.webPluginService
      .getJwtPublicKey(this.groupName)
      .pipe(finalize(() => (this.fetchingPublicKey = false)))
      .subscribe({
        next: (data) => {
          const publicKey = this.extractPublicKey(data);
          if (!publicKey) {
            this.msg.error('未获取到公钥内容，请稍后重试');
            return;
          }
          this.copyToClipboard(publicKey);
        },
        error: (e: unknown) => {
          console.error('[WebPluginConfig] fetchJwtPublicKey', e);
          this.msg.error('获取平台 JWT 公钥失败，请稍后重试');
        },
      });
  }

  private extractPublicKey(data: unknown): string {
    if (typeof data === 'string') return data.trim();
    if (data && typeof data === 'object') {
      const record = data as Record<string, unknown>;
      for (const key of ['publicKeyPem', 'public_key_pem', 'publicKey', 'public_key', 'pem', 'key']) {
        const value = record[key];
        if (typeof value === 'string' && value.trim()) return value.trim();
      }
    }
    return '';
  }

  private copyToClipboard(text: string): void {
    if (navigator.clipboard?.writeText) {
      navigator.clipboard
        .writeText(text)
        .then(() => this.msg.success('公钥已复制到剪切板'))
        .catch(() => this.fallbackCopy(text));
    } else {
      this.fallbackCopy(text);
    }
  }

  private fallbackCopy(text: string): void {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.style.position = 'fixed';
    textarea.style.opacity = '0';
    document.body.appendChild(textarea);
    textarea.select();
    try {
      document.execCommand('copy');
      this.msg.success('公钥已复制到剪切板');
    } catch {
      this.msg.error('复制失败，请手动复制');
    } finally {
      document.body.removeChild(textarea);
    }
  }

  openAddModal(): void {
    this.modalMode = 'create';
    this.editingPluginId = null;
    this.formName = '';
    this.formUrl = '';
    this.formDescription = '';
    this.formVisibility = 'private';
    this.formEnabled = true;
    this.formAccessType = 'web_url';
    this.formBackendBaseUrl = '';
    this.sdkUploading = false;
    this.sdkUploadPercent = 0;
    this.sdkFileName = '';
    this.modalVisible = true;
  }

  openEditModal(item: WebPluginRecord): void {
    if (!this.groupName) {
      this.msg.warning('请先选择项目组');
      return;
    }
    this.modalMode = 'edit';
    this.editingPluginId = item.id;
    this.saving = false;
    this.webPluginService.get(item.id, this.groupName).subscribe({
      next: (detail) => {
        this.formName = detail.name || '';
        this.formUrl = detail.url || '';
        this.formDescription = detail.meta?.description?.trim() || '';
        this.formVisibility = detail.visibility || 'private';
        this.formEnabled = !!detail.enabled;
        this.formAccessType = detail.accessType || 'web_url';
        this.formBackendBaseUrl = detail.meta?.backendBaseUrl?.trim() || '';
        this.sdkUploading = false;
        this.sdkUploadPercent = 0;
        this.sdkFileName = '';
        this.modalVisible = true;
      },
      error: (e: unknown) => {
        console.error('[WebPluginConfig] openEditModal', e);
        this.msg.error('加载插件详情失败，请稍后重试');
      },
    });
  }

  openDetailModal(item: WebPluginRecord): void {
    if (!this.groupName) {
      this.msg.warning('请先选择项目组');
      return;
    }
    this.detailModalVisible = true;
    this.detailLoading = true;
    this.detailPlugin = null;
    this.webPluginService
      .get(item.id, this.groupName)
      .pipe(finalize(() => (this.detailLoading = false)))
      .subscribe({
        next: (detail) => {
          this.detailPlugin = detail;
        },
        error: (e: unknown) => {
          console.error('[WebPluginConfig] openDetailModal', e);
          this.detailModalVisible = false;
          this.msg.error('加载插件详情失败，请稍后重试');
        },
      });
  }

  savePlugin(): void {
    const name = this.formName.trim();
    const url = this.formUrl.trim();
    if (!name) {
      this.msg.warning('请填写插件名称');
      return;
    }
    if (this.sdkUploading) {
      this.msg.warning('SDK 正在上传中，请等待上传完成');
      return;
    }
    if (!url) {
      this.msg.warning(this.formAccessType === 'sdk' ? '请上传 JS SDK 文件' : '请填写插件 URL');
      return;
    }
    try {
      new URL(url);
    } catch {
      this.msg.warning('URL 格式不正确，需为完整的 https:// 或 http:// 地址');
      return;
    }
    if (!this.groupName) {
      this.msg.warning('请先选择项目组');
      return;
    }
    if (this.formAccessType === 'sdk' && this.formBackendBaseUrl.trim()) {
      try {
        new URL(this.formBackendBaseUrl.trim());
      } catch {
        this.msg.warning('服务端地址格式不正确，需为完整的 https:// 或 http:// 地址');
        return;
      }
    }

    this.saving = true;
    const meta: { description?: string; backendBaseUrl?: string } = {};
    if (this.formDescription.trim()) meta.description = this.formDescription.trim();
    if (this.formAccessType === 'sdk' && this.formBackendBaseUrl.trim()) {
      meta.backendBaseUrl = this.formBackendBaseUrl.trim();
    }
    const payload = {
      groupName: this.groupName,
      name,
      url,
      visibility: this.formVisibility,
      enabled: this.formEnabled,
      meta: Object.keys(meta).length > 0 ? meta : undefined,
      accessType: this.formAccessType,
    };
    const request$ =
      this.modalMode === 'edit' && this.editingPluginId != null
        ? this.webPluginService.update(this.editingPluginId, payload)
        : this.webPluginService.create(payload);
    request$.pipe(finalize(() => (this.saving = false))).subscribe({
      next: () => {
        this.msg.success(this.modalMode === 'edit' ? '插件已更新' : '插件已登记');
        this.modalVisible = false;
        this.loadPlugins();
      },
      error: (e: unknown) => {
        console.error('[WebPluginConfig] savePlugin', e);
        this.msg.error(this.modalMode === 'edit' ? '更新失败，请稍后重试' : '登记失败，请检查填写项或稍后重试');
      },
    });
  }

  onAccessTypeChange(): void {
    if (this.formAccessType === 'sdk') {
      this.formUrl = '';
    }
  }

  onSdkFileSelected(event: Event): void {
    const input = event.target as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    input.value = '';

    if (!file.name.endsWith('.js')) {
      this.msg.warning('请上传 .js 格式的 SDK 文件');
      return;
    }

    this.sdkUploading = true;
    this.sdkUploadPercent = 0;
    this.sdkFileName = file.name;

    this.fileUpload
      .uploadFile(file, (percent) => {
        this.ngZone.run(() => {
          this.sdkUploadPercent = percent;
        });
      })
      .then((result) => {
        this.ngZone.run(() => {
          const uploadedUrl = result.uploadBody?.url || '';
          if (!uploadedUrl) {
            this.msg.error('上传成功但未返回文件 URL');
            return;
          }
          this.formUrl = uploadedUrl;
          this.sdkUploadPercent = 100;
          this.msg.success('SDK 上传成功');
          this.sdkUploading = false;
        });
      })
      .catch((e: unknown) => {
        this.ngZone.run(() => {
          console.error('[WebPluginConfig] uploadSdk', e);
          this.msg.error('SDK 上传失败，请重试');
          this.sdkUploading = false;
        });
      });
  }

  private showDeleteConfirm(item: WebPluginRecord): Promise<boolean> {
    this.confirmDeleteTarget = item.name;
    const ref = this.modal.create<unknown, 'confirm' | 'cancel' | undefined>({
      nzContent: this.deleteConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });

    return new Promise((resolve) => {
      ref.afterClose.pipe(takeUntil(this.destroy$)).subscribe((result) => {
        resolve(result === 'confirm');
      });
    });
  }

  deletePlugin(item: WebPluginRecord): void {
    if (!this.groupName) {
      this.msg.warning('请先选择项目组');
      return;
    }

    this.showDeleteConfirm(item).then((confirmed) => {
      if (!confirmed) return;
      this.deletingId = item.id;
      this.webPluginService
        .remove(item.id, this.groupName)
        .pipe(finalize(() => (this.deletingId = null)))
        .subscribe({
          next: () => {
            this.msg.success('插件已删除');
            if (this.detailPlugin?.id === item.id) {
              this.detailModalVisible = false;
              this.detailPlugin = null;
            }
            this.loadPlugins();
          },
          error: (e: unknown) => {
            console.error('[WebPluginConfig] deletePlugin', e);
            this.msg.error('删除失败，请稍后重试');
          },
        });
    });
  }

  visibilityLabel(v: PluginVisibility): string {
    return v === 'group' ? '组可见' : '仅自己';
  }

  pluginDescription(item: WebPluginRecord): string {
    return item.meta?.description?.trim() || '';
  }

  modalTitle(): string {
    return this.modalMode === 'edit' ? '编辑 Web 插件' : '登记 Web 插件';
  }

  submitButtonText(): string {
    if (this.saving) return this.modalMode === 'edit' ? '保存中...' : '提交中...';
    return this.modalMode === 'edit' ? '保存' : '确定';
  }

  formatTime(value?: string): string {
    if (!value) return '-';
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return value;
    return date.toLocaleString('zh-CN', { hour12: false });
  }
}
