import { Component, OnDestroy, OnInit, TemplateRef } from '@angular/core';
import { Subject } from 'rxjs';
import { distinctUntilChanged, map, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { UserRoleService } from '../../../services/core/userRole.service';
import {
  ConnectorCategory,
  ConnectorScope,
  ConnectorService,
  UpsertConnectorCategoryPayload,
} from '../../../services/settings/connector.service';

type LoadState = 'idle' | 'loading' | 'success' | 'error';
type FormMode = 'create' | 'edit';

/** 连接器卡片视图模型（在 ConnectorCategory 基础上挂本地交互状态） */
interface ConnectorCard extends ConnectorCategory {
  /** 个人开关切换中 */
  privateToggling: boolean;
  /** 项目组开关切换中 */
  projectToggling: boolean;
}

/** 类别表单本地草稿 */
interface ConnectorForm {
  name: string;
  displayName: string;
  description: string;
  icon: string;
  example: string;
  sortOrder: number;
}

/**
 * 连接器配置页主组件。
 *
 * - 每个连接器类别渲染为卡片，含「个人启用 / 项目组启用」两个开关
 * - 点击卡片打开只读详情抽屉
 * - 系统管理员可在头部新增、并在卡片上编辑 / 删除类别
 */
@Component({
  selector: 'app-agno-agent-connector-config',
  templateUrl: './agno-agent-connector-config.component.html',
  styleUrls: ['./agno-agent-connector-config.component.less'],
})
export class AgnoAgentConnectorConfigComponent implements OnInit, OnDestroy {
  groupName = '';
  isSysAdmin = false;
  /** 是否可操作「项目组启用」开关（项目组管理员 GA 或系统管理员） */
  canManageProject = false;

  loadState: LoadState = 'idle';
  loadError = '';
  connectors: ConnectorCard[] = [];

  /** 分页 */
  pageIndex = 1;
  pageSize = 9;
  total = 0;

  /** 详情弹窗 */
  detailConnector: ConnectorCard | null = null;
  /** 详情代码示例复制成功瞬时态 */
  exampleCopied = false;
  private exampleCopiedTimer: ReturnType<typeof setTimeout> | null = null;

  /** 新增 / 编辑表单 */
  formMode: FormMode = 'create';
  form: ConnectorForm = this.emptyForm();
  formSubmitting = false;
  /** 待删除的连接器（删除确认弹窗消费） */
  deletingConnector: ConnectorCard | null = null;
  private editingId: number | null = null;
  private formModalRef: NzModalRef | null = null;
  private deleteModalRef: NzModalRef | null = null;
  private detailModalRef: NzModalRef | null = null;

  private destroy$ = new Subject<void>();

  constructor(
    private connectorService: ConnectorService,
    private userRole: UserRoleService,
    private msg: NzMessageService,
    private modal: NzModalService
  ) {}

  ngOnInit(): void {
    this.isSysAdmin = this.userRole.isSysAdmin();
    this.userRole.selectTeamChange
      .pipe(
        map((groupName) => (groupName ?? '').trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$)
      )
      .subscribe((groupName: string) => {
        this.groupName = groupName;
        this.canManageProject = this.isSysAdmin || this.userRole.getGroupRole(groupName) === 'GA';
        this.closeDetail();
        this.pageIndex = 1;
        this.loadConnectors();
      });
  }

  ngOnDestroy(): void {
    this.formModalRef?.close();
    this.deleteModalRef?.close();
    this.detailModalRef?.close();
    if (this.exampleCopiedTimer) {
      clearTimeout(this.exampleCopiedTimer);
      this.exampleCopiedTimer = null;
    }
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ==================== 列表加载 ====================

  loadConnectors(): void {
    if (!this.groupName) {
      this.loadState = 'idle';
      this.connectors = [];
      this.total = 0;
      return;
    }

    this.loadState = 'loading';
    this.loadError = '';
    const offset = (this.pageIndex - 1) * this.pageSize;
    this.connectorService
      .getCategories(this.groupName, this.pageSize, offset)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (resp) => {
          this.connectors = (resp?.results ?? []).map((c) => this.toCard(c));
          this.total = resp?.count ?? 0;
          this.loadState = 'success';
        },
        error: () => {
          this.loadError = '加载失败，请稍后重试';
          this.loadState = 'error';
        },
      });
  }

  onPageIndexChange(index: number): void {
    if (index === this.pageIndex) {
      return;
    }
    this.pageIndex = index;
    this.loadConnectors();
  }

  onPageSizeChange(size: number): void {
    this.pageSize = size;
    this.pageIndex = 1;
    this.loadConnectors();
  }

  trackByConnector(_index: number, item: ConnectorCard): number {
    return item.id;
  }

  // ==================== 启用 / 禁用开关 ====================

  onTogglePrivate(connector: ConnectorCard, value: boolean): void {
    this.toggleScope(connector, 'private', value);
  }

  onToggleProject(connector: ConnectorCard, value: boolean): void {
    if (!this.canManageProject) {
      return;
    }
    this.toggleScope(connector, 'project', value);
  }

  private toggleScope(connector: ConnectorCard, scope: ConnectorScope, value: boolean): void {
    const togglingKey = scope === 'private' ? 'privateToggling' : 'projectToggling';
    const enabledKey = scope === 'private' ? 'privateEnabled' : 'projectEnabled';
    if (connector[togglingKey]) {
      return;
    }

    connector[togglingKey] = true;
    this.connectorService
      .setEnabled({ category: connector.id, scope, groupName: this.groupName, isActive: value })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          connector[enabledKey] = res?.isActive ?? value;
          connector[togglingKey] = false;
          this.msg.success(value ? '已启用' : '已禁用');
        },
        error: () => {
          connector[enabledKey] = !value;
          connector[togglingKey] = false;
          this.msg.error('操作失败，请稍后重试');
        },
      });
  }

  // ==================== 详情弹窗 ====================

  openDetail(connector: ConnectorCard, tpl: TemplateRef<unknown>): void {
    this.detailConnector = connector;
    this.detailModalRef = this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: true,
      nzWidth: 580,
      nzClassName: 'agno-connector-detail-modal',
    });
  }

  closeDetail(): void {
    this.detailModalRef?.close();
    this.detailConnector = null;
    this.exampleCopied = false;
    if (this.exampleCopiedTimer) {
      clearTimeout(this.exampleCopiedTimer);
      this.exampleCopiedTimer = null;
    }
  }

  /** 复制使用示例代码到剪贴板 */
  copyExample(text: string): void {
    const code = (text ?? '').trim();
    if (!code) {
      return;
    }
    const done = () => {
      this.exampleCopied = true;
      if (this.exampleCopiedTimer) {
        clearTimeout(this.exampleCopiedTimer);
      }
      this.exampleCopiedTimer = setTimeout(() => {
        this.exampleCopied = false;
        this.exampleCopiedTimer = null;
      }, 1600);
    };

    if (navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(code).then(done, () => this.msg.error('复制失败'));
      return;
    }
    const ta = document.createElement('textarea');
    ta.value = code;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand('copy');
      done();
    } catch {
      this.msg.error('复制失败');
    } finally {
      document.body.removeChild(ta);
    }
  }

  // ==================== 新增 / 编辑（系统管理员） ====================

  openCreate(tpl: TemplateRef<unknown>): void {
    this.formMode = 'create';
    this.editingId = null;
    this.form = this.emptyForm();
    this.openFormModal(tpl);
  }

  openEdit(connector: ConnectorCard, tpl: TemplateRef<unknown>, event: MouseEvent): void {
    event.stopPropagation();
    this.formMode = 'edit';
    this.editingId = connector.id;
    this.form = {
      name: connector.name ?? '',
      displayName: connector.displayName ?? '',
      description: connector.description ?? '',
      icon: connector.icon ?? '',
      example: connector.example ?? '',
      sortOrder: connector.sortOrder ?? 0,
    };
    this.openFormModal(tpl);
  }

  submitForm(): void {
    const name = this.form.name.trim();
    const displayName = this.form.displayName.trim();
    if (!name || !displayName) {
      this.msg.warning('请填写标识名与展示名称');
      return;
    }

    const payload: UpsertConnectorCategoryPayload = {
      name,
      displayName,
      description: this.form.description.trim(),
      icon: this.form.icon.trim(),
      example: this.form.example,
      sortOrder: this.form.sortOrder ?? 0,
    };

    this.formSubmitting = true;
    const request$ =
      this.formMode === 'edit' && this.editingId != null
        ? this.connectorService.updateCategory(this.editingId, payload)
        : this.connectorService.createCategory(payload);

    request$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.formSubmitting = false;
        this.formModalRef?.close();
        this.msg.success(this.formMode === 'edit' ? '已保存' : '已创建');
        this.loadConnectors();
      },
      error: () => {
        this.formSubmitting = false;
        this.msg.error(this.formMode === 'edit' ? '保存失败，请稍后重试' : '创建失败，请稍后重试');
      },
    });
  }

  closeFormModal(): void {
    this.formModalRef?.close();
  }

  // ==================== 删除（系统管理员，软删除） ====================

  confirmDelete(connector: ConnectorCard, tpl: TemplateRef<unknown>, event: MouseEvent): void {
    event.stopPropagation();
    this.deletingConnector = connector;
    this.deleteModalRef = this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  cancelDelete(): void {
    this.deleteModalRef?.close();
    this.deletingConnector = null;
  }

  executeDelete(connector: ConnectorCard | null): void {
    if (!connector) {
      return;
    }
    this.deleteModalRef?.close();
    this.connectorService
      .deleteCategory(connector.id)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.connectors = this.connectors.filter((c) => c.id !== connector.id);
          this.total = Math.max(0, this.total - 1);
          if (this.detailConnector?.id === connector.id) {
            this.closeDetail();
          }
          this.deletingConnector = null;
          this.msg.success('已删除');
          if (!this.connectors.length && this.pageIndex > 1) {
            this.pageIndex -= 1;
          }
          this.loadConnectors();
        },
        error: () => this.msg.error('删除失败，请稍后重试'),
      });
  }

  // ==================== 内部工具 ====================

  private openFormModal(tpl: TemplateRef<unknown>): void {
    this.formSubmitting = false;
    this.formModalRef = this.modal.create({
      nzContent: tpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 560,
      nzClassName: 'agno-connector-form-modal',
    });
  }

  private toCard(c: ConnectorCategory): ConnectorCard {
    return { ...c, privateToggling: false, projectToggling: false };
  }

  private emptyForm(): ConnectorForm {
    return { name: '', displayName: '', description: '', icon: '', example: '', sortOrder: 0 };
  }
}
