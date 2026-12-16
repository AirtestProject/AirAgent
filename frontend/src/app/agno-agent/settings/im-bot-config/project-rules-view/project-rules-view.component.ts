import {
  Component,
  EventEmitter,
  Input,
  OnDestroy,
  Output,
  TemplateRef,
  ViewChild,
  signal,
} from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';

import { ImBotConfigService } from '../../../../services/im-config/im-bot-config.service';
import {
  ProjectRuleImpactResponse,
  ProjectSharedRule,
  ProjectSummary,
} from '../im-bot-config.types';

/**
 * 官网「项目规则」独立视图组件（028-Im-bot-settings，FR-006 / FR-008 / FR-009）。
 * 对应项目组管理员（GA）及超级管理员可新增、编辑、启停和删除项目共享感知规则；其他项目成员只读查看。
 * 删除规则前实时拉取最新受影响群范围并弹出统一确认框。
 */
@Component({
  selector: 'app-project-rules-view',
  templateUrl: './project-rules-view.component.html',
  styleUrls: ['./project-rules-view.component.less'],
})
export class ProjectRulesViewComponent implements OnDestroy {
  @Input() project: ProjectSummary | null = null;
  @Input() rules: ProjectSharedRule[] = [];
  @Input() canManage = false;
  @Input() loading = false;
  @Input() loadError = false;

  @Output() reloadRequested = new EventEmitter<void>();

  @ViewChild('deleteImpactConfirmTpl') deleteImpactConfirmTpl!: TemplateRef<unknown>;
  @ViewChild('discardFormConfirmTpl') discardFormConfirmTpl!: TemplateRef<unknown>;

  readonly formModalVisible = signal<boolean>(false);
  readonly formSubmitting = signal<boolean>(false);
  readonly editingRule = signal<ProjectSharedRule | null>(null);

  formDescription = '';
  formPriority = 0;
  formEnabled = true;

  readonly impactLoading = signal<boolean>(false);
  readonly deletingRule = signal<ProjectSharedRule | null>(null);
  readonly deleteImpact = signal<ProjectRuleImpactResponse | null>(null);
  readonly deleteSubmitting = signal<boolean>(false);

  private deleteModalRef: NzModalRef | null = null;
  private discardModalRef: NzModalRef | null = null;
  private readonly destroy$ = new Subject<void>();

  constructor(
    private botConfigService: ImBotConfigService,
    private message: NzMessageService,
    private modal: NzModalService,
  ) {}

  ngOnDestroy(): void {
    this.deleteModalRef?.destroy();
    this.discardModalRef?.destroy();
    this.destroy$.next();
    this.destroy$.complete();
  }

  openCreateModal(): void {
    if (!this.canManage || !this.project?.id) {
      return;
    }
    this.editingRule.set(null);
    this.formDescription = '';
    this.formPriority = 0;
    this.formEnabled = true;
    this.formModalVisible.set(true);
  }

  openEditModal(rule: ProjectSharedRule): void {
    if (!this.canManage || !this.project?.id) {
      return;
    }
    this.editingRule.set(rule);
    this.formDescription = rule.description;
    this.formPriority = rule.priority;
    this.formEnabled = rule.enabled;
    this.formModalVisible.set(true);
  }

  hasFormDirty(): boolean {
    const editing = this.editingRule();
    if (!editing) {
      return this.formDescription.trim().length > 0 || Number(this.formPriority) !== 0;
    }
    return (
      editing.description !== this.formDescription.trim() ||
      editing.priority !== Number(this.formPriority) ||
      editing.enabled !== this.formEnabled
    );
  }

  requestCloseFormModal(): void {
    if (!this.hasFormDirty()) {
      this.formModalVisible.set(false);
      return;
    }
    this.discardModalRef = this.modal.create({
      nzTitle: undefined,
      nzContent: this.discardFormConfirmTpl,
      nzFooter: null,
      nzClosable: false,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  confirmDiscardForm(): void {
    this.discardModalRef?.close();
    this.discardModalRef = null;
    this.formModalVisible.set(false);
  }

  cancelDiscardForm(): void {
    this.discardModalRef?.close();
    this.discardModalRef = null;
  }

  submitRuleForm(): void {
    const pid = this.project?.id;
    const description = (this.formDescription || '').trim();
    const priority = Number(this.formPriority);
    if (!pid || !description || this.formSubmitting()) {
      return;
    }
    if (!Number.isInteger(priority) || priority < 0 || priority > 999) {
      this.message.warning('优先级必须为 0–999 的整数');
      return;
    }

    this.formSubmitting.set(true);
    const editing = this.editingRule();
    const req$ = editing
      ? this.botConfigService.updateProjectRule(pid, editing.id, {
          description,
          priority,
          enabled: this.formEnabled,
        })
      : this.botConfigService.createProjectRule(pid, {
          description,
          priority,
          enabled: this.formEnabled,
        });

    req$
      .pipe(
        finalize(() => this.formSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: () => {
          this.formModalVisible.set(false);
          this.message.success(editing ? '已更新项目共享规则' : '已新增项目共享规则');
          this.reloadRequested.emit();
        },
        error: err => {
          this.message.error(err?.error?.message || '保存项目规则失败，请重试');
        },
      });
  }

  onToggleRuleEnabled(rule: ProjectSharedRule, nextEnabled: boolean): void {
    const pid = this.project?.id;
    if (!pid || !this.canManage) {
      return;
    }
    this.botConfigService
      .updateProjectRule(pid, rule.id, { enabled: nextEnabled })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success(nextEnabled ? '已启用项目规则' : '已停用项目规则');
          this.reloadRequested.emit();
        },
        error: err => {
          this.message.error(err?.error?.message || '更新规则状态失败');
        },
      });
  }

  openDeleteConfirm(rule: ProjectSharedRule): void {
    const pid = this.project?.id;
    if (!pid || !this.canManage || this.impactLoading()) {
      return;
    }
    this.deletingRule.set(rule);
    this.deleteImpact.set(null);
    this.impactLoading.set(true);

    this.botConfigService
      .getProjectRuleImpact(pid, rule.id)
      .pipe(
        finalize(() => this.impactLoading.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: impact => {
          this.deleteImpact.set(impact);
          this.deleteModalRef = this.modal.create({
            nzTitle: undefined,
            nzContent: this.deleteImpactConfirmTpl,
            nzFooter: null,
            nzClosable: false,
            nzMaskClosable: false,
            nzWidth: 449,
            nzClassName: 'agno-confirm-modal',
          });
        },
        error: err => {
          this.message.error(err?.error?.message || '获取删除影响范围失败，请重试');
        },
      });
  }

  cancelDeleteRule(): void {
    this.deleteModalRef?.close();
    this.deleteModalRef = null;
    this.deletingRule.set(null);
    this.deleteImpact.set(null);
  }

  confirmDeleteRule(): void {
    const pid = this.project?.id;
    const rule = this.deletingRule();
    if (!pid || !rule || this.deleteSubmitting()) {
      return;
    }
    this.deleteSubmitting.set(true);
    this.botConfigService
      .deleteProjectRule(pid, rule.id)
      .pipe(
        finalize(() => this.deleteSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: () => {
          this.cancelDeleteRule();
          this.message.success('已删除项目共享规则并解除相关群引用');
          this.reloadRequested.emit();
        },
        error: err => {
          if (err?.status === 404) {
            this.cancelDeleteRule();
            this.reloadRequested.emit();
            return;
          }
          this.message.error(err?.error?.message || '删除项目规则失败，请重试');
        },
      });
  }

  trackByRuleId(_index: number, item: ProjectSharedRule): number {
    return item.id;
  }
}
