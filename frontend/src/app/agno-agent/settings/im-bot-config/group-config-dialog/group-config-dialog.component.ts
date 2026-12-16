import {
  Component,
  EventEmitter,
  Input,
  OnChanges,
  OnDestroy,
  Output,
  SimpleChanges,
  TemplateRef,
  ViewChild,
  computed,
  signal,
} from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';

import { getImGroupBotAccount } from '../../../../config/app.config.helpers';
import { ImBotConfigService } from '../../../../services/im-config/im-bot-config.service';
import {
  GroupAwarenessRule,
  GroupConfigDetail,
  ProjectRuleReferenceItem,
} from '../im-bot-config.types';

/**
 * 官网群配置弹出对话框（028-Im-bot-settings，Page Interaction Design）。
 * 承载单群感知总开关、运行前提提示、同项目规则引用（绑定/解绑/本群启停）与群自有规则内联 CRUD；
 * 关闭或切换「管理项目规则」前若存在未保存的规则草稿，弹出统一确认框询问是否放弃。
 */
@Component({
  selector: 'app-group-config-dialog',
  templateUrl: './group-config-dialog.component.html',
  styleUrls: ['./group-config-dialog.component.less'],
})
export class GroupConfigDialogComponent implements OnChanges, OnDestroy {
  @Input() visible = false;
  @Input() sessionId: string | null = null;
  @Input() detail: GroupConfigDetail | null = null;
  @Input() loading = false;
  @Input() loadError = false;

  @Output() closed = new EventEmitter<void>();
  @Output() reloadRequested = new EventEmitter<void>();
  @Output() detailUpdated = new EventEmitter<GroupConfigDetail>();
  @Output() manageProjectRules = new EventEmitter<number>();

  @ViewChild('discardConfirmTpl') discardConfirmTpl!: TemplateRef<unknown>;

  readonly detailSig = signal<GroupConfigDetail | null>(null);
  readonly sessionIdSig = signal<string | null>(null);
  readonly switchSaving = signal<boolean>(false);
  readonly ruleSubmitting = signal<boolean>(false);
  readonly refSubmitting = signal<boolean>(false);
  readonly applyWhitelistSubmitting = signal<boolean>(false);

  selectedAvailableRuleId: number | null = null;

  newRuleText = '';
  newRulePriority = 0;

  editingRuleId: number | null = null;
  editingText = '';
  editingPriority = 0;

  private discardModalRef: NzModalRef | null = null;
  private pendingDiscardAction: (() => void) | null = null;
  private readonly destroy$ = new Subject<void>();

  readonly dialogTitle = computed(() => {
    const d = this.detailSig();
    if (!d) {
      return `群聊感知配置 (${this.sessionIdSig() || ''})`;
    }
    const gName = (d.name || '').trim() || d.imSessionId;
    const pName = d.project?.name ? ` · ${d.project.name}` : '';
    return `${gName}${pName}`;
  });

  readonly canEnableSwitch = computed(() => {
    const d = this.detailSig();
    if (!d || this.switchSaving() || !d.canManageGroup) {
      return false;
    }
    if (d.awarenessEnabled) {
      return true;
    }
    return d.readiness?.state === 'ready';
  });

  readonly hasNoEffectiveRuleHint = computed(() => {
    const d = this.detailSig();
    return !!d && (d.missing || []).includes('no_effective_rule');
  });

  readonly canApplyWhitelist = computed(() => {
    const d = this.detailSig();
    return !!d && d.canManageGroup && !this.applyWhitelistSubmitting();
  });

  readonly readinessPillText = computed(() => {
    const r = this.detailSig()?.readiness;
    if (r?.state === 'ready') {
      return '已就绪';
    }
    return r?.state === 'not_ready' ? '未就绪' : '状态未知';
  });

  constructor(
    private botConfigService: ImBotConfigService,
    private message: NzMessageService,
    private modal: NzModalService,
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['sessionId']) {
      this.sessionIdSig.set(this.sessionId);
    }
    if (changes['detail']) {
      this.detailSig.set(this.detail);
    }
    if (changes['visible'] && !this.visible) {
      this.resetDrafts();
    }
  }

  ngOnDestroy(): void {
    this.discardModalRef?.destroy();
    this.destroy$.next();
    this.destroy$.complete();
  }

  onApplyWhitelist(): void {
    if (!this.canApplyWhitelist()) {
      return;
    }
    const cur = this.detailSig();
    if (!cur) {
      return;
    }
    this.applyWhitelistSubmitting.set(true);
    this.botConfigService
      .applySubscribeWhitelist(cur.imSessionId)
      .pipe(
        finalize(() => this.applyWhitelistSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: res => {
          this.message.success(res.message);
          this.reloadRequested.emit();
        },
        error: err => {
          this.message.error(err?.error?.message || '申请官方订阅失败，请重试');
        },
      });
  }

  hasUnsavedDraft(): boolean {
    if (this.newRuleText.trim().length > 0) {
      return true;
    }
    if (this.editingRuleId !== null) {
      const orig = this.detailSig()?.groupRules.find(r => r.id === this.editingRuleId);
      if (
        !orig ||
        orig.description !== this.editingText.trim() ||
        orig.priority !== Number(this.editingPriority)
      ) {
        return true;
      }
    }
    return false;
  }

  requestClose(): void {
    this.confirmIfUnsaved(() => {
      this.resetDrafts();
      this.closed.emit();
    });
  }

  onManageProjectRulesClick(): void {
    const pid = this.detailSig()?.project?.id;
    if (!pid) {
      return;
    }
    this.confirmIfUnsaved(() => {
      this.resetDrafts();
      this.manageProjectRules.emit(pid);
    });
  }

  confirmDiscard(): void {
    const action = this.pendingDiscardAction;
    this.pendingDiscardAction = null;
    this.discardModalRef?.close();
    this.discardModalRef = null;
    if (action) {
      action();
    }
  }

  cancelDiscard(): void {
    this.pendingDiscardAction = null;
    this.discardModalRef?.close();
    this.discardModalRef = null;
  }

  onToggleAwarenessSwitch(nextEnabled: boolean): void {
    const cur = this.detailSig();
    if (!cur || !this.canEnableSwitch()) {
      return;
    }
    this.switchSaving.set(true);
    this.botConfigService
      .updateGroupAwareness(cur.imSessionId, nextEnabled)
      .pipe(
        finalize(() => this.switchSaving.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: res => {
          const updated: GroupConfigDetail = {
            ...cur,
            awarenessEnabled: !!res.enabled,
            missing: res.missing ?? cur.missing,
          };
          this.detailSig.set(updated);
          this.detailUpdated.emit(updated);
          this.message.success(res.enabled ? '已开启群聊感知' : '已关闭群聊感知');
        },
        error: err => {
          const msg = err?.error?.message || '切换群聊感知状态失败，请重试';
          this.message.error(msg);
          if (err?.status === 409 && err?.error?.detail?.readiness) {
            const updated: GroupConfigDetail = {
              ...cur,
              readiness: err.error.detail.readiness,
              missing: err.error.detail.missing ?? cur.missing,
            };
            this.detailSig.set(updated);
            this.detailUpdated.emit(updated);
          }
        },
      });
  }

  bindSelectedProjectRule(): void {
    const cur = this.detailSig();
    const ruleId = this.selectedAvailableRuleId;
    if (!cur || !ruleId || this.refSubmitting()) {
      return;
    }
    this.refSubmitting.set(true);
    this.botConfigService
      .bindProjectRule(cur.imSessionId, ruleId)
      .pipe(
        finalize(() => this.refSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: () => {
          this.selectedAvailableRuleId = null;
          this.message.success('已绑定项目共享规则');
          this.reloadRequested.emit();
        },
        error: err => {
          const msg = err?.error?.message || '绑定项目规则失败，请重试';
          this.message.error(msg);
          if (err?.status === 409 || err?.status === 403 || err?.status === 404) {
            this.selectedAvailableRuleId = null;
            this.reloadRequested.emit();
          }
        },
      });
  }

  toggleProjectRuleLocalEnabled(refItem: ProjectRuleReferenceItem, nextEnabled: boolean): void {
    const cur = this.detailSig();
    if (!cur || this.refSubmitting()) {
      return;
    }
    this.refSubmitting.set(true);
    this.botConfigService
      .toggleProjectRuleRef(cur.imSessionId, refItem.projectRule.id, nextEnabled)
      .pipe(
        finalize(() => this.refSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: res => {
          const nextRefs = cur.projectRuleRefs.map(item =>
            item.projectRule.id === refItem.projectRule.id
              ? { ...item, localEnabled: res.localEnabled, effective: res.effective }
              : item,
          );
          const updated = this.recomputeDetailWithRules(cur, cur.groupRules, nextRefs);
          this.detailSig.set(updated);
          this.detailUpdated.emit(updated);
          this.message.success(res.localEnabled ? '已在本群启用该规则引用' : '已在本群临时停用该规则引用');
        },
        error: err => {
          this.message.error(err?.error?.message || '切换本群引用状态失败');
          if (err?.status === 409 || err?.status === 404) {
            this.reloadRequested.emit();
          }
        },
      });
  }

  unbindProjectRule(refItem: ProjectRuleReferenceItem): void {
    const cur = this.detailSig();
    if (!cur || this.refSubmitting()) {
      return;
    }
    this.refSubmitting.set(true);
    this.botConfigService
      .unbindProjectRule(cur.imSessionId, refItem.projectRule.id)
      .pipe(
        finalize(() => this.refSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: () => {
          this.message.success('已解除本群对该项目规则的引用');
          this.reloadRequested.emit();
        },
        error: err => {
          this.message.error(err?.error?.message || '解除引用失败');
        },
      });
  }

  addGroupRule(): void {
    const cur = this.detailSig();
    const description = (this.newRuleText || '').trim();
    const priority = Number(this.newRulePriority);
    if (!cur || !description || this.ruleSubmitting()) {
      return;
    }
    if (!Number.isInteger(priority) || priority < 0 || priority > 999) {
      this.message.warning('优先级必须为 0–999 的整数');
      return;
    }
    this.ruleSubmitting.set(true);
    this.botConfigService
      .createGroupRule(cur.imSessionId, { description, priority, enabled: true })
      .pipe(
        finalize(() => this.ruleSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: created => {
          this.newRuleText = '';
          this.newRulePriority = 0;
          const nextGroupRules = this.sortGroupRules([...cur.groupRules, created]);
          const updated = this.recomputeDetailWithRules(cur, nextGroupRules, cur.projectRuleRefs);
          this.detailSig.set(updated);
          this.detailUpdated.emit(updated);
          this.message.success('已新增群自有规则');
        },
        error: err => {
          this.message.error(err?.error?.message || '新增群规则失败，请检查后重试');
        },
      });
  }

  startEditGroupRule(rule: GroupAwarenessRule): void {
    this.editingRuleId = rule.id;
    this.editingText = rule.description;
    this.editingPriority = rule.priority;
  }

  cancelEditGroupRule(): void {
    this.editingRuleId = null;
    this.editingText = '';
    this.editingPriority = 0;
  }

  saveEditGroupRule(rule: GroupAwarenessRule): void {
    const cur = this.detailSig();
    const description = (this.editingText || '').trim();
    const priority = Number(this.editingPriority);
    if (!cur || !description || this.ruleSubmitting()) {
      return;
    }
    if (!Number.isInteger(priority) || priority < 0 || priority > 999) {
      this.message.warning('优先级必须为 0–999 的整数');
      return;
    }
    this.ruleSubmitting.set(true);
    this.botConfigService
      .updateGroupRule(cur.imSessionId, rule.id, { description, priority })
      .pipe(
        finalize(() => this.ruleSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: saved => {
          const nextGroupRules = this.sortGroupRules(
            cur.groupRules.map(r => (r.id === saved.id ? saved : r)),
          );
          const updated = this.recomputeDetailWithRules(cur, nextGroupRules, cur.projectRuleRefs);
          this.detailSig.set(updated);
          this.detailUpdated.emit(updated);
          this.cancelEditGroupRule();
          this.message.success('已保存群自有规则');
        },
        error: err => {
          this.message.error(err?.error?.message || '保存群规则失败，请重试');
        },
      });
  }

  toggleGroupRuleEnabled(rule: GroupAwarenessRule, nextEnabled: boolean): void {
    const cur = this.detailSig();
    if (!cur) {
      return;
    }
    this.botConfigService
      .updateGroupRule(cur.imSessionId, rule.id, { enabled: nextEnabled })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: saved => {
          const nextGroupRules = cur.groupRules.map(r => (r.id === saved.id ? saved : r));
          const updated = this.recomputeDetailWithRules(cur, nextGroupRules, cur.projectRuleRefs);
          this.detailSig.set(updated);
          this.detailUpdated.emit(updated);
        },
        error: err => {
          this.message.error(err?.error?.message || '更新群规则启停失败');
        },
      });
  }

  deleteGroupRule(rule: GroupAwarenessRule): void {
    const cur = this.detailSig();
    if (!cur || this.ruleSubmitting()) {
      return;
    }
    this.ruleSubmitting.set(true);
    this.botConfigService
      .deleteGroupRule(cur.imSessionId, rule.id)
      .pipe(
        finalize(() => this.ruleSubmitting.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: () => {
          if (this.editingRuleId === rule.id) {
            this.cancelEditGroupRule();
          }
          const nextGroupRules = cur.groupRules.filter(r => r.id !== rule.id);
          const updated = this.recomputeDetailWithRules(cur, nextGroupRules, cur.projectRuleRefs);
          this.detailSig.set(updated);
          this.detailUpdated.emit(updated);
          this.message.success('已删除群自有规则');
        },
        error: err => {
          this.message.error(err?.error?.message || '删除群规则失败');
        },
      });
  }

  trackByRuleId(_index: number, item: GroupAwarenessRule): number {
    return item.id;
  }

  trackByRefRuleId(_index: number, item: ProjectRuleReferenceItem): number {
    return item.projectRule.id;
  }

  private confirmIfUnsaved(proceed: () => void): void {
    if (!this.hasUnsavedDraft()) {
      proceed();
      return;
    }
    this.pendingDiscardAction = proceed;
    this.discardModalRef = this.modal.create({
      nzTitle: undefined,
      nzContent: this.discardConfirmTpl,
      nzFooter: null,
      nzClosable: false,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  private resetDrafts(): void {
    this.newRuleText = '';
    this.newRulePriority = 0;
    this.selectedAvailableRuleId = null;
    this.cancelEditGroupRule();
  }

  private sortGroupRules(list: GroupAwarenessRule[]): GroupAwarenessRule[] {
    return [...list].sort((a, b) => {
      if (b.priority !== a.priority) {
        return b.priority - a.priority;
      }
      return a.id - b.id;
    });
  }

  private recomputeDetailWithRules(
    cur: GroupConfigDetail,
    groupRules: GroupAwarenessRule[],
    projectRuleRefs: ProjectRuleReferenceItem[],
  ): GroupConfigDetail {
    const hasEffective =
      groupRules.some(r => r.enabled) || projectRuleRefs.some(r => r.effective);
    const filteredMissing = (cur.missing || []).filter(m => m !== 'no_effective_rule');
    if (!hasEffective) {
      filteredMissing.push('no_effective_rule');
    }
    return {
      ...cur,
      groupRules,
      projectRuleRefs,
      missing: filteredMissing,
    };
  }
}
