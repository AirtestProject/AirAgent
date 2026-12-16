import { Component, OnDestroy, OnInit, TemplateRef, ViewChild } from '@angular/core';
import { Subject } from 'rxjs';
import { debounceTime, distinctUntilChanged, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';
import { ModelPricingService } from '../../../services/settings/model-pricing.service';
import { FixedPricing, ModelPricing, Pricing, TieredPricing } from '../../../services/settings/model-pricing.service';

// ---------------------------------------------------------------------------
// 表单内部类型
// ---------------------------------------------------------------------------

/** 计费卡片内的单行：token 类型名 + 价格 */
export interface PriceRow {
  usageType: string;
  price: number | null;
}

/** 固定计费卡片 */
interface FixedCard {
  rows: PriceRow[];
}

/** 阶梯计费卡片（含上限） */
interface TieredCard {
  upTo: number | null;
  rows: PriceRow[];
}

// ---------------------------------------------------------------------------
// pricing <-> 表单 工具函数
// ---------------------------------------------------------------------------

function pricingObjectToRows(obj: Record<string, unknown>): PriceRow[] {
  const SKIP_KEYS = new Set(['type', 'policy', 'tiers', 'upTo', 'up_to']);
  return Object.entries(obj)
    .filter(([k]) => !SKIP_KEYS.has(k))
    .map(([k, v]) => ({
      usageType: k,
      price: (v as { weight?: number | null })?.weight ?? null,
    }));
}

function rowsToWeightObject(rows: PriceRow[]): Record<string, { weight: number | null }> {
  const result: Record<string, { weight: number | null }> = {};
  for (const row of rows) {
    if (row.usageType.trim()) {
      result[row.usageType.trim()] = { weight: row.price };
    }
  }
  return result;
}

@Component({
  selector: 'app-agno-agent-model-config',
  templateUrl: './agno-agent-model-config.component.html',
  styleUrls: ['./agno-agent-model-config.component.less'],
})
export class AgnoAgentModelConfigComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();

  loading = false;
  dataList: ModelPricing[] = [];
  total = 0;
  pageIndex = 1;
  readonly pageSize = 10;
  searchValue = '';
  private search$ = new Subject<string>();

  // ── 表单弹窗 ──
  modalVisible = false;
  modalMode: 'create' | 'edit' = 'create';
  editingId: number | null = null;
  submitting = false;

  formModelName = '';
  formPricingType: 'fixed' | 'tiered' = 'fixed';
  formIsActive = true;
  /** 阶梯计费的 policy（编辑时保留原值，新建时默认 prompt_tokens） */
  formTieredPolicy = 'prompt_tokens';
  /** 固定计费卡片 */
  formFixedCard: FixedCard = { rows: [{ usageType: 'input_tokens', price: null }, { usageType: 'output_tokens', price: null }] };
  /** 阶梯计费卡片列表 */
  formTieredCards: TieredCard[] = [{ upTo: null, rows: [{ usageType: 'input_tokens', price: null }, { usageType: 'output_tokens', price: null }] }];

  // ── 全局确认弹窗 ──
  @ViewChild('deleteConfirmTpl') deleteConfirmTpl!: TemplateRef<unknown>;
  @ViewChild('syncConfirmTpl') syncConfirmTpl!: TemplateRef<unknown>;
  private deleteModalRef: NzModalRef | null = null;
  private syncModalRef: NzModalRef | null = null;
  deletingRecord: ModelPricing | null = null;
  syncingRecord: ModelPricing | null = null;

  constructor(
    private modelPricingService: ModelPricingService,
    private message: NzMessageService,
    private modal: NzModalService
  ) {}

  ngOnInit(): void {
    this.loadData();
    this.search$
      .pipe(debounceTime(300), distinctUntilChanged(), takeUntil(this.destroy$))
      .subscribe((v) => { this.searchValue = v; this.pageIndex = 1; this.loadData(); });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  onSearch(value: string): void {
    this.search$.next(value);
  }

  loadData(): void {
    this.loading = true;
    const offset = (this.pageIndex - 1) * this.pageSize;
    const query = {
      ...(this.searchValue.trim() ? { modelName: this.searchValue.trim() } : {}),
      limit: this.pageSize,
      offset,
    };
    this.modelPricingService.list(query).pipe(takeUntil(this.destroy$)).subscribe({
      next: (res) => {
        this.dataList = Array.isArray(res?.results) ? res.results : [];
        this.total = res?.count ?? 0;
        this.loading = false;
      },
      error: () => { this.message.error('加载模型列表失败'); this.loading = false; },
    });
  }

  onPageIndexChange(index: number): void {
    this.pageIndex = index;
    this.loadData();
  }

  // ---------------------------------------------------------------------------
  // 表格展示辅助
  // ---------------------------------------------------------------------------

  getPricingTypeLabel(pricing: Pricing): string {
    return pricing.type === 'fixed' ? '固定计费' : '阶梯计费';
  }

  getFixedLines(pricing: FixedPricing): string[] {
    return Object.entries(pricing)
      .filter(([k]) => k !== 'type')
      .map(([k, v]) => `${k}: ${(v as { weight: number | null })?.weight ?? '-'}`);
  }

  getTieredTooltip(pricing: TieredPricing): string {
    const sorted = [...pricing.tiers].sort((a, b) => {
      if (a.upTo == null && b.upTo == null) return 0;
      if (a.upTo == null) return 1;
      if (b.upTo == null) return -1;
      return a.upTo - b.upTo;
    });
    return sorted.map((tier, idx) => {
      const range = tier.upTo == null ? '∞' : `≤${tier.upTo}`;
      const entries = Object.entries(tier)
        .filter(([k]) => k !== 'upTo')
        .map(([k, v]) => `  ${k}: ${(v as { weight: number | null })?.weight ?? '-'}`);
      return [`第${idx + 1}阶 (${range})`, ...entries].join('\n');
    }).join('\n');
  }

  // ---------------------------------------------------------------------------
  // 启用状态
  // ---------------------------------------------------------------------------

  toggleEnabled(record: ModelPricing, enabled: boolean): void {
    this.modelPricingService.update(record.id, { isActive: enabled }).pipe(takeUntil(this.destroy$)).subscribe({
      next: () => { record.isActive = enabled; this.message.success(enabled ? '已启用' : '已禁用'); },
      error: () => { this.message.error('操作失败'); this.loadData(); },
    });
  }

  // ---------------------------------------------------------------------------
  // 弹窗开关
  // ---------------------------------------------------------------------------

  openCreateModal(): void {
    this.modalMode = 'create';
    this.editingId = null;
    this.formModelName = '';
    this.formPricingType = 'fixed';
    this.formIsActive = true;
    this.formTieredPolicy = 'prompt_tokens';
    this.formFixedCard = { rows: this.defaultRows() };
    this.formTieredCards = [{ upTo: null, rows: this.defaultRows() }];
    this.modalVisible = true;
  }

  openEditModal(record: ModelPricing): void {
    this.modalMode = 'edit';
    this.editingId = record.id;
    this.formModelName = record.modelName;
    this.formIsActive = record.isActive;
    this.formPricingType = record.pricing.type;
    this.formTieredPolicy = record.pricing.type === 'tiered' ? (record.pricing.policy || 'prompt_tokens') : 'prompt_tokens';
    if (record.pricing.type === 'fixed') {
      this.formFixedCard = { rows: pricingObjectToRows(record.pricing as unknown as Record<string, unknown>) };
      this.formTieredCards = [{ upTo: null, rows: this.defaultRows() }];
    } else {
      this.formFixedCard = { rows: this.defaultRows() };
      this.formTieredCards = record.pricing.tiers.map((t) => ({
        upTo: t.upTo ?? null,
        rows: pricingObjectToRows(t as unknown as Record<string, unknown>),
      }));
    }
    this.modalVisible = true;
  }

  openCopyModal(record: ModelPricing): void {
    this.openEditModal(record);
    this.modalMode = 'create';
    this.editingId = null;
    this.formModelName = `${record.modelName}_copy`;
  }

  onPricingTypeChange(type: 'fixed' | 'tiered'): void {
    this.formPricingType = type;
  }

  // ---------------------------------------------------------------------------
  // 卡片行操作
  // ---------------------------------------------------------------------------

  addPriceRow(rows: PriceRow[]): void {
    rows.push({ usageType: '', price: null });
  }

  removePriceRow(rows: PriceRow[], index: number): void {
    rows.splice(index, 1);
  }

  addTieredCard(): void {
    this.formTieredCards.push({ upTo: null, rows: this.defaultRows() });
  }

  removeTieredCard(index: number): void {
    this.formTieredCards.splice(index, 1);
  }

  trackByIndex(index: number): number {
    return index;
  }

  // ---------------------------------------------------------------------------
  // 提交
  // ---------------------------------------------------------------------------

  submitForm(): void {
    if (!this.formModelName.trim()) { this.message.warning('请输入模型名称'); return; }
    const pricing = this.buildPricing();
    if (!pricing) { this.message.warning('请至少添加一条计费规则'); return; }
    this.submitting = true;
    const data = { modelName: this.formModelName.trim(), pricing, isActive: this.formIsActive };
    const action$ = this.modalMode === 'edit' && this.editingId != null
      ? this.modelPricingService.update(this.editingId, data)
      : this.modelPricingService.create(data);
    action$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.message.success(this.modalMode === 'edit' ? '更新成功' : '创建成功');
        this.submitting = false;
        this.modalVisible = false;
        this.loadData();
      },
      error: () => { this.message.error('操作失败，请重试'); this.submitting = false; },
    });
  }

  // ---------------------------------------------------------------------------
  // 删除 / 同步
  // ---------------------------------------------------------------------------

  confirmDelete(record: ModelPricing): void {
    this.deletingRecord = record;
    this.deleteModalRef = this.modal.create({
      nzContent: this.deleteConfirmTpl,
      nzFooter: null, nzClosable: true, nzCentered: true,
      nzMaskClosable: false, nzWidth: 449, nzClassName: 'agno-confirm-modal',
    });
  }

  cancelDelete(): void { this.deleteModalRef?.close(); this.deletingRecord = null; }

  executeDelete(): void {
    if (!this.deletingRecord) return;
    const id = this.deletingRecord.id;
    this.deleteModalRef?.close();
    this.modelPricingService.remove(id).pipe(takeUntil(this.destroy$)).subscribe({
      next: () => { this.message.success('删除成功'); this.loadData(); },
      error: () => this.message.error('删除失败'),
    });
  }

  confirmSync(record: ModelPricing): void {
    this.syncingRecord = record;
    this.syncModalRef = this.modal.create({
      nzContent: this.syncConfirmTpl,
      nzFooter: null, nzClosable: true, nzCentered: true,
      nzMaskClosable: false, nzWidth: 449, nzClassName: 'agno-confirm-modal',
    });
  }

  cancelSync(): void { this.syncModalRef?.close(); this.syncingRecord = null; }

  executeSync(): void {
    if (!this.syncingRecord) return;
    const modelName = this.syncingRecord.modelName;
    this.syncModalRef?.close();
    this.modelPricingService.syncFromLlm(modelName).pipe(takeUntil(this.destroy$)).subscribe({
      next: () => { this.message.success('同步成功'); this.loadData(); },
      error: () => this.message.error('同步失败，请确认模型名称与 LLM 接口中一致'),
    });
  }

  // ---------------------------------------------------------------------------
  // 内部辅助
  // ---------------------------------------------------------------------------

  private defaultRows(): PriceRow[] {
    return [
      { usageType: 'input_tokens', price: null },
      { usageType: 'output_tokens', price: null },
    ];
  }

  private buildPricing(): Pricing | null {
    if (this.formPricingType === 'fixed') {
      const weights = rowsToWeightObject(this.formFixedCard.rows);
      if (!Object.keys(weights).length) return null;
      return { type: 'fixed', ...weights } as unknown as Pricing;
    }
    if (!this.formTieredCards.length) return null;
    return {
      type: 'tiered',
      policy: this.formTieredPolicy,
      tiers: this.formTieredCards.map((card) => ({
        upTo: card.upTo,
        ...rowsToWeightObject(card.rows),
      })),
    } as unknown as Pricing;
  }
}
