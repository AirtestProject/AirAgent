import { ChangeDetectionStrategy, Component, Input, TemplateRef } from '@angular/core';

/**
 * 指标说明气泡：hover 展示 4 行说明卡片（指标名 / 含义 / 公式 / 来源）。
 * 复用 ng-zorro 的 nz-tooltip + nz-icon。
 * 两种触发模式：
 *  - `icon`（默认）：在指标名后呈现 ⓘ 图标，hover 图标触发。
 *  - `text`：以投影进来的文字（<ng-content>）作为触发区，文字带虚线下划线 + cursor:help。
 * 若需要自定义 tooltip 内容（非标准三行结构），传入 `customTpl`。
 */
@Component({
  selector: 'app-metric-tip-icon',
  template: `
    <span
      *ngIf="mode === 'icon'; else textTrigger"
      class="dd-th-info"
      nz-tooltip
      [nzTooltipTitle]="customTpl || tipTpl"
      nzTooltipPlacement="top"
      [nzTooltipOverlayStyle]="overlayStyle"
      (click)="$event.stopPropagation()"
      [attr.aria-label]="title + ' 指标说明'"
    >
      <i nz-icon nzType="info-circle" nzTheme="outline" aria-hidden="true"></i>
    </span>

    <ng-template #textTrigger>
      <span
        class="dd-th-text"
        nz-tooltip
        [nzTooltipTitle]="customTpl || tipTpl"
        nzTooltipPlacement="top"
        [nzTooltipOverlayStyle]="overlayStyle"
        (click)="$event.stopPropagation()"
        [attr.aria-label]="title + ' 指标说明'"
      >
        <ng-content></ng-content>
      </span>
    </ng-template>

    <ng-template #tipTpl>
      <div class="dd-metric-tip">
        <div class="dd-metric-tip__title">{{ title }}</div>
        <div class="dd-metric-tip__row">
          <span class="dd-metric-tip__label">指标含义：</span>
          <span class="dd-metric-tip__value">{{ meaning }}</span>
        </div>
        <div class="dd-metric-tip__row">
          <span class="dd-metric-tip__label">计算公式：</span>
          <span class="dd-metric-tip__value">{{ formula || '/' }}</span>
        </div>
        <div class="dd-metric-tip__row">
          <span class="dd-metric-tip__label">原始数据来源：</span>
          <span class="dd-metric-tip__value">{{ source }}</span>
        </div>
      </div>
    </ng-template>
  `,
  styles: [
    `
      :host {
        display: inline-flex;
        align-items: center;
        line-height: 1;
      }

      .dd-th-info {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        vertical-align: -0.18em;
        width: 14px;
        height: 14px;
        border-radius: 50%;
        color: inherit;
        opacity: 0.7;
        cursor: help;
        transition: opacity 0.15s ease;

        i {
          font-size: 14px;
          line-height: 1;
          display: inline-flex;
          align-items: center;
          justify-content: center;
        }

        &:hover {
          opacity: 1;
        }
      }

      .dd-th-text {
        cursor: help;
        transition: opacity 0.15s ease;
        opacity: 0.85;

        &:hover {
          opacity: 1;
        }
      }

      .dd-metric-tip {
        padding: 2px 0;
        min-width: 240px;
      }

      .dd-metric-tip__title {
        font-size: 14px;
        font-weight: 600;
        color: #fff;
        margin-bottom: 10px;
        line-height: 20px;
        white-space: nowrap;
      }

      .dd-metric-tip__row {
        display: flex;
        gap: 8px;
        margin-bottom: 6px;
        font-size: 13px;
        line-height: 18px;
        white-space: nowrap;

        &:last-child {
          margin-bottom: 0;
        }
      }

      .dd-metric-tip__label {
        flex-shrink: 0;
        color: rgba(255, 255, 255, 0.65);
        white-space: nowrap;
      }

      .dd-metric-tip__value {
        color: rgba(255, 255, 255, 0.9);
        white-space: nowrap;
      }
    `,
  ],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class MetricTipIconComponent {
  @Input() title = '';
  /** 触发模式：'icon' 展示 ⓘ 图标，'text' 以投影文字为触发区 */
  @Input() mode: 'icon' | 'text' = 'icon';
  @Input() meaning = '';
  /** 计算公式，空值或 '/' 表示无 */
  @Input() formula = '/';
  @Input() source = 'QA Agent';
  /** 自定义 tooltip 内容模板；提供时覆盖默认三行结构 */
  @Input() customTpl: TemplateRef<unknown> | null = null;
  @Input() overlayStyle: Record<string, string> = { 'max-width': 'none' };
}
