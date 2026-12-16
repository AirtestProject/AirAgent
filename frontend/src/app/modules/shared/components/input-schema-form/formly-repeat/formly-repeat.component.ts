import { Component, OnInit } from '@angular/core';
import { FieldArrayType } from '@ngx-formly/core';

/**
 * 共享 formly repeat 类型（005-embed-composer-parity，副本沉淀自 agno-agent
 * input-schema-form/formly-repeat；原声明暂留）。selector 用 app-shared-* 前缀。
 * - 默认自带一行 input
 * - 第一行不可删除
 * - "+"只保留 icon，跟在最后一行 input 同行
 * - input + 按钮占满整行
 */
@Component({
  selector: 'app-shared-formly-repeat',
  template: `
    <div class="repeat-section">
      <div *ngFor="let f of field.fieldGroup; let i = index; let last = last" class="repeat-section__row">
        <formly-field class="repeat-section__field" [field]="f"></formly-field>
        <button type="button" class="repeat-section__icon-btn repeat-section__icon-btn--remove"
          *ngIf="i > 0"
          (click)="remove(i)" title="删除" aria-label="删除此项">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
            stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <line x1="18" y1="6" x2="6" y2="18"></line>
            <line x1="6" y1="6" x2="18" y2="18"></line>
          </svg>
        </button>
        <button type="button" class="repeat-section__icon-btn repeat-section__icon-btn--add"
          *ngIf="last"
          (click)="add()" title="添加" aria-label="添加一项">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
            stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <line x1="12" y1="5" x2="12" y2="19"></line>
            <line x1="5" y1="12" x2="19" y2="12"></line>
          </svg>
        </button>
      </div>
    </div>
  `,
  styles: [`
    :host {
      display: block;
      flex: 1;
      min-width: 0;
    }

    .repeat-section__row {
      display: flex;
      align-items: center;
      gap: 4px;
      margin-bottom: 6px;
      min-height: 28px;
    }

    .repeat-section__row:last-child {
      margin-bottom: 0;
    }

    .repeat-section__field {
      flex: 1;
      min-width: 0;
      display: flex;
      align-items: center;
    }

    .repeat-section__icon-btn {
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      width: 24px;
      height: 24px;
      border: none;
      border-radius: 6px;
      background: transparent;
      cursor: pointer;
      transition: color 0.15s, background-color 0.15s;
      padding: 0;
    }

    .repeat-section__icon-btn--remove {
      color: var(--agent-muted, #78716c);
    }

    .repeat-section__icon-btn--remove:hover {
      color: var(--agent-destructive, #dc2626);
      background: rgba(220, 38, 38, 0.06);
    }

    .repeat-section__icon-btn--add {
      color: var(--agent-accent, #629bfd);
    }

    .repeat-section__icon-btn--add:hover {
      background: var(--agent-accent-soft, rgba(63, 111, 255, 0.08));
    }

    .repeat-section__icon-btn:active {
      transform: scale(0.9);
    }
  `]
})
export class SharedFormlyRepeatComponent extends FieldArrayType implements OnInit {
  /** 确保至少有一行 input */
  ngOnInit(): void {
    if (!this.field.fieldGroup || this.field.fieldGroup.length === 0) {
      this.add();
    }
  }
}
