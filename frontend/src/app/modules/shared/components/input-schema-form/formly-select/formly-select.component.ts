import { Component, OnInit } from '@angular/core';
import { FieldType, FieldTypeConfig } from '@ngx-formly/core';

interface SelectOption {
  label: string;
  value: unknown;
}

/**
 * 共享 formly select 下拉类型（005-embed-composer-parity，副本沉淀自 agno-agent
 * input-schema-form/formly-select；原声明暂留）。selector 用 app-shared-* 前缀。
 * props.options: { label: string, value: unknown }[]
 */
@Component({
  selector: 'app-shared-formly-select',
  template: `
    <select
      class="formly-select form-control"
      [ngModel]="selectedValue"
      (ngModelChange)="onValueChange($event)">
      <option *ngIf="!props.required" value="">请选择</option>
      <option
        *ngFor="let opt of selectOptions"
        [value]="opt.value">
        {{ opt.label }}
      </option>
    </select>
  `,
  styles: [`
    .formly-select {
      height: 32px;
      padding: 0 12px;
      font-size: 13px;
      font-family: var(--agent-font-body, inherit);
      cursor: pointer;
      transition: border-color 0.15s;
      appearance: auto;
    }

    .formly-select:focus {
      border-color: var(--agent-accent, #629bfd);
      box-shadow: 0 0 0 2px var(--agent-accent-soft, rgba(63, 111, 255, 0.12));
    }
  `]
})
export class SharedFormlySelectComponent extends FieldType<FieldTypeConfig> implements OnInit {
  selectedValue: string = '';

  get selectOptions(): SelectOption[] {
    return (this.props['options'] as SelectOption[]) ?? [];
  }

  ngOnInit(): void {
    // 从 formControl 或 field.defaultValue 获取初始值
    this.selectedValue = this.formControl.value ?? (this.field as any).defaultValue ?? '';

    // 监听 formControl 值变化，同步到本地属性
    this.formControl.valueChanges.subscribe(v => {
      this.selectedValue = v ?? '';
    });
  }

  onValueChange(value: string): void {
    this.selectedValue = value;
    this.formControl.setValue(value || null);
    this.formControl.markAsTouched();
  }
}
