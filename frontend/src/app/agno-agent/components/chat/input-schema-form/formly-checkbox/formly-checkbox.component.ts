import { Component, OnDestroy, OnInit } from '@angular/core';
import { FieldType, FieldTypeConfig } from '@ngx-formly/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';

/**
 * 自定义 formly checkbox 类型（JSON Schema boolean）
 * formControl 值为 boolean
 */
@Component({
  selector: 'app-formly-checkbox',
  template: `
    <label
      nz-checkbox
      class="formly-checkbox"
      [nzChecked]="checked"
      (nzCheckedChange)="onCheckedChange($event)">
    </label>
  `,
  styles: [`
    :host {
      display: flex;
      align-items: center;
      padding-top: 6px;
      min-height: 32px;
    }

    .formly-checkbox {
      margin: 0;
    }
  `]
})
export class FormlyCheckboxComponent extends FieldType<FieldTypeConfig> implements OnInit, OnDestroy {
  checked = false;
  private readonly destroy$ = new Subject<void>();

  ngOnInit(): void {
    this.checked = this.toBoolean(this.formControl.value ?? this.field.defaultValue);
    this.formControl.valueChanges
      .pipe(takeUntil(this.destroy$))
      .subscribe((value) => {
        this.checked = this.toBoolean(value);
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  onCheckedChange(value: boolean): void {
    this.checked = value;
    this.formControl.setValue(value);
    this.formControl.markAsTouched();
  }

  private toBoolean(value: unknown): boolean {
    return value === true;
  }
}
