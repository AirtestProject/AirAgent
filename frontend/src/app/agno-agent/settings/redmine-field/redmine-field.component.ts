import { Component, Inject, OnInit, Optional } from '@angular/core';
import { AbstractControl, FormBuilder, FormGroup, ValidationErrors, ValidatorFn, Validators } from '@angular/forms';
import { NZ_MODAL_DATA } from 'ng-zorro-antd/modal';

/** 需求管理系统 Issue 字段定义（与 issue_fields / extras schema 对齐） */
export interface RedmineDataField {
  format: 'text' | 'list' | 'searchlist' | 'date' | 'editor' | string;
  name: string;
  id: string;
  options: { id: string | number; name: string }[] | null;
  position: number;
  required: boolean;
  multiple?: boolean;
  default: unknown;
}

export interface RedmineFieldModalData {
  dataFields: RedmineDataField[];
  /** demo-page：记忆指派人等；config：配置默认字段 */
  type?: 'config' | 'demo-page';
  group?: string;
}

@Component({
  selector: 'app-redmine-field',
  templateUrl: './redmine-field.component.html',
  styleUrls: ['./redmine-field.component.less'],
})
export class RedmineFieldComponent implements OnInit {
  dataFields: RedmineDataField[] = [];
  redmineFieldsForm!: FormGroup;
  modalType: 'config' | 'demo-page' = 'config';
  groupKey = '';

  constructor(
    private fb: FormBuilder,
    @Optional() @Inject(NZ_MODAL_DATA) public data: RedmineFieldModalData | null,
  ) {}

  ngOnInit(): void {
    this.redmineFieldsForm = this.fb.group({});
    this.dataFields = this.data?.dataFields ?? [];
    this.modalType = this.data?.type ?? 'config';
    this.groupKey = this.data?.group ?? '';
    for (const field of this.dataFields) {
      this.redmineFieldsForm.addControl(
        field.id,
        this.fb.control(this.getFieldDefault(field), this.getFieldValidators(field)),
      );
    }
  }

  private getFieldValidators(field: RedmineDataField): ValidatorFn[] {
    if (!field.required) return [];
    if (field.multiple) return [this.multiRequiredValidator];
    return [Validators.required];
  }

  private multiRequiredValidator(control: AbstractControl): ValidationErrors | null {
    const value = control.value;
    return Array.isArray(value) && value.length > 0 ? null : { required: true };
  }

  private getFieldDefault(field: RedmineDataField): unknown {
    if (!field.multiple) return field.default ?? null;
    if (Array.isArray(field.default)) return field.default;
    if (field.default === null || field.default === undefined || field.default === '') return [];
    return [field.default];
  }

  isWideField(field: RedmineDataField): boolean {
    return field.id === 'subject' || field.id === 'description';
  }

  onSelectOption(value: unknown, field: RedmineDataField): void {
    if (this.modalType !== 'demo-page' || field.multiple || !this.groupKey) return;
    if (field.id === 'assigned_to_id') {
      localStorage.setItem(`${this.groupKey}_assigned_to_id`, String(value ?? ''));
    } else if (field.id === 'cf_19') {
      localStorage.setItem(`${this.groupKey}_cf_19`, String(value ?? ''));
    }
  }
}
