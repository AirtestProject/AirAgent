import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable } from 'rxjs';
import { map } from 'rxjs/operators';

/**
 * InputSchema 表单的激活状态管理
 * 当 @ 了一个带 input_schema 的数字员工时激活，替代普通 input 组件
 */

export interface SchemaFormWorker {
  /** 主页为数字 pk；内嵌页（005-embed-composer-parity）以 name 作员工标识，
   *  经 worker.name 消费（activate 时 id 传 0 占位，embed 不使用） */
  id: number;
  name: string;
  displayName: string;
  avatar: string;
}

export interface SchemaFormState {
  /** 是否激活表单模式 */
  active: boolean;
  /** 触发表单的数字员工信息 */
  worker: SchemaFormWorker | null;
  /** input_schema JSON */
  schema: Record<string, unknown> | null;
  /** 当前表单数据 */
  formData: Record<string, unknown> | null;
  /** 表单是否合法 */
  formValid: boolean;
}

const INITIAL_STATE: SchemaFormState = {
  active: false,
  worker: null,
  schema: null,
  formData: null,
  formValid: false,
};

@Injectable({ providedIn: 'root' })
export class InputSchemaFormStateService {
  private state$ = new BehaviorSubject<SchemaFormState>({ ...INITIAL_STATE });

  /** 完整状态流 */
  readonly schemaFormState$: Observable<SchemaFormState> = this.state$.asObservable();

  /** 是否处于表单模式 */
  readonly isActive$: Observable<boolean> = this.state$.pipe(map(s => s.active));

  /** 当前快照 */
  get snapshot(): SchemaFormState {
    return this.state$.value;
  }

  /** 激活表单模式 */
  activate(worker: SchemaFormWorker, schema: Record<string, unknown>): void {
    this.state$.next({
      active: true,
      worker,
      schema,
      formData: null,
      formValid: false,
    });
  }

  /** 退出表单模式 */
  deactivate(): void {
    this.state$.next({ ...INITIAL_STATE });
  }

  /** 更新表单数据和校验状态 */
  updateFormData(data: Record<string, unknown>, valid: boolean): void {
    const current = this.state$.value;
    if (!current.active) return;
    this.state$.next({
      ...current,
      formData: data,
      formValid: valid,
    });
  }
}
