import { Component, EventEmitter, OnDestroy, OnInit, Output } from '@angular/core';
import { FormGroup } from '@angular/forms';
import { FormlyFieldConfig } from '@ngx-formly/core';
import { Subject, Subscription } from 'rxjs';
import { takeUntil } from 'rxjs/operators';

import {
  InputSchemaFormStateService,
  SchemaFormWorker,
} from '../../../../services/chat/input-schema-form-state.service';

/**
 * 共享结构化参数表单（005-embed-composer-parity，strangler 副本沉淀自
 * agno-agent/components/chat/input-schema-form；原声明暂留，主页切换时删除）。
 *
 * presentational 适配（R2：状态/数据管道各留本页）：
 * - 表单渲染与 InputSchemaFormStateService（root，两页共用）交互不变；
 * - 主页私有依赖（DigitalWorkerStateService / AgentChatInputRefService /
 *   HttpClientService / UserRoleService）改为 @Output 事件由宿主页面编排：
 *   refreshSchema（拉 agent_detail 重新 activate）、switchToTextMode、dismissed。
 *
 * selector 使用 app-shared-* 前缀，避免与 ChatModule 内原声明同选择器冲突。
 */

/** JSON Schema 属性定义 */
interface AnyOfMember {
  type?: string;
  items?: { type: string };
}

interface SchemaProperty {
  type?: string;
  title?: string;
  description?: string;
  default?: unknown;
  items?: { type: string };
  anyOf?: AnyOfMember[];
  minLength?: number;
  additionalProperties?: boolean;
  properties?: Record<string, SchemaProperty>;
  $ref?: string;
  enum?: (string | number)[];
  /** 后端注入的展示排序（0-n）；缺失时保持接口返回顺序 */
  internal_inject_index?: number;
  /** camelCase 兜底（若上游误做键转换） */
  internalInjectIndex?: number;
}

/** JSON Schema 定义 */
interface InputSchema {
  title?: string;
  description?: string;
  type: string;
  properties: Record<string, SchemaProperty>;
  required?: string[];
  $defs?: Record<string, SchemaProperty>;
}

@Component({
  selector: 'app-shared-input-schema-form',
  templateUrl: './input-schema-form.component.html',
  styleUrls: ['./input-schema-form.component.less'],
})
export class SharedInputSchemaFormComponent implements OnInit, OnDestroy {
  form = new FormGroup({});
  model: Record<string, unknown> = {};
  fields: FormlyFieldConfig[] = [];
  worker: SchemaFormWorker | null = null;
  active = false;

  /** 刷新 schema：宿主拉 GET /agent/digital-worker/{id}/agent_detail 后重新 activate */
  @Output() refreshSchema = new EventEmitter<SchemaFormWorker>();
  /** 切换文本输入模式：宿主 deactivate 并以普通 @worker 回显 */
  @Output() switchToTextMode = new EventEmitter<SchemaFormWorker>();
  /** 关闭表单（取消召唤）：宿主据此清理页面侧选择 */
  @Output() dismissed = new EventEmitter<SchemaFormWorker | null>();

  private destroy$ = new Subject<void>();
  private currentSchemaRef: Record<string, unknown> | null = null;
  /** 当前表单状态变化订阅，每次 loadSchema 重建表单时重置 */
  private formStatusSub?: Subscription;

  constructor(private schemaFormState: InputSchemaFormStateService) {}

  ngOnInit(): void {
    this.schemaFormState.schemaFormState$
      .pipe(takeUntil(this.destroy$))
      .subscribe(state => {
        this.active = state.active;
        this.worker = state.worker;
        // 只在 schema 引用变化时重新加载（避免 modelChange 循环）
        if (state.active && state.schema && state.schema !== this.currentSchemaRef) {
          this.currentSchemaRef = state.schema;
          this.loadSchema(state.schema as unknown as InputSchema);
        } else if (!state.active) {
          this.currentSchemaRef = null;
          this.formStatusSub?.unsubscribe();
          this.formStatusSub = undefined;
          this.fields = [];
          this.model = {};
          this.form = new FormGroup({});
        }
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    this.formStatusSub?.unsubscribe();
  }

  /** 关闭表单（取消召唤该数字员工） */
  onDismiss(): void {
    const worker = this.worker;
    this.schemaFormState.deactivate();
    this.dismissed.emit(worker);
  }

  /** 刷新数字员工的 input schema 详情（宿主经 agent_detail 端点重新 activate） */
  onRefreshSchema(): void {
    const worker = this.worker;
    if (!worker) return;
    this.refreshSchema.emit(worker);
  }

  /** 切换到普通文本输入模式（宿主 deactivate + 普通 @worker 回显） */
  onSwitchToTextMode(): void {
    const worker = this.worker;
    if (!worker) return;
    this.schemaFormState.deactivate();
    this.switchToTextMode.emit(worker);
  }

  /** 表单值变化时通知 service */
  onFormChange(): void {
    this.schemaFormState.updateFormData({ ...this.model }, this.form.valid);
  }

  /**
   * 解析 $ref 引用，将 $defs 中的定义与当前 prop 合并。
   * prop 自身的 default / description 等字段优先级更高。
   */
  private resolveRef(prop: SchemaProperty, schema: InputSchema): SchemaProperty {
    if (!prop.$ref) return prop;
    const refPath = prop.$ref;
    const match = refPath.match(/^#\/\$defs\/(.+)$/);
    if (!match) return prop;
    const defName = match[1];
    const def = schema.$defs?.[defName];
    if (!def) return prop;
    return { ...def, ...prop };
  }

  /** 读取属性上的展示排序序号；无效或缺省返回 null */
  private getInjectIndex(prop: SchemaProperty): number | null {
    const raw: unknown = prop.internal_inject_index ?? prop.internalInjectIndex;
    if (typeof raw === 'number' && Number.isFinite(raw)) return raw;
    if (typeof raw === 'string' && raw.trim() !== '') {
      const n = Number(raw);
      return Number.isFinite(n) ? n : null;
    }
    return null;
  }

  /**
   * 若任一属性带有 internal_inject_index，则按该序号升序排列；
   * 否则保持 Object.entries 的接收顺序。无序号的项排在有序号项之后，彼此保持原相对顺序。
   */
  private sortPropertyEntries(
    entries: Array<[string, SchemaProperty]>,
  ): Array<[string, SchemaProperty]> {
    const hasAnyIndex = entries.some(([, prop]) => this.getInjectIndex(prop) !== null);
    if (!hasAnyIndex) return entries;

    return entries
      .map((entry, originalIndex) => ({
        entry,
        originalIndex,
        index: this.getInjectIndex(entry[1]),
      }))
      .sort((a, b) => {
        const ai = a.index ?? Number.POSITIVE_INFINITY;
        const bi = b.index ?? Number.POSITIVE_INFINITY;
        if (ai !== bi) return ai - bi;
        return a.originalIndex - b.originalIndex;
      })
      .map(({ entry }) => entry);
  }

  /** 将 JSON Schema 转换为 formly field config 数组 */
  private loadSchema(schema: InputSchema): void {
    const requiredFields = new Set(schema.required ?? []);
    const properties = schema.properties ?? {};
    const propertyEntries = this.sortPropertyEntries(Object.entries(properties));

    const fields = propertyEntries.map(([key, prop]) => {
      const resolved = this.resolveRef(prop, schema);

      // prop 在 $ref 之外带 sibling 字段时，标签用属性自身 title 或真实 key
      const hasSiblingOverride = Object.keys(prop).some(k => k !== '$ref');
      const label = hasSiblingOverride ? prop.title || key : resolved.title || key;

      const field: FormlyFieldConfig = {
        key,
        wrappers: ['row', 'form-field'],
        props: {
          label,
          description: resolved.description || '',
          required: requiredFields.has(key),
          placeholder: resolved.description || `请输入${label}`,
        },
      };

      // 解析实际类型（处理 anyOf: [{type:'string'},{type:'null'}] 等联合类型）
      let resolvedType = resolved.type;
      let itemsType: string | undefined;
      let nullable = false;
      if (!resolvedType && resolved.anyOf) {
        const nonNullType = resolved.anyOf.find(t => t.type && t.type !== 'null');
        const nullType = resolved.anyOf.find(t => t.type === 'null');
        resolvedType = nonNullType?.type || 'string';
        if (nonNullType?.items?.type) {
          itemsType = nonNullType.items.type;
        }
        nullable = !!nullType;
      }

      // $ref 定义的 enum 只在 property 自身没有 anyOf/type 时生效
      if (resolved.enum && !resolved.anyOf) {
        resolvedType = 'enum';
      }

      switch (resolvedType) {
        case 'string':
          field.type = 'input';
          field.props!['type'] = 'text';
          if (resolved.default !== undefined) {
            field.defaultValue = resolved.default;
          }
          break;
        case 'integer':
        case 'number':
          field.type = 'input';
          field.props!['type'] = 'number';
          if (resolved.default !== undefined) {
            field.defaultValue = resolved.default;
          }
          break;
        case 'array':
          field.type = 'tag-input';
          field.wrappers = ['row'];
          field.defaultValue = [];
          if (itemsType) {
            field.props!['itemsType'] = itemsType;
          }
          if (nullable) {
            field.props!['nullable'] = true;
            field.props!['description'] = (resolved.description || '') + '（可留空）';
          }
          break;
        case 'object':
          field.type = 'json-textarea';
          field.wrappers = ['row'];
          if (nullable) {
            field.props!['nullable'] = true;
            field.props!['description'] = (resolved.description || '') + '（可留空）';
          }
          field.defaultValue = null;
          break;
        case 'enum':
          field.type = 'select';
          field.props!['options'] = (resolved.enum ?? []).map(v => ({
            label: String(v),
            value: v,
          }));
          if (resolved.default !== undefined) {
            field.defaultValue = resolved.default;
          }
          break;
        default:
          field.type = 'input';
          field.props!['type'] = 'text';
          if (resolved.default !== undefined) {
            field.defaultValue = resolved.default;
          }
          break;
      }

      return field;
    });

    // 设置 model 默认值
    const model: Record<string, unknown> = {};
    propertyEntries.forEach(([key, prop]) => {
      const resolved = this.resolveRef(prop, schema);
      if (resolved.default !== undefined) {
        model[key] = resolved.default;
      } else if (resolved.type === 'array' || resolved.anyOf?.some(t => t.type === 'array')) {
        const isNullable = resolved.anyOf?.some(t => t.type === 'null');
        model[key] = isNullable ? null : [];
      } else if (resolved.type === 'object') {
        const isNullable = resolved.anyOf?.some(t => t.type === 'null');
        model[key] = isNullable ? null : {};
      } else if (resolved.enum && !resolved.anyOf) {
        model[key] = resolved.default ?? null;
      } else {
        let rt = resolved.type;
        if (!rt && resolved.anyOf) {
          const nonNull = resolved.anyOf.find(
            (t: AnyOfMember) => t.type && t.type !== 'null',
          );
          rt = nonNull?.type || 'string';
        }
        model[key] = rt === 'integer' || rt === 'number' ? null : '';
      }
    });

    // 重新初始化 form 和赋值
    this.formStatusSub?.unsubscribe();
    this.form = new FormGroup({});
    this.model = model;
    this.fields = fields;

    // 订阅表单状态变化：Formly 构建控件 / 用户交互后同步 formValid
    this.formStatusSub = this.form.statusChanges
      .pipe(takeUntil(this.destroy$))
      .subscribe(() => this.onFormChange());

    // 立即推送初始校验状态：校验源仅来自 schema.required
    this.schemaFormState.updateFormData({ ...this.model }, requiredFields.size === 0);
  }
}
