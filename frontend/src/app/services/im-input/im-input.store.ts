import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';

import { serializeChips } from './chip-serializer';
import { ChipSelection, ChipKind, ComposerDraft } from './im-input.types';

/**
 * 半屏输入组合草稿状态（003-halfscreen-input-selector 建立；
 * 005-embed-composer-parity 扩展 text 状态，data-model ComposerDraft）。
 * 大输入框自由文本 + 有序 selections（单一事实源）+ sending 标志；
 * 状态更新不可变；派生态走 withComputed（模板无热点方法，宪法 X）。
 */

type ImInputState = ComposerDraft;

const initialState: ImInputState = {
  text: '',
  selections: [],
  sending: false,
};

export const ImInputStore = signalStore(
  { providedIn: 'root' },
  withState(initialState),
  withComputed(store => ({
    /** 序列化预填文本（客户端预览；权威组装在服务端） */
    serializedText: computed(() => serializeChips(store.selections())),
    /** 可发送（FR-006：有文本或有选择即可发送） */
    canSend: computed(
      () => store.text().trim().length > 0 || store.selections().length > 0,
    ),
  })),
  withMethods(store => ({
    /** 追加大输入框文本（不可变更新） */
    setText(text: string): void {
      patchState(store, { text });
    },
    /** 追加选择：同 kind+ref 只保留一个（FR-004 去重），加入顺序稳定（US2 AC1/AC3） */
    addSelection(selection: ChipSelection): void {
      patchState(store, s => {
        const exists = s.selections.some(
          item => item.kind === selection.kind && item.ref === selection.ref,
        );
        return exists ? {} : { selections: [...s.selections, selection] };
      });
    },
    /** 删除指定 chip，其余保持不变（US2 AC2） */
    removeSelection(kind: ChipKind, ref: string): void {
      patchState(store, s => ({
        selections: s.selections.filter(item => !(item.kind === kind && item.ref === ref)),
      }));
    },
    /** 清空选择集 */
    clearSelections(): void {
      patchState(store, { selections: [] });
    },
    /** 发送态开关（发送流程置位/复位） */
    setSending(sending: boolean): void {
      patchState(store, { sending });
    },
    /** 发送成功后重置草稿：text + selections 一并清空（US1 AC3） */
    resetDraft(): void {
      patchState(store, { text: '', selections: [] });
    },
  })),
);

/** ImInputStore 的实例类型，供组件注入时使用 */
export type ImInputStoreType = InstanceType<typeof ImInputStore>;
