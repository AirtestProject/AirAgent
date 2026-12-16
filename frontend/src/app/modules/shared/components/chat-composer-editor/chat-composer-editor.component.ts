import {
  Component,
  ElementRef,
  EventEmitter,
  Input,
  OnDestroy,
  Output,
  ViewChild,
} from '@angular/core';
import { Subject } from 'rxjs';

import {
  SkillPrefixSkill,
  parseMessagePrefix,
  stripCompletedPrefixTokens,
} from '../../../../services/chat/skill-prefix.util';

/** `/`、`@` 触发上下文（符号与光标之间的过滤词 + 菜单定位） */
export interface ComposerTriggerState {
  kind: 'skill' | 'worker';
  query: string;
  top: number;
  left: number;
}

/** 菜单打开期间编辑器转发给宿主的导航键（宿主驱动菜单高亮/选中/关闭） */
export type ComposerMenuAction = 'up' | 'down' | 'enter' | 'escape';

export interface ComposerMenuNavigateEvent {
  kind: 'skill' | 'worker';
  action: ComposerMenuAction;
}

/**
 * 共享大输入框编辑器（005-embed-composer-parity，strangler 沉淀自
 * agno-agent-chat-input 的 contenteditable 实现，presentational）：
 * 自由文本 + `/skill`、`@worker` token 渲染、光标维护、IME 组词安全、
 * Shift+Enter 换行、Enter 提交事件、`/` 与 `@` 触发上下文探测。
 *
 * 状态与数据管道留页面侧（宪法 VII/VIII）：`@Input` 接收 token 校验源
 * （技能列表 / 已知员工展示名），`@Output` 发出文本变更 / 提交 / 触发上下文 /
 * 菜单导航键。token 解析/重建复用 services/chat/skill-prefix.util 纯函数，
 * 不内联并行解析（FR-007）。
 */
@Component({
  selector: 'app-chat-composer-editor',
  templateUrl: './chat-composer-editor.component.html',
  styleUrls: ['./chat-composer-editor.component.less'],
})
export class ChatComposerEditorComponent implements OnDestroy {
  @ViewChild('editor') editorRef: ElementRef<HTMLDivElement> | null = null;

  /** `/` token 校验源：可用技能（skillId/skillName） */
  @Input() skills: SkillPrefixSkill[] = [];
  /** `@` token 校验源：已知员工展示名（候选 ∪ 已选，支持含空格贪心匹配） */
  @Input() workerNames: string[] = [];
  @Input() placeholder = '输入消息，/ 召唤技能，@ 召唤数字员工';
  @Input() disabled = false;
  /** 当前打开的菜单（宿主决定）；打开期间编辑器将 ↑/↓/Enter/Esc 转发 menuNavigate */
  @Input() openMenu: 'skill' | 'worker' | null = null;

  /** 用户输入导致的文本变更（含 token 原文） */
  @Output() textChange = new EventEmitter<string>();
  /** 非 IME 确认键的 Enter（是否真正发送由宿主按 canSend/sending 判定） */
  @Output() submitRequest = new EventEmitter<void>();
  /** `/`、`@` 触发上下文出现/变更/消失（null = 关闭） */
  @Output() triggerChange = new EventEmitter<ComposerTriggerState | null>();
  /** 菜单打开期间的键盘导航转发 */
  @Output() menuNavigate = new EventEmitter<ComposerMenuNavigateEvent>();

  private isComposing = false;
  /** macOS Chrome: compositionend 先于 keydown(Enter) 触发，记录时间戳判定 IME 确认键 */
  private compositionEndTime = 0;
  private lastTriggerKind: 'skill' | 'worker' | null = null;
  private pendingRaf = 0;
  private readonly destroy$ = new Subject<void>();

  ngOnDestroy(): void {
    if (this.pendingRaf) {
      cancelAnimationFrame(this.pendingRaf);
      this.pendingRaf = 0;
    }
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ─── Public API（宿主编排） ───

  /** 程序化设置内容（重置/外部同步）；不触发 textChange（宿主自行同步 store） */
  setText(text: string, focusEnd = false): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    this.renderEditorWithPrefixStyles(text, focusEnd ? text.length : undefined);
    if (focusEnd) {
      el.focus({ preventScroll: true });
    }
    this.updateTrigger();
  }

  getText(): string {
    const el = this.editorRef?.nativeElement;
    return el ? this.getEditorText(el) : '';
  }

  /**
   * 以 token 替换当前触发上下文（菜单选中路径）；无触发上下文时追加到末尾
   * （按钮下拉路径）。触发 textChange（宿主统一走文本同步）。
   */
  insertToken(kind: 'skill' | 'worker', name: string): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;

    const sigil = kind === 'skill' ? '/' : '@';
    const cursorOffset = this.getCursorOffset(el);
    // 剥离零宽占位与尾部换行（contenteditable 产物），避免污染 token 后缀
    const text = (el.innerText ?? '').replace(/\u200B/g, '').replace(/\n+$/, '');
    const textUpToCursor = text.substring(0, Math.min(cursorOffset, text.length));

    const stripped = stripCompletedPrefixTokens(textUpToCursor, this.workerNames);
    const match =
      kind === 'skill'
        ? /^\/([\w\-]*)$/.exec(stripped)
        : /^@([^\s@\/]*)$/.exec(stripped);

    let newText: string;
    let caret: number;
    if (match) {
      const pos = textUpToCursor.length - stripped.length;
      const afterCursor = text.substring(Math.min(cursorOffset, text.length));
      const newToken = `${sigil}${name} `;
      newText = text.substring(0, pos) + newToken + afterCursor;
      caret = pos + newToken.length;
    } else {
      // 无触发上下文（防御路径）：置于文首保持「token 恒为前缀」的解析语义
      const newToken = `${sigil}${name} `;
      newText = newToken + text;
      caret = newToken.length;
    }

    this.renderEditorWithPrefixStyles(newText, caret);
    this.emitTriggerClose();
    this.textChange.emit(newText);
    this.focusEditor();
  }

  /**
   * 从文本中移除指定 token（及其贴附的一个空格）；返回新文本。
   * 不触发 textChange（宿主自行同步 store）。
   */
  removeToken(kind: 'skill' | 'worker', name: string): string {
    const el = this.editorRef?.nativeElement;
    if (!el) return '';
    const sigil = kind === 'skill' ? '/' : '@';
    const token = `${sigil}${name}`;
    const text = this.getEditorText(el);
    let next = text.replace(`${token} `, '');
    if (next === text) next = text.replace(` ${token}`, '');
    if (next === text) next = text.replace(token, '');
    this.renderEditorWithPrefixStyles(next);
    this.updateTrigger();
    return next;
  }

  /** 聚焦编辑器（光标置于末尾） */
  focusEditor(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    if (document.activeElement === el) return;
    // rAF 保证 DOM 已稳定（contenteditable 渲染后）；ngOnDestroy 清理
    this.pendingRaf = requestAnimationFrame(() => {
      this.pendingRaf = 0;
      if (document.activeElement !== el) {
        el.focus({ preventScroll: true });
        this.setCaretAtOffset(el, this.getEditorText(el).length);
      }
    });
  }

  // ─── 模板事件 ───

  onEditorInput(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    const cursorOffset = this.getCursorOffset(el);
    const text = this.getEditorText(el);

    // IME 组词期间不重写 DOM（否则 compositionend 丢失），但菜单过滤实时更新
    if (this.isComposing) {
      this.textChange.emit(text);
      this.updateTrigger();
      return;
    }

    this.renderEditorWithPrefixStyles(text, cursorOffset);
    this.textChange.emit(text);
    this.updateTrigger();
  }

  onKeyDown(e: KeyboardEvent): void {
    const isPlainEnter =
      e.key === 'Enter' && !e.shiftKey && !e.ctrlKey && !e.metaKey && !e.altKey;

    // IME 状态检测（对齐主页口径）：
    // - macOS Safari: compositionend 先于 keydown(Enter) → justEndedComposition
    // - macOS Chrome / Windows: keydown 先于 compositionend → e.isComposing / keyCode=229
    const justEndedComposition = Date.now() - this.compositionEndTime < 50;
    const isImeComposing =
      this.isComposing ||
      justEndedComposition ||
      e.isComposing ||
      (e as KeyboardEvent & { keyCode?: number }).keyCode === 229;

    // IME 确认 Enter 只上屏：不发送、不选中菜单项（FR-005 / US1 AC4）
    if (isPlainEnter && isImeComposing) {
      e.preventDefault();
      return;
    }
    // 输入法组词期间 ↑/↓/Enter 不被菜单或发送逻辑截获（Edge Case）
    if (isImeComposing) {
      return;
    }

    // 菜单打开：导航键转发宿主（宿主驱动高亮/选中/关闭）
    if (this.openMenu) {
      if (e.key === 'ArrowDown') {
        e.preventDefault();
        this.menuNavigate.emit({ kind: this.openMenu, action: 'down' });
        return;
      }
      if (e.key === 'ArrowUp') {
        e.preventDefault();
        this.menuNavigate.emit({ kind: this.openMenu, action: 'up' });
        return;
      }
      if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        this.menuNavigate.emit({ kind: this.openMenu, action: 'enter' });
        return;
      }
      if (e.key === 'Escape') {
        e.preventDefault();
        this.menuNavigate.emit({ kind: this.openMenu, action: 'escape' });
        return;
      }
    }

    // Enter 发送（Shift+Enter 走默认换行）
    if (isPlainEnter) {
      e.preventDefault();
      this.submitRequest.emit();
    }
  }

  onCompositionStart(): void {
    this.isComposing = true;
    this.compositionEndTime = 0;
  }

  onCompositionEnd(): void {
    this.isComposing = false;
    this.compositionEndTime = Date.now();
    this.onEditorInput();
    // 统一不在此处提交：要求用户再按 Enter 发送（与各平台 IME 行为对齐）
  }

  onEditorBlur(): void {
    this.isComposing = false;
    this.compositionEndTime = 0;
  }

  /** 仅粘贴纯文本（附件不纳入本次范围，FR-011） */
  onPaste(e: ClipboardEvent): void {
    e.preventDefault();
    const text = e.clipboardData?.getData('text/plain') ?? '';
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    const sel = window.getSelection();
    const range = sel?.rangeCount ? sel.getRangeAt(0) : null;
    if (range && el.contains(range.commonAncestorContainer)) {
      range.deleteContents();
      range.insertNode(document.createTextNode(text));
      range.collapse(false);
    } else {
      el.innerText = this.getEditorText(el) + text;
    }
    this.onEditorInput();
  }

  /** 点击容器空白处 → 聚焦编辑器末尾（对齐主页） */
  onContainerClick(event: MouseEvent): void {
    const editor = this.editorRef?.nativeElement;
    if (!editor) return;
    const target = event.target as Node | null;
    if (target && editor.contains(target)) return;
    editor.focus({ preventScroll: true });
    this.setCaretAtOffset(editor, this.getEditorText(editor).length);
  }

  // ─── 触发上下文探测（/ 与 @） ───

  /**
   * 光标前文本剥离已完成 token 后，若剩余为 `/query` 或 `@query` 则构成触发上下文；
   * 删除符号/光标移出作用域 → 发出 null 关闭（US2 AC6）。
   */
  private updateTrigger(): void {
    const el = this.editorRef?.nativeElement;
    if (!el) {
      this.emitTriggerClose();
      return;
    }

    const text = this.getEditorText(el);
    const cursorOffset = this.getCursorOffset(el);
    const textUpToCursor = text.substring(0, cursorOffset);
    const afterPrefix = stripCompletedPrefixTokens(textUpToCursor, this.workerNames);

    const slashMatch = /^\/([\w\-]*)$/.exec(afterPrefix);
    const atMatch = /^@([^\s@\/]*)$/.exec(afterPrefix);
    const kind: 'skill' | 'worker' | null = slashMatch ? 'skill' : atMatch ? 'worker' : null;
    if (!kind) {
      this.emitTriggerClose();
      return;
    }

    const rect = this.getCaretRect();
    if (!rect) {
      this.emitTriggerClose();
      return;
    }

    const query = kind === 'skill' ? (slashMatch as RegExpExecArray)[1] : (atMatch as RegExpExecArray)[1];
    const position = this.getMenuPosition(rect);
    this.lastTriggerKind = kind;
    this.triggerChange.emit({ kind, query, top: position.top, left: position.left });
  }

  private emitTriggerClose(): void {
    if (this.lastTriggerKind !== null) {
      this.lastTriggerKind = null;
      this.triggerChange.emit(null);
    }
  }

  // ─── Token 渲染（复用 parseMessagePrefix 纯函数） ───

  private renderEditorWithPrefixStyles(text: string, cursorOffset?: number): void {
    const el = this.editorRef?.nativeElement;
    if (!el) return;
    const scopedAttrName = this.getNgContentAttrName(el);
    const parsed = parseMessagePrefix(text, this.skills, this.workerNames);
    const hasValidToken = parsed.tokens.some(t => t.valid);

    if (!hasValidToken) {
      const displayText = text.endsWith('\n') ? `${text}\u200B` : text;
      // 残留 chip 检测：浏览器原生 backspace 删掉 chip 内字符时强制重建纯文本
      const hasStaleChip = !!el.querySelector('.chat-composer-editor__chip');
      if (hasStaleChip || this.getEditorText(el) !== text || el.textContent !== displayText) {
        el.textContent = displayText;
      }
      if (typeof cursorOffset === 'number') {
        this.setCaretAtOffset(el, cursorOffset);
      }
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const token of parsed.tokens) {
      if (!token.valid) {
        fragment.appendChild(document.createTextNode(token.raw));
        continue;
      }
      const chip = document.createElement('span');
      chip.className =
        token.type === 'worker'
          ? 'chat-composer-editor__chip chat-composer-editor__chip--worker'
          : 'chat-composer-editor__chip chat-composer-editor__chip--skill';
      if (scopedAttrName) {
        chip.setAttribute(scopedAttrName, '');
      }
      const sigil = token.type === 'worker' ? '@' : '/';
      chip.textContent = `${sigil}${token.name}`;
      fragment.appendChild(chip);
      // token 之后的贴附空白（parseMessagePrefix 并入 raw）原样保留在 chip 后
      const suffix = token.raw.slice(`${sigil}${token.name}`.length);
      if (suffix) {
        fragment.appendChild(document.createTextNode(suffix));
      }
    }
    if (parsed.body) {
      fragment.appendChild(document.createTextNode(parsed.body));
    }
    // 末尾孤立换行追加零宽占位，让光标显式跳到下一行（getEditorText 已剔除）
    if (text.endsWith('\n')) {
      fragment.appendChild(document.createTextNode('\u200B'));
    }

    el.textContent = '';
    el.appendChild(fragment);
    if (typeof cursorOffset === 'number') {
      this.setCaretAtOffset(el, cursorOffset);
    }
  }

  // ─── 光标与定位（沉淀自主页） ───

  private getEditorText(el: HTMLElement): string {
    return (el.innerText ?? '').replace(/\u200B/g, '');
  }

  private getCursorOffset(el: HTMLElement): number {
    const sel = window.getSelection();
    if (!sel || sel.rangeCount === 0) return 0;
    const range = sel.getRangeAt(0);
    const preRange = range.cloneRange();
    preRange.selectNodeContents(el);
    preRange.setEnd(range.startContainer, range.startOffset);
    return preRange.toString().length;
  }

  private setCaretAtOffset(el: HTMLElement, offset: number): void {
    const sel = window.getSelection();
    if (!sel) return;
    const range = document.createRange();
    const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT, null);
    let remaining = offset;
    let textNode = walker.nextNode() as Text | null;
    while (textNode) {
      if (remaining <= textNode.length) {
        range.setStart(textNode, remaining);
        range.collapse(true);
        sel.removeAllRanges();
        sel.addRange(range);
        return;
      }
      remaining -= textNode.length;
      textNode = walker.nextNode() as Text | null;
    }
    range.selectNodeContents(el);
    range.collapse(false);
    sel.removeAllRanges();
    sel.addRange(range);
  }

  private getCaretRect(): DOMRect | null {
    const sel = window.getSelection();
    if (!sel || sel.rangeCount === 0) return null;
    const range = sel.getRangeAt(0).cloneRange();
    range.collapse(true);
    const rect = range.getBoundingClientRect();
    if (!rect || (rect.top === 0 && rect.left === 0 && rect.width === 0)) return null;
    return rect;
  }

  private getMenuPosition(rect: DOMRect): { top: number; left: number } {
    const containingRect = this.getFixedContainingBlockRect();
    return {
      // 菜单向下弹出（光标行底部 + 4px）：内嵌半屏容器顶部空间有限，向上会被遮挡
      top: rect.bottom - containingRect.top + 4,
      left: rect.left - containingRect.left,
    };
  }

  /** fixed 定位菜单的包含块修正：祖先存在 transform/filter 等时以其为基准 */
  private getFixedContainingBlockRect(): { top: number; left: number } {
    let node = this.editorRef?.nativeElement?.parentElement ?? null;
    while (node) {
      const style = window.getComputedStyle(node);
      if (this.createsFixedContainingBlock(style)) {
        const rect = node.getBoundingClientRect();
        return { top: rect.top, left: rect.left };
      }
      node = node.parentElement;
    }
    return { top: 0, left: 0 };
  }

  private createsFixedContainingBlock(style: CSSStyleDeclaration): boolean {
    const extendedStyle = style as CSSStyleDeclaration & {
      backdropFilter?: string;
      webkitBackdropFilter?: string;
    };
    const contain = style.contain ?? '';
    const willChange = style.willChange ?? '';
    const backdropFilter = extendedStyle.backdropFilter ?? 'none';
    const webkitBackdropFilter = extendedStyle.webkitBackdropFilter ?? 'none';
    return (
      style.transform !== 'none' ||
      style.filter !== 'none' ||
      backdropFilter !== 'none' ||
      webkitBackdropFilter !== 'none' ||
      style.perspective !== 'none' ||
      /(layout|paint|strict|content)/.test(contain) ||
      /(transform|filter|backdrop-filter|perspective)/.test(willChange)
    );
  }

  private getNgContentAttrName(el: HTMLElement): string | null {
    const names = el.getAttributeNames?.() ?? [];
    return names.find(name => name.startsWith('_ngcontent-')) ?? null;
  }
}
