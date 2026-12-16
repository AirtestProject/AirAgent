import {
  Component,
  ElementRef,
  EventEmitter,
  Input,
  OnChanges,
  OnDestroy,
  Output,
  SimpleChanges,
  ViewChild,
  computed,
  signal,
} from '@angular/core';

import { SkillOption } from '../../../../services/im-input/im-input.types';

/**
 * 共享 `/` 技能菜单（005-embed-composer-parity，strangler 沉淀自
 * agno-agent-chat-input 的 slash-menu，presentational）：
 * `@Input` 技能选项 + 外部 query + 已选集合；过滤列表与高亮项以
 * signal/computed 预计算（禁模板热点 getter，宪法 X）；键盘 ↑/↓/Enter/Esc
 * 由宿主经编辑器转发后调用 next/prev/selectActive/close 驱动（焦点在编辑器）。
 */
@Component({
  selector: 'app-slash-skill-menu',
  templateUrl: './slash-skill-menu.component.html',
  styleUrls: ['./slash-skill-menu.component.less'],
})
export class SlashSkillMenuComponent implements OnChanges, OnDestroy {
  /** 技能选项（skillName/displayName） */
  @Input() options: SkillOption[] = [];
  /** 触发符号与光标之间的过滤词 */
  @Input() query = '';
  /** 已选技能 ref（skillId）集合：四方一致，已选不再进入菜单（去重） */
  @Input() selectedRefs: Set<string> = new Set();
  /** fixed 定位（宿主自触发上下文 caret rect 计算） */
  @Input() top = 0;
  @Input() left = 0;

  /** 选中事件（鼠标点击或键盘 Enter） */
  @Output() select = new EventEmitter<SkillOption>();

  @ViewChild('menuRef') menuRef: ElementRef<HTMLDivElement> | null = null;

  private readonly optionsSig = signal<SkillOption[]>([]);
  private readonly querySig = signal('');
  private readonly selectedSig = signal<Set<string>>(new Set());

  /** 键盘预选高亮项 */
  readonly activeIndex = signal(0);

  /** 过滤列表（computed 预计算，模板仅绑定信号——宪法 X） */
  readonly filtered = computed(() => {
    const q = this.querySig().toLowerCase();
    const selected = this.selectedSig();
    let list = this.optionsSig().filter(item => !selected.has(item.skillId));
    if (q) {
      list = list.filter(
        item =>
          item.skillName.toLowerCase().includes(q) ||
          item.displayName.toLowerCase().includes(q),
      );
    }
    return list;
  });

  private pendingRaf = 0;

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['options']) {
      this.optionsSig.set(this.options);
      this.activeIndex.set(0);
    }
    if (changes['query']) {
      this.querySig.set(this.query);
      this.activeIndex.set(0);
    }
    if (changes['selectedRefs']) {
      this.selectedSig.set(this.selectedRefs);
    }
  }

  ngOnDestroy(): void {
    if (this.pendingRaf) {
      cancelAnimationFrame(this.pendingRaf);
      this.pendingRaf = 0;
    }
  }

  /** 高亮下移（宿主转发 ArrowDown） */
  next(): void {
    this.activeIndex.update(i => Math.min(i + 1, this.filtered().length - 1));
    this.scrollToActive();
  }

  /** 高亮上移（宿主转发 ArrowUp） */
  prev(): void {
    this.activeIndex.update(i => Math.max(i - 1, 0));
    this.scrollToActive();
  }

  /** 选中当前高亮项（宿主转发 Enter） */
  selectActive(): void {
    const item = this.filtered()[this.activeIndex()];
    if (item) {
      this.select.emit(item);
    }
  }

  /** 鼠标悬停同步高亮 */
  onItemHover(index: number): void {
    this.activeIndex.set(index);
  }

  /** 鼠标点击选中；preventDefault 保持编辑器焦点（对齐主页） */
  onItemMousedown(event: MouseEvent, item: SkillOption): void {
    event.preventDefault();
    this.select.emit(item);
  }

  /** 滚动菜单容器，使高亮项进入可视区域（沉淀自主页 scrollMenuActiveItem） */
  private scrollToActive(): void {
    const container = this.menuRef?.nativeElement;
    if (!container) return;
    this.pendingRaf = requestAnimationFrame(() => {
      this.pendingRaf = 0;
      const items = container.querySelectorAll<HTMLElement>('.slash-skill-menu__item');
      const target = items[this.activeIndex()];
      if (!target) return;
      target.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    });
  }
}
