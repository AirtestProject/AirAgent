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

import { WorkerOption } from '../../../../services/im-input/im-input.types';

/** 菜单行（预计算分隔线标志，模板无热点 getter，宪法 X） */
export interface AtWorkerMenuRow {
  item: WorkerOption;
  /** 该行前是否渲染 others 分隔线（第一个 others 项之前） */
  showDivider: boolean;
}

/**
 * 共享 `@` 数字员工菜单（005-embed-composer-parity，strangler 沉淀自
 * agno-agent-chat-input 的 at-menu，presentational）：
 * `@Input` 员工选项 + 外部 query + 已选集合；`isOnline===false` 不进列表；
 * 过滤（名称/显示名/描述）与高亮以 signal/computed 预计算；键盘 ↑/↓/Enter/Esc
 * 由宿主经编辑器转发后调用 next/prev/selectActive 驱动（焦点在编辑器）。
 */
@Component({
  selector: 'app-at-worker-menu',
  templateUrl: './at-worker-menu.component.html',
  styleUrls: ['./at-worker-menu.component.less'],
})
export class AtWorkerMenuComponent implements OnChanges, OnDestroy {
  /** 员工选项（id/name/displayName/description/avatar/isOnline/inputSchema/section） */
  @Input() options: WorkerOption[] = [];
  /** 触发符号与光标之间的过滤词 */
  @Input() query = '';
  /** 已选员工 ref 集合：四方一致，已选不再进入菜单（对齐主页排除已召唤） */
  @Input() selectedRefs: Set<string> = new Set();
  /** fixed 定位（宿主自触发上下文 caret rect 计算） */
  @Input() top = 0;
  @Input() left = 0;

  /** 选中事件（鼠标点击或键盘 Enter） */
  @Output() select = new EventEmitter<WorkerOption>();

  @ViewChild('menuRef') menuRef: ElementRef<HTMLDivElement> | null = null;

  private readonly optionsSig = signal<WorkerOption[]>([]);
  private readonly querySig = signal('');
  private readonly selectedSig = signal<Set<string>>(new Set());

  /** 键盘预选高亮项 */
  readonly activeIndex = signal(0);

  /** 过滤列表：排除离线与已选 + query 过滤（computed 预计算——宪法 X） */
  readonly filtered = computed(() => {
    const q = this.querySig().trim().toLowerCase();
    const selected = this.selectedSig();
    let list = this.optionsSig().filter(
      item => item.isOnline !== false && !selected.has(item.id),
    );
    if (q) {
      list = list.filter(
        item =>
          item.displayName.toLowerCase().includes(q) ||
          item.name.toLowerCase().includes(q) ||
          (item.description ?? '').toLowerCase().includes(q),
      );
    }
    return list;
  });

  /** 行列表（含 others 分隔线标志，预计算） */
  readonly rows = computed<AtWorkerMenuRow[]>(() => {
    const list = this.filtered();
    return list.map((item, i) => ({
      item,
      showDivider: i > 0 && item.section === 'others' && list[i - 1].section !== 'others',
    }));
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
  onItemMousedown(event: MouseEvent, item: WorkerOption): void {
    event.preventDefault();
    this.select.emit(item);
  }

  /** 滚动菜单容器，使高亮项进入可视区域（沉淀自主页 scrollMenuActiveItem） */
  private scrollToActive(): void {
    const container = this.menuRef?.nativeElement;
    if (!container) return;
    this.pendingRaf = requestAnimationFrame(() => {
      this.pendingRaf = 0;
      const items = container.querySelectorAll<HTMLElement>('.at-worker-menu__item');
      const target = items[this.activeIndex()];
      if (!target) return;
      target.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    });
  }
}
