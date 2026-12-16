import {
  Component,
  ViewChild,
  ElementRef,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  ViewEncapsulation,
  OnInit,
  OnDestroy,
  effect,
  inject,
} from '@angular/core';
import { Subject } from 'rxjs';
import { map, distinctUntilChanged, takeUntil } from 'rxjs/operators';
import { ContextQueueStore } from '../../../store/context-queue.store';
import { ContextQueueItem } from '@domain/context-queue';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { ContextMessageService } from '../../../../services/chat/context-message.service';

@Component({
  selector: 'app-context-queue-panel',
  templateUrl: './context-queue-panel.component.html',
  styleUrls: ['./context-queue-panel.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
  encapsulation: ViewEncapsulation.None,
})
export class ContextQueuePanelComponent implements OnInit, OnDestroy {
  @ViewChild('scrollContainer') scrollContainer?: ElementRef<HTMLElement>;

  private contextQueueStore = inject(ContextQueueStore);
  private chatState = inject(AgentChatStateService);
  private contextMessageService = inject(ContextMessageService);
  private cdr = inject(ChangeDetectorRef);
  private destroy$ = new Subject<void>();

  // ─── 预计算属性 ────────────────────────────────────────────────
  showPanel = false;
  pendingItems: ContextQueueItem[] = [];
  consumedItems: ContextQueueItem[] = [];

  // ─── UI 状态 ───────────────────────────────────────────────────
  isConsumedExpanded = false;
  isPanelCollapsed = false;
  /** 当前正在编辑的 item.id，null 表示无编辑中 */
  editingItemId: number | null = null;
  /** 编辑中的内容草稿 */
  editingContent = '';

  private scrollRafId: number | null = null;

  constructor() {
    let prevPendingLength = 0;
    effect(() => {
      const items = this.contextQueueStore.activePendingItems();
      const len = items.length;
      this.pendingItems = items;
      this.showPanel = this.computeShowPanel();

      // 如果正在编辑的 item 变为已消费（不再在 pending 中），自动取消编辑
      if (this.editingItemId !== null) {
        const stillPending = items.some((it) => it.id === this.editingItemId);
        if (!stillPending) {
          this.editingItemId = null;
          this.editingContent = '';
        }
      }

      if (len > prevPendingLength) {
        this.scheduleScrollToBottom();
      }
      prevPendingLength = len;
      this.cdr.markForCheck();
    });

    effect(() => {
      this.consumedItems = this.contextQueueStore.activeConsumedItems();
      this.showPanel = this.computeShowPanel();
      this.cdr.markForCheck();
    });
  }

  ngOnInit(): void {
    this.contextQueueStore.setCurrentSession(this.chatState.getState().sessionId ?? null);

    this.chatState.state$.pipe(
      map(s => s.sessionId),
      distinctUntilChanged(),
      takeUntil(this.destroy$)
    ).subscribe((sessionId) => {
      this.contextQueueStore.setCurrentSession(sessionId ?? null);
      this.showPanel = this.computeShowPanel();
      this.cdr.markForCheck();
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
    if (this.scrollRafId != null) {
      cancelAnimationFrame(this.scrollRafId);
      this.scrollRafId = null;
    }
  }

  toggleConsumedGroup(): void {
    this.isConsumedExpanded = !this.isConsumedExpanded;
  }

  togglePanelCollapse(): void {
    this.isPanelCollapsed = !this.isPanelCollapsed;
  }

  // ─── 编辑操作 ──────────────────────────────────────────────────

  startEdit(item: ContextQueueItem): void {
    if (item.status !== 'pending') return;
    // 若已有其他 item 在编辑，先取消
    if (this.editingItemId !== null && this.editingItemId !== item.id) {
      this.cancelEdit();
    }
    this.editingItemId = item.id;
    this.editingContent = item.content;
    this.cdr.markForCheck();
    // 渲染后自动聚焦 textarea
    setTimeout(() => {
      const ta = document.querySelector<HTMLTextAreaElement>('.ctx-queue-panel__item-edit');
      if (ta) {
        ta.focus();
        ta.setSelectionRange(ta.value.length, ta.value.length);
      }
    }, 0);
  }

  cancelEdit(): void {
    this.editingItemId = null;
    this.editingContent = '';
    this.cdr.markForCheck();
  }

  async confirmEdit(item: ContextQueueItem): Promise<void> {
    const newContent = this.editingContent.trim();
    if (!newContent || newContent === item.content) {
      this.cancelEdit();
      return;
    }
    const sessionId = this.chatState.getState().sessionId ?? '';
    const editingId = this.editingItemId;
    // 先退出编辑态（非乐观更新，等 WS ContextMessageUpdated 确认）
    this.editingItemId = null;
    this.editingContent = '';
    this.cdr.markForCheck();

    await this.contextMessageService.updateContextMessage(editingId!, sessionId, newContent);
  }

  onEditKeydown(event: KeyboardEvent, item: ContextQueueItem): void {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      this.confirmEdit(item);
    } else if (event.key === 'Escape') {
      this.cancelEdit();
    }
  }

  onEditInput(event: Event): void {
    this.editingContent = (event.target as HTMLTextAreaElement).value;
  }

  // ─── 删除 ──────────────────────────────────────────────────────

  removeItem(item: ContextQueueItem): void {
    if (item.status !== 'pending') return;
    const sessionId = this.chatState.getState().sessionId ?? '';
    if (!sessionId) return;
    this.contextMessageService.deleteContextMessage(item.id, sessionId).catch(() => {});
  }

  trackById(_: number, item: ContextQueueItem): number {
    return item.id;
  }

  getItemTooltip(item: ContextQueueItem): string {
    const creator = item.createdByUsername || '-';
    return `${item.content}\n创建人：${creator}`;
  }

  private computeShowPanel(): boolean {
    return this.contextQueueStore.shouldShowPanel();
  }

  private scheduleScrollToBottom(): void {
    if (this.scrollRafId != null) return;
    this.scrollRafId = requestAnimationFrame(() => {
      this.scrollRafId = null;
      const el = this.scrollContainer?.nativeElement;
      if (el) el.scrollTop = el.scrollHeight;
    });
  }
}
