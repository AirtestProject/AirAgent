import { Component, Input, OnInit, OnDestroy, OnChanges, SimpleChanges, inject, ViewChild, TemplateRef } from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService, NzModalRef } from 'ng-zorro-antd/modal';
import { KnowledgeReviewService, KnowledgeReviewItem, KnowledgeReviewPanelData, ReviewStatusUpdatedEvent, ReviewSessionSupersededEvent } from '../../../services/preview/knowledge-review.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { SessionStreamStore } from '../../store/session-stream.store';
import { environment } from '../../../../environments/environment';

interface ReviewItemViewModel {
  item: KnowledgeReviewItem;
  /** 是否展开拒绝输入框 */
  showRejectInput: boolean;
  rejectReason: string;
  /** 操作中 */
  loading: boolean;
  /** 预解析的 diff 行（懒解析，翻到当前页时才填充） */
  diffLines: Array<{ text: string; type: 'add' | 'del' | 'hunk' | 'meta' | 'normal' }> | null;
  /** 预计算：文件名 */
  fileName: string;
  /** 预计算：操作人 */
  operator: string;
  /** 预计算：更新时间 */
  formattedUpdateAt: string;
  /** 预计算：全局序号（分页后由 rebuildPage 填充） */
  globalIndex: number;
  /** 预计算：状态标签 */
  statusLabel: string;
}

interface ReviewGroup {
  mode: 'added' | 'modified' | 'deleted';
  label: string;
  items: ReviewItemViewModel[];
}

@Component({
  selector: 'app-knowledge-review-panel',
  templateUrl: './knowledge-review-panel.component.html',
  styleUrls: ['./knowledge-review-panel.component.less'],
})
export class KnowledgeReviewPanelComponent implements OnInit, OnDestroy, OnChanges {
  @Input() reviewData: KnowledgeReviewPanelData | null = null;
  @ViewChild('confirmApproveTpl', { static: true }) confirmApproveTpl!: TemplateRef<any>;
  @ViewChild('confirmRejectTpl', { static: true }) confirmRejectTpl!: TemplateRef<any>;

  groups: ReviewGroup[] = [];
  batchComment = '';
  batchLoading = false;
  /** 审核已过期，所有操作 disable */
  isExpired = false;

  /** 分页 */
  pageIndex = 1;
  readonly pageSize = 60;
  /** 当前页的分组视图（预计算） */
  pagedGroups: ReviewGroup[] = [];
  totalPages = 1;

  private _flatItems: ReviewItemViewModel[] = [];

  private confirmModalRef: NzModalRef | null = null;
  private readonly reviewBaseUrl = `${environment.serverHost}/knowledge/reviews`;
  private readonly sessionStreamStore = inject(SessionStreamStore);
  private destroy$ = new Subject<void>();

  /** 预计算的统计数据（避免模板热点调用） */
  totalCount = 0;
  processedCount = 0;
  pendingCount = 0;

  get pendingItems(): ReviewItemViewModel[] {
    return this._flatItems.filter(vm => vm.item.status === 'pending');
  }

  private get groupName(): string {
    return (this.userRole.getSelectTeam() || '').trim();
  }

  /** 当前审核 session 的真实 id（提交 batch_decide 时写入，不是占位） */
  private currentReviewSessionId(preferItem?: KnowledgeReviewItem): string {
    const fromPanel = (this.reviewData?.sessionId || '').trim();
    if (fromPanel) return fromPanel;
    const fromItem = (preferItem?.reviewSessionId || '').trim();
    if (fromItem) return fromItem;
    const fromReviews = (this.reviewData?.reviews ?? [])
      .map((r) => (r.reviewSessionId || '').trim())
      .find((id) => !!id);
    return fromReviews || '';
  }

  constructor(
    private reviewService: KnowledgeReviewService,
    private userRole: UserRoleService,
    private modal: NzModalService,
    private message: NzMessageService
  ) {}

  ngOnInit(): void {
    // 订阅 WS 审核状态实时更新
    this.reviewService.reviewStatusUpdated$
      .pipe(takeUntil(this.destroy$))
      .subscribe(event => this.onReviewStatusUpdated(event));

    // 订阅 WS 审核 session 过期事件
    this.reviewService.reviewSessionSuperseded$
      .pipe(takeUntil(this.destroy$))
      .subscribe(event => this.onReviewSessionSuperseded(event));
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['reviewData'] && this.reviewData) {
      this.buildGroups(this.reviewData.reviews);
      // 从卡片数据中继承过期状态
      this.isExpired = this.reviewData.active === false;
    }
  }

  private resolveStatusLabel(status: string): string {
    if (status === 'approved') return '已通过';
    if (status === 'rejected') return '已拒绝';
    return '未审核';
  }

  getStatusLabel(item: KnowledgeReviewItem): string {
    if (item.status === 'approved') return '已通过';
    if (item.status === 'rejected') return '已拒绝';
    return '未审核';
  }

  getSubmittedLabel(item: KnowledgeReviewItem): string {
    return item.submitted ? '已提交' : '未提交';
  }

  private extractFileName(path: string): string {
    if (!path) return '';
    const parts = path.split('/');
    return parts[parts.length - 1] || path;
  }

  private extractAdminName(item: KnowledgeReviewItem): string {
    if (!item.adminsSnapshot || item.adminsSnapshot.length === 0) return '';
    const admin = item.adminsSnapshot[0];
    return admin.lastName || admin.username || '';
  }

  getFileName(path: string): string {
    if (!path) return '';
    const parts = path.split('/');
    return parts[parts.length - 1] || path;
  }

  getFilePath(path: string): string {
    if (!path) return '';
    const parts = path.split('/');
    if (parts.length <= 1) return '';
    return parts.slice(0, -1).join('/');
  }

  formatTime(time: string): string {
    if (!time) return '';
    const d = new Date(time);
    if (isNaN(d.getTime())) return time;
    return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')} ${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
  }

  getAdminName(item: KnowledgeReviewItem): string {
    if (!item.adminsSnapshot || item.adminsSnapshot.length === 0) return '';
    const admin = item.adminsSnapshot[0];
    return admin.lastName || admin.username || '';
  }

  /** 获取文件条目的更新人员（优先 updateByUsername） */
  getItemOperator(item: KnowledgeReviewItem): string {
    if (item.updateByUsername) return item.updateByUsername;
    return this.getAdminName(item);
  }

  /** 将 diff 文本解析为带类型标记的行数组 */
  parseDiffLines(diff: string): Array<{ text: string; type: 'add' | 'del' | 'hunk' | 'meta' | 'normal' }> {
    if (!diff) return [];
    const decoded = this.decodeOctalEscapes(diff);
    return decoded.split('\n').map(line => {
      if (line.startsWith('+++') || line.startsWith('---')) {
        return { text: line, type: 'meta' as const };
      }
      if (line.startsWith('@@')) {
        return { text: line, type: 'hunk' as const };
      }
      if (line.startsWith('+')) {
        return { text: line, type: 'add' as const };
      }
      if (line.startsWith('-')) {
        return { text: line, type: 'del' as const };
      }
      if (line.startsWith('diff ') || line.startsWith('index ') || line.startsWith('new file') || line.startsWith('deleted file')) {
        return { text: line, type: 'meta' as const };
      }
      return { text: line, type: 'normal' as const };
    });
  }

  /** 将 git diff 中的八进制转义序列（如 \345\261\200）解码为 UTF-8 字符 */
  private decodeOctalEscapes(text: string): string {
    return text.replace(/"([^"]*?)"/g, (match, inner: string) => {
      if (!inner.includes('\\')) return match;
      const decoded = inner.replace(/\\(\d{3})/g, (_, octal) => {
        return String.fromCharCode(parseInt(octal, 8));
      });
      // 将 Latin1 编码的字节序列还原为 UTF-8
      try {
        const bytes = new Uint8Array(decoded.length);
        for (let i = 0; i < decoded.length; i++) {
          bytes[i] = decoded.charCodeAt(i);
        }
        const utf8 = new TextDecoder('utf-8').decode(bytes);
        return `"${utf8}"`;
      } catch {
        return `"${decoded}"`;
      }
    });
  }

  /** 通过单条 */
  approveItem(vm: ReviewItemViewModel): void {
    const sessionId = this.currentReviewSessionId(vm.item);
    if (!sessionId) {
      this.message.error('缺少审核 session，无法提交');
      return;
    }
    vm.loading = true;
    this.reviewService.batchApprove([vm.item.id], this.groupName, sessionId)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          // 状态更新由 WS ReviewStatusUpdated 事件驱动
          vm.loading = false;
        },
        error: () => {
          vm.loading = false;
          this.message.error('操作失败，请重试');
        }
      });
  }

  /** 点击拒绝 - 展开输入框 */
  showReject(vm: ReviewItemViewModel): void {
    vm.showRejectInput = true;
  }

  /** 确认拒绝 */
  confirmReject(vm: ReviewItemViewModel): void {
    const sessionId = this.currentReviewSessionId(vm.item);
    if (!sessionId) {
      this.message.error('缺少审核 session，无法提交');
      return;
    }
    vm.loading = true;
    this.reviewService.batchReject([vm.item.id], this.groupName, sessionId, vm.rejectReason.trim() || undefined)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          // 状态更新由 WS ReviewStatusUpdated 事件驱动
          vm.loading = false;
        },
        error: () => {
          vm.loading = false;
          this.message.error('操作失败，请重试');
        }
      });
  }

  /** 取消拒绝 */
  cancelReject(vm: ReviewItemViewModel): void {
    vm.showRejectInput = false;
    vm.rejectReason = '';
  }

  /** 批量全部通过 - 二次确认 */
  batchApproveAll(): void {
    const pendingIds = this.pendingItems.map(vm => vm.item.id);
    if (pendingIds.length === 0) {
      this.message.info('没有待审核的项目');
      return;
    }
    this.confirmModalRef = this.modal.create({
      nzContent: this.confirmApproveTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  /** 确认批量通过 */
  confirmBatchApprove(): void {
    this.confirmModalRef?.close();
    const pendingIds = this.pendingItems.map(vm => vm.item.id);
    const sessionId = this.currentReviewSessionId(this.pendingItems[0]?.item);
    if (!sessionId) {
      this.message.error('缺少审核 session，无法提交');
      return;
    }
    this.batchLoading = true;
    this.reviewService.batchApprove(pendingIds, this.groupName, sessionId)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.batchLoading = false;
        },
        error: () => {
          this.batchLoading = false;
          this.message.error('批量操作失败，请重试');
        }
      });
  }

  /** 批量全部拒绝 - 二次确认 */
  batchRejectAll(): void {
    const pendingIds = this.pendingItems.map(vm => vm.item.id);
    if (pendingIds.length === 0) {
      this.message.info('没有待审核的项目');
      return;
    }
    this.confirmModalRef = this.modal.create({
      nzContent: this.confirmRejectTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
    });
  }

  /** 确认批量拒绝 */
  confirmBatchReject(): void {
    this.confirmModalRef?.close();
    const pendingIds = this.pendingItems.map(vm => vm.item.id);
    const sessionId = this.currentReviewSessionId(this.pendingItems[0]?.item);
    if (!sessionId) {
      this.message.error('缺少审核 session，无法提交');
      return;
    }
    this.batchLoading = true;
    this.reviewService.batchReject(pendingIds, this.groupName, sessionId, this.batchComment.trim() || undefined)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.batchLoading = false;
        },
        error: () => {
          this.batchLoading = false;
          this.message.error('批量操作失败，请重试');
        }
      });
  }

  closeConfirmModal(): void {
    this.confirmModalRef?.close();
  }

  /** 处理 WS 推送的审核状态实时更新 */
  private onReviewStatusUpdated(event: ReviewStatusUpdatedEvent): void {
    // 只处理当前预览的 session
    if (!this.reviewData || event.sessionId !== this.reviewData.sessionId) return;

    for (const updated of event.reviews) {
      // 在所有 groups 中查找对应的 item
      for (const group of this.groups) {
        const vm = group.items.find(v => v.item.id === updated.id);
        if (vm) {
          vm.item.status = updated.status;
          vm.item.decidedReason = updated.decidedReason;
          vm.item.updateAt = updated.updateAt;
          vm.item.updateByUsername = updated.updateByUsername;
          // 更新预计算字段
          vm.statusLabel = this.resolveStatusLabel(updated.status);
          vm.operator = updated.updateByUsername || vm.operator;
          vm.formattedUpdateAt = this.formatTime(updated.updateAt);
          // 关闭拒绝输入框（如果打开的话）
          vm.showRejectInput = false;
          vm.loading = false;
          break;
        }
      }
    }

    // 同步更新主会话窗口中审核卡片的 stats
    this.recalcStats();
    this.syncChatCardStats();
  }

  /** 处理 WS 推送的审核 session 过期事件 */
  private onReviewSessionSuperseded(event: ReviewSessionSupersededEvent): void {
    if (!this.reviewData || event.sessionId !== this.reviewData.sessionId) return;
    this.isExpired = !event.active;
  }

  /** 重新计算 stats 并同步到 SessionStreamStore 中的历史消息 */
  private syncChatCardStats(): void {
    if (!this.reviewData) return;

    // 从当前面板的 groups 中重新统计
    const allItems = this.groups.flatMap(g => g.items);
    const newStats = {
      added: 0,
      modified: 0,
      deleted: 0,
      approved: 0,
      rejected: 0,
      pending: 0,
      total: allItems.length,
    };

    const reviewUpdates: Array<{ id: number; status: string; decidedReason?: string; updateAt?: string; updateByUsername?: string }> = [];

    for (const vm of allItems) {
      if (vm.item.mode === 'added') newStats.added++;
      else if (vm.item.mode === 'modified') newStats.modified++;
      else if (vm.item.mode === 'deleted') newStats.deleted++;

      if (vm.item.status === 'approved') newStats.approved++;
      else if (vm.item.status === 'rejected') newStats.rejected++;
      else newStats.pending++;

      // 收集每个 item 的当前状态
      reviewUpdates.push({
        id: vm.item.id,
        status: vm.item.status,
        decidedReason: vm.item.decidedReason,
        updateAt: vm.item.updateAt,
        updateByUsername: vm.item.updateByUsername,
      });
    }

    // 通过 store 更新 stats 和 reviews 原始数据，bridge 会自动同步到 chatState
    this.sessionStreamStore.patchKnowledgeReviewStats(this.reviewData.sessionId, newStats, reviewUpdates);
  }

  private buildGroups(reviews: KnowledgeReviewItem[]): void {
    const added: ReviewItemViewModel[] = [];
    const modified: ReviewItemViewModel[] = [];
    const deleted: ReviewItemViewModel[] = [];

    for (const item of reviews) {
      const vm: ReviewItemViewModel = {
        item,
        showRejectInput: false,
        rejectReason: '',
        loading: false,
        diffLines: null,
        fileName: this.extractFileName(item.path),
        operator: item.updateByUsername || this.extractAdminName(item),
        formattedUpdateAt: this.formatTime(item.updateAt),
        globalIndex: 0,
        statusLabel: this.resolveStatusLabel(item.status),
      };
      if (item.mode === 'added') added.push(vm);
      else if (item.mode === 'modified') modified.push(vm);
      else if (item.mode === 'deleted') deleted.push(vm);
    }

    this.groups = [];
    if (added.length > 0) this.groups.push({ mode: 'added', label: '新增', items: added });
    if (modified.length > 0) this.groups.push({ mode: 'modified', label: '修改', items: modified });
    if (deleted.length > 0) this.groups.push({ mode: 'deleted', label: '删除', items: deleted });
    // 重置分页并重建缓存
    this._flatItems = this.groups.flatMap(g => g.items);
    this.pageIndex = 1;
    this.rebuildPage();
  }

  /** 总页数 */
  /** 切换页码 */
  goToPage(page: number): void {
    if (page < 1 || page > this.totalPages) return;
    this.pageIndex = page;
    this.rebuildPage();
    // 滚动到顶部
    const contentEl = document.querySelector('.kr-panel__content');
    if (contentEl) contentEl.scrollTop = 0;
  }

  /** 计算当前页内某 item 的全局序号 */
  getGlobalIndex(group: ReviewGroup, localIdx: number): number {
    let offset = (this.pageIndex - 1) * this.pageSize;
    for (const g of this.pagedGroups) {
      if (g === group) {
        return offset + localIdx + 1;
      }
      offset += g.items.length;
    }
    return localIdx + 1;
  }

  /** 重新计算统计数据 */
  private recalcStats(): void {
    this.totalCount = this._flatItems.length;
    let processed = 0;
    let pending = 0;
    for (const vm of this._flatItems) {
      if (vm.item.status === 'pending') pending++;
      else processed++;
    }
    this.processedCount = processed;
    this.pendingCount = pending;
  }

  /** 重建当前页数据（仅在 pageIndex 或 groups 变化时调用） */
  private rebuildPage(): void {
    this.totalPages = Math.ceil(this._flatItems.length / this.pageSize) || 1;
    this.recalcStats();

    const start = (this.pageIndex - 1) * this.pageSize;
    const end = start + this.pageSize;
    const sliced = this._flatItems.slice(start, end);

    if (sliced.length === 0) {
      this.pagedGroups = [];
      return;
    }

    // 填充全局序号 + 懒解析 diff
    for (let i = 0; i < sliced.length; i++) {
      sliced[i].globalIndex = start + i + 1;
      if (sliced[i].diffLines === null) {
        sliced[i].diffLines = this.parseDiffLines(sliced[i].item.diff);
      }
    }

    const result: ReviewGroup[] = [];
    let currentMode: string | null = null;
    let currentGroup: ReviewGroup | null = null;

    for (const vm of sliced) {
      if (vm.item.mode !== currentMode) {
        currentMode = vm.item.mode;
        const label = currentMode === 'added' ? '新增' : currentMode === 'modified' ? '修改' : '删除';
        currentGroup = { mode: currentMode as 'added' | 'modified' | 'deleted', label, items: [] };
        result.push(currentGroup);
      }
      currentGroup!.items.push(vm);
    }

    this.pagedGroups = result;
  }
}
