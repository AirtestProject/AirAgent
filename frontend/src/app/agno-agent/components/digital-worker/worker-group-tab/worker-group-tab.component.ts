import {
  Component,
  ChangeDetectorRef,
  Input,
  OnChanges,
  OnDestroy,
  OnInit,
  SimpleChanges,
  TemplateRef,
  ViewChild,
} from '@angular/core';
import { DomSanitizer, SafeUrl } from '@angular/platform-browser';
import { Subject, Subscription } from 'rxjs';
import { take, takeUntil } from 'rxjs/operators';

import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalRef, NzModalService } from 'ng-zorro-antd/modal';

import { DwWorkerGroup, DwWorkerGroupListResponse, DwWorkerGroupMember } from '@domain/digital-worker';
import { DigitalWorkerGroupService } from '../../../../services/digital-worker/digital-worker-group.service';
import { WorkerGroupFormInitialData } from '../worker-group-form-modal/worker-group-form-modal.component';

/** 默认头像张数（与数字员工页一致） */
const DEFAULT_AVATAR_COUNT = 20;
/** 卡片头像堆叠最多展示的成员数 */
const MEMBER_PREVIEW_MAX = 4;
/** 每页员工组数 */
const GROUP_PAGE_SIZE = 12;

/** 成员视图：成员快照 + 预解析头像 */
interface MemberView {
  member: DwWorkerGroupMember;
  avatarSrc: SafeUrl | string;
}

/** 列表 / 详情直接读取的预计算视图字段 */
type WorkerGroupView = DwWorkerGroup & {
  _memberViews: MemberView[];
  _memberPreview: MemberView[];
  _memberExtra: number;
};

@Component({
  selector: 'app-dw-worker-group-tab',
  templateUrl: './worker-group-tab.component.html',
  styleUrls: ['./worker-group-tab.component.less'],
})
export class WorkerGroupTabComponent implements OnInit, OnChanges, OnDestroy {
  private destroy$ = new Subject<void>();
  private groupsSub?: Subscription;

  @Input() groupName = '';

  @ViewChild('confirmModalTpl', { static: true }) confirmModalTpl!: TemplateRef<unknown>;

  groups: WorkerGroupView[] = [];
  /** 首次为当前项目组准备数据时为 true */
  loading = false;
  /** 员工组总数（分页用） */
  totalCount = 0;
  /** 当前页（1 起） */
  currentPage = 1;
  pageSize = GROUP_PAGE_SIZE;

  /** 新建 / 编辑弹窗 */
  formVisible = false;
  formMode: 'create' | 'edit' = 'create';
  formInitialData: WorkerGroupFormInitialData | null = null;

  /** 详情弹窗 */
  detailVisible = false;
  detailGroup: WorkerGroupView | null = null;

  /** 删除确认弹窗 */
  confirmModalTitle = '';
  confirmModalContent = '';
  confirmModalOkText = '确认';
  confirmModalDanger = false;

  constructor(
    private groupService: DigitalWorkerGroupService,
    private sanitizer: DomSanitizer,
    private message: NzMessageService,
    private modal: NzModalService,
    private cdr: ChangeDetectorRef,
  ) {}

  ngOnInit(): void {
    this.loadGroups();
  }

  ngOnChanges(changes: SimpleChanges): void {
    const change = changes['groupName'];
    if (change && !change.firstChange) {
      this.detailVisible = false;
      this.currentPage = 1;
      this.loadGroups();
    }
  }

  ngOnDestroy(): void {
    this.groupsSub?.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
  }

  reload(): void {
    this.loadGroups();
  }

  /** 新建后回到第 1 页，避免新组不在当前页 */
  onSaved(): void {
    if (this.formMode === 'create') {
      this.currentPage = 1;
    }
    this.loadGroups();
  }

  onPageChange(page: number): void {
    this.currentPage = page;
    this.loadGroups();
  }

  trackByGroupId(_: number, group: WorkerGroupView): number {
    return group.id;
  }

  trackByMemberId(_: number, view: MemberView): number {
    return view.member.id;
  }

  // ══════════════════════════════
  // 新建 / 编辑
  // ══════════════════════════════

  openCreate(): void {
    this.formMode = 'create';
    this.formInitialData = null;
    this.formVisible = true;
  }

  openEdit(group: WorkerGroupView, event?: Event): void {
    event?.stopPropagation();
    this.detailVisible = false;
    this.formMode = 'edit';
    this.formInitialData = {
      id: group.id,
      title: group.title,
      description: group.description,
      members: group.members,
    };
    this.formVisible = true;
  }

  // ══════════════════════════════
  // 详情
  // ══════════════════════════════

  openDetail(group: WorkerGroupView): void {
    this.detailGroup = group;
    this.detailVisible = true;
  }

  /** 卡片 role=button：Enter / Space 打开详情（Space 需阻止页面滚动） */
  onCardKeydown(event: KeyboardEvent, group: WorkerGroupView): void {
    if (event.key !== 'Enter' && event.key !== ' ') return;
    event.preventDefault();
    this.openDetail(group);
  }

  closeDetail(): void {
    this.detailVisible = false;
  }

  // ══════════════════════════════
  // 删除
  // ══════════════════════════════

  deleteGroup(group: WorkerGroupView, event?: Event): void {
    event?.stopPropagation();
    this.openConfirmModal({
      title: '确认删除？',
      content: `确定删除数字员工组「${group.title}」吗？此操作不可撤销。`,
      okText: '删除',
      danger: true,
    }).then((ok) => {
      if (!ok) return;
      this.groupService
        .deleteGroup(this.groupName, group.id)
        .pipe(takeUntil(this.destroy$))
        .subscribe({
          next: () => {
            this.message.success('删除成功');
            this.detailVisible = false;
            this.reload();
          },
          error: () => this.message.error('删除失败，请稍后重试'),
        });
    });
  }

  /** 打开统一确认弹框，返回是否确认 */
  private openConfirmModal(options: {
    title: string;
    content: string;
    okText?: string;
    danger?: boolean;
  }): Promise<boolean> {
    this.confirmModalTitle = options.title;
    this.confirmModalContent = options.content;
    this.confirmModalOkText = options.okText || '确认';
    this.confirmModalDanger = options.danger ?? false;

    return new Promise((resolve) => {
      const modalRef: NzModalRef = this.modal.create({
        nzContent: this.confirmModalTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      });
      modalRef.afterClose.pipe(take(1), takeUntil(this.destroy$)).subscribe((result) => resolve(result === 'confirm'));
    });
  }

  // ══════════════════════════════
  // 数据加载
  // ══════════════════════════════

  /** 拉取当前页：新请求会取消未完成的旧请求 */
  private loadGroups(): void {
    this.groupsSub?.unsubscribe();
    this.loading = true;
    this.cdr.markForCheck();
    this.groupsSub = this.groupService
      .getGroups(this.groupName, { limit: this.pageSize, offset: (this.currentPage - 1) * this.pageSize })
      .subscribe({
        next: (res) => this.applyGroups(res),
        error: () => {
          this.message.error('数字员工组加载失败，请稍后重试');
          this.groups = [];
          this.totalCount = 0;
          this.loading = false;
          this.cdr.markForCheck();
        },
      });
  }

  private applyGroups(res: DwWorkerGroupListResponse): void {
    const result = res.results || [];
    // 删除末页最后一条后当前页为空：回退一页重取
    if (!result.length && this.currentPage > 1) {
      this.currentPage--;
      this.loadGroups();
      return;
    }
    this.totalCount = res.count ?? 0;
    this.groups = result.map((group) => this.toView(group));
    this.loading = false;
    this.cdr.markForCheck();
  }

  /** 预计算视图字段，模板不做方法调用 */
  private toView(group: DwWorkerGroup): WorkerGroupView {
    const memberViews = (group.members || []).map((member) => ({
      member,
      avatarSrc: this.resolveAvatar(member),
    }));
    return {
      ...group,
      _memberViews: memberViews,
      _memberPreview: memberViews.slice(0, MEMBER_PREVIEW_MAX),
      _memberExtra: Math.max(0, memberViews.length - MEMBER_PREVIEW_MAX),
    };
  }

  private resolveAvatar(member: DwWorkerGroupMember): SafeUrl | string {
    const avatar = member.avatar || '';
    if (!avatar) {
      return `assets/defaultHeaderIcons/${(member.id % DEFAULT_AVATAR_COUNT) + 1}.png`;
    }
    return avatar.startsWith('data:') ? this.sanitizer.bypassSecurityTrustUrl(avatar) : avatar;
  }
}
