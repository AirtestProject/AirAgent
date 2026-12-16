import {
  Component,
  ChangeDetectorRef,
  ElementRef,
  EventEmitter,
  Input,
  OnChanges,
  OnDestroy,
  Output,
  SimpleChanges,
  ViewChild,
} from '@angular/core';
import { DomSanitizer, SafeUrl } from '@angular/platform-browser';
import { Subject, Subscription } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';

import { NzMessageService } from 'ng-zorro-antd/message';
import { NzSelectComponent, NzSelectOptionInterface } from 'ng-zorro-antd/select';

import { DigitalWorker, DwWorkerGroupInput, DwWorkerGroupMember } from '@domain/digital-worker';
import { DigitalWorkerService } from '../../../../services/digital-worker/digital-worker.service';
import {
  DigitalWorkerGroupService,
  toWorkerGroupMember,
} from '../../../../services/digital-worker/digital-worker-group.service';

/** 编辑态传入的初始数据（含员工组 id） */
export type WorkerGroupFormInitialData = DwWorkerGroupInput & { id: number };

/** 默认头像张数（与数字员工页一致） */
const DEFAULT_AVATAR_COUNT = 20;

/** 成员候选项：成员快照 + 预解析头像 */
interface MemberOption {
  member: DwWorkerGroupMember;
  avatarSrc: SafeUrl | string;
}

@Component({
  selector: 'app-dw-worker-group-form-modal',
  templateUrl: './worker-group-form-modal.component.html',
  styleUrls: ['./worker-group-form-modal.component.less'],
})
export class WorkerGroupFormModalComponent implements OnChanges, OnDestroy {
  private destroy$ = new Subject<void>();
  private loadSub?: Subscription;
  private modalScrollHandler: (() => void) | null = null;
  /** id → 成员快照（初始成员 ∪ 已加载候选），保存时据此还原成员 */
  private memberLookup = new Map<number, DwWorkerGroupMember>();

  // ── Inputs ────────────────────────────────────
  @Input() visible = false;
  @Input() formMode: 'create' | 'edit' = 'create';
  @Input() groupName = '';
  @Input() initialData: WorkerGroupFormInitialData | null = null;

  // ── Outputs ───────────────────────────────────
  @Output() visibleChange = new EventEmitter<boolean>();
  @Output() saved = new EventEmitter<void>();

  @ViewChild('titleInput') titleInput?: ElementRef<HTMLInputElement>;
  @ViewChild('memberSelect') memberSelect?: NzSelectComponent;

  readonly titleMaxLength = 50;
  readonly descriptionMaxLength = 200;

  saving = false;
  /** 提交过一次后才展示字段错误 */
  submitted = false;
  title = '';
  description = '';
  memberIds: number[] = [];
  errors = { title: false, members: false };

  memberOptions: MemberOption[] = [];
  memberOptionsLoading = false;
  memberOptionsError = false;
  memberSelectOpen = false;
  /** 选择器当前输入的关键字（用于空态文案；过滤由 nz-select 本地完成） */
  searchTerm = '';

  constructor(
    private dwService: DigitalWorkerService,
    private groupService: DigitalWorkerGroupService,
    private sanitizer: DomSanitizer,
    private message: NzMessageService,
    private cdr: ChangeDetectorRef,
  ) {}

  ngOnChanges(changes: SimpleChanges): void {
    // visible 变为 true 时按 create / edit 初始化表单
    if (changes['visible'] && this.visible && !changes['visible'].previousValue) {
      this.initForm();
    }
  }

  ngOnDestroy(): void {
    this.detachModalScrollListener();
    this.loadSub?.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
  }

  private initForm(): void {
    const initial = this.formMode === 'edit' ? this.initialData : null;
    const members = initial?.members ?? [];

    this.title = initial?.title ?? '';
    this.description = initial?.description ?? '';
    this.memberIds = members.map((member) => member.id);
    this.memberLookup = new Map(members.map((member) => [member.id, member]));
    this.submitted = false;
    this.errors = { title: false, members: false };
    this.saving = false;
    this.searchTerm = '';
    this.setMemberOptions([]);
    this.loadMemberOptions();
  }

  /** 字段变化后，已提交过的表单实时重算错误 */
  onFieldChange(): void {
    if (this.submitted) {
      this.validate();
    }
  }

  onMemberSearch(term: string): void {
    this.searchTerm = term.trim();
  }

  /** nz-select 本地过滤：候选一次性拉全，按展示名或 ID 匹配（以回调引用传给 nz-select，必须是箭头函数以保留 this） */
  readonly filterMemberOption = (searchValue: string, option: NzSelectOptionInterface): boolean => {
    const member = this.memberLookup.get(option.value as number);
    if (!member) return false;
    const keyword = (searchValue || '').trim().toLowerCase();
    if (!keyword) return true;
    return (
      member.displayName.toLowerCase().includes(keyword) || member.name.toLowerCase().includes(keyword)
    );
  };

  onMemberOpenChange(open: boolean): void {
    this.memberSelectOpen = open;
    if (open) {
      this.attachModalScrollListener();
    } else {
      this.detachModalScrollListener();
    }
  }

  retryLoad(): void {
    this.loadMemberOptions();
  }

  trackByMemberId(_: number, option: MemberOption): number {
    return option.member.id;
  }

  close(): void {
    if (this.saving) return;
    this.detachModalScrollListener();
    this.visibleChange.emit(false);
  }

  save(): void {
    if (this.saving) return;
    this.submitted = true;
    this.validate();
    if (this.errors.title || this.errors.members) {
      if (this.errors.title) {
        this.titleInput?.nativeElement.focus();
      } else {
        this.memberSelect?.focus();
      }
      return;
    }

    const data = {
      title: this.title.trim(),
      description: this.description.trim(),
      members: this.selectedMembers().map((member) => member.name),
    };
    const request =
      this.formMode === 'edit' && this.initialData
        ? this.groupService.updateGroup(this.groupName, this.initialData.id, data)
        : this.groupService.createGroup(this.groupName, data);

    this.saving = true;
    request
      .pipe(
        finalize(() => {
          this.saving = false;
          this.cdr.markForCheck();
        }),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: () => {
          this.saving = false;
          this.message.success(this.formMode === 'create' ? '创建成功' : '保存成功');
          this.close();
          this.saved.emit();
        },
        error: () => this.message.error('保存失败，请稍后重试'),
      });
  }

  private validate(): void {
    this.errors = {
      title: !this.title.trim(),
      members: this.selectedMembers().length === 0,
    };
  }

  /** 已选且能解析到快照的成员，校验与提交载荷都以它为准 */
  private selectedMembers(): DwWorkerGroupMember[] {
    return this.memberIds
      .map((id) => this.memberLookup.get(id))
      .filter((member): member is DwWorkerGroupMember => !!member);
  }

  /** 一次性拉取当前项目组可见的数字员工（不分页），之后由 nz-select 本地过滤 */
  private loadMemberOptions(): void {
    this.loadSub?.unsubscribe();
    this.memberOptionsLoading = true;
    this.memberOptionsError = false;
    this.cdr.markForCheck();

    this.loadSub = this.dwService
      .getGroupWorkerList(this.groupName)
      .pipe(
        finalize(() => {
          this.memberOptionsLoading = false;
          this.cdr.markForCheck();
        }),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: (workers) => this.setMemberOptions(workers),
        error: () => {
          this.memberOptionsError = true;
          this.cdr.markForCheck();
        },
      });
  }

  /** 选项 = 已选成员（保持 tag 可解析）+ 其余候选 */
  private setMemberOptions(workers: DigitalWorker[]): void {
    workers.forEach((worker) => {
      const member = toWorkerGroupMember(worker);
      if (!this.memberLookup.has(member.id)) {
        this.memberLookup.set(member.id, member);
      }
    });

    const options: MemberOption[] = [];
    const seen = new Set<number>();
    this.memberIds.forEach((id) => {
      const member = this.memberLookup.get(id);
      if (member) {
        options.push(this.toOption(member));
        seen.add(id);
      }
    });
    workers.forEach((worker) => {
      if (seen.has(worker.id)) return;
      const member = this.memberLookup.get(worker.id);
      if (member) {
        options.push(this.toOption(member));
        seen.add(worker.id);
      }
    });
    this.memberOptions = options;
  }

  private toOption(member: DwWorkerGroupMember): MemberOption {
    const avatar = member.avatar || '';
    return {
      member,
      avatarSrc: !avatar
        ? `assets/defaultHeaderIcons/${(member.id % DEFAULT_AVATAR_COUNT) + 1}.png`
        : avatar.startsWith('data:')
          ? this.sanitizer.bypassSecurityTrustUrl(avatar)
          : avatar,
    };
  }

  /** 弹窗内容区滚动时收起下拉，避免浮层与选择框脱节 */
  private attachModalScrollListener(): void {
    const modalBody = document.querySelector('.wk-worker-modal .ant-modal-body') as HTMLElement | null;
    if (!modalBody || this.modalScrollHandler) return;
    this.modalScrollHandler = () => {
      if (!this.memberSelectOpen) return;
      this.memberSelectOpen = false;
      this.cdr.markForCheck();
    };
    modalBody.addEventListener('scroll', this.modalScrollHandler, { passive: true });
  }

  private detachModalScrollListener(): void {
    const modalBody = document.querySelector('.wk-worker-modal .ant-modal-body') as HTMLElement | null;
    if (modalBody && this.modalScrollHandler) {
      modalBody.removeEventListener('scroll', this.modalScrollHandler);
    }
    this.modalScrollHandler = null;
  }
}
