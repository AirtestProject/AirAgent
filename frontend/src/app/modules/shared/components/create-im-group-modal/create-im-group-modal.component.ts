import { ChangeDetectionStrategy, ChangeDetectorRef, Component, Inject, OnDestroy, OnInit, Optional } from '@angular/core';
import { Subject, forkJoin, of } from 'rxjs';
import { catchError, finalize, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NZ_MODAL_DATA, NzModalRef } from 'ng-zorro-antd/modal';
import { ImGroupService, RedmineTicket, RedmineTicketMember } from '../../../../services/core/im-group.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import { UserService } from '../../../../services/core/user.service';
import { canOpenImClient, getImProductName, openImClient } from '@config/app.config.helpers';

/** 弹窗入参（通过 NzModalService.create 的 nzData 传入） */
export interface CreateImGroupModalData {
  sessionId: string;
  /** 创建群成功或检测到已有群时回调，传回 ImGroup 信息 */
  onImGroupResolved?: (imGroup: { imGroupId: string; groupName: string; status: string }) => void;
}

/** 群成员视图模型 */
interface ImMemberView {
  email: string;
  name: string;
  field: string;
  isCurrentUser: boolean;
  selected: boolean;
  locked: boolean;
}

type ModalView = 'loading' | 'form' | 'success' | 'group-exists';

/**
 * 创建 Im 澄清群弹窗（统一入口）。
 *
 * 1. GET Im-group：已建群 → group-exists 视图（前往入口）。
 * 2. 否则进入表单：并行请求 group_user（选项基准）+ redmine-ticket（选中集 + URL）。
 *    - redmine 成员命中 group_user 的选中；不在 group_user 的追加并选中；空 email 跳过。
 *    - 当前用户始终置顶、锁定、默认选中。
 * 3. URL 框可编辑，旁边刷新按钮 POST redmine-ticket/refresh，按最新 members 重算（复用 group_user）。
 * 4. 确认创建仅传 emails，群名后端生成。
 */
@Component({
  selector: 'app-create-im-group-modal',
  templateUrl: './create-im-group-modal.component.html',
  styleUrls: ['./create-im-group-modal.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class CreateImGroupModalComponent implements OnInit, OnDestroy {
  private readonly sessionId: string;

  view: ModalView = 'loading';
  readonly canOpenIm = canOpenImClient();
  readonly imName = getImProductName();
  /** 当前渲染的成员列表（含选中态 + redmine 追加项） */
  members: ImMemberView[] = [];
  /** group_user 基准列表（当前用户锁定选中，其余不选），刷新时复用 */
  private groupUsersBase: ImMemberView[] = [];
  /** 需求管理系统 URL（可编辑） */
  urlValue = '';
  refreshing = false;
  creating = false;
  successGroupId = '';
  /** 已存在群信息（group-exists 视图） */
  existingGroup: { imGroupId: string; groupName: string } | null = null;

  private destroy$ = new Subject<void>();
  private disposed = false;
  private onImGroupResolved?: CreateImGroupModalData['onImGroupResolved'];

  constructor(
    private modalRef: NzModalRef,
    private cdr: ChangeDetectorRef,
    private imGroupService: ImGroupService,
    private userRole: UserRoleService,
    private userService: UserService,
    private message: NzMessageService,
    @Optional() @Inject(NZ_MODAL_DATA) data?: CreateImGroupModalData
  ) {
    this.sessionId = data?.sessionId ?? '';
    this.onImGroupResolved = data?.onImGroupResolved;
  }

  ngOnInit(): void {
    this.resolve();
  }

  ngOnDestroy(): void {
    this.disposed = true;
    this.destroy$.next();
    this.destroy$.complete();
  }

  get selectedEmails(): string[] {
    return this.members.filter((m) => m.selected && !!m.email).map((m) => m.email);
  }

  get selectedMembers(): ImMemberView[] {
    return this.members.filter((m) => m.selected);
  }

  get canCreate(): boolean {
    return !this.creating && this.view === 'form' && this.selectedEmails.length > 0;
  }

  get canRefresh(): boolean {
    return !!this.urlValue.trim() && !this.refreshing;
  }

  trackByMember(_: number, m: ImMemberView): string {
    return m.email;
  }

  toggleMember(m: ImMemberView): void {
    if (m.locked || this.creating) return;
    m.selected = !m.selected;
    this.cdr.markForCheck();
  }

  removeMember(m: ImMemberView): void {
    if (m.locked || this.creating) return;
    m.selected = false;
    this.cdr.markForCheck();
  }

  /** 刷新需求管理系统工单：按当前 URL 请求，成功则用最新 members 重算（复用 group_user 基准） */
  refresh(): void {
    const url = this.urlValue.trim();
    if (!url || this.refreshing) return;
    this.refreshing = true;
    this.cdr.markForCheck();
    this.imGroupService
      .refreshRedmineTicket(this.sessionId, url)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          if (this.disposed) return;
          this.refreshing = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (ticket) => {
          if (ticket.enrichmentStatus === 'failed') {
            this.message.warning('刷新Redmine工单失败');
            return;
          }
          this.urlValue = ticket.sourceUrl ?? this.urlValue;
          // 重置：以 group_user 基准重新叠加最新 redmine members（旧追加项与手动选中态清空）
          this.members = this.applyRedmineToBase(this.groupUsersBase, ticket.members ?? []);
          this.cdr.markForCheck();
        },
        error: () => {
          this.message.warning('刷新Redmine工单失败');
        },
      });
  }

  /**
   * 按序解析：Im-group → (group_user + redmine-ticket 并行)。
   */
  private resolve(): void {
    if (!this.sessionId) {
      this.groupUsersBase = this.buildMembersFromGroupUsers([]);
      this.members = this.cloneMembers(this.groupUsersBase);
      this.view = 'form';
      this.cdr.markForCheck();
      return;
    }
    this.view = 'loading';
    this.cdr.markForCheck();

    this.imGroupService
      .getImGroup(this.sessionId)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (info) => {
          if (info?.imGroupId) {
            this.existingGroup = { imGroupId: info.imGroupId, groupName: info.groupName ?? '' };
            this.view = 'group-exists';
            this.notifyImGroupResolved(info.imGroupId, info.groupName ?? '');
            this.cdr.markForCheck();
          } else {
            this.loadForm();
          }
        },
        error: () => this.loadForm(),
      });
  }

  /** 并行加载 group_user（选项基准）+ redmine-ticket（选中集 + URL） */
  private loadForm(): void {
    const groupName = this.userRole.getSelectTeam();
    const groupUsers$ = groupName
      ? this.userService.getGroupUsers(groupName, 500, 0).pipe(catchError(() => of(null)))
      : of(null);
    const redmine$ = this.imGroupService
      .getRedmineTicket(this.sessionId)
      .pipe(catchError(() => of(null)));

    forkJoin([groupUsers$, redmine$])
      .pipe(takeUntil(this.destroy$))
      .subscribe(([groupRes, ticket]) => {
        const groupList = (groupRes?.results ?? []) as Array<{
          username: string;
          firstName?: string;
          lastName?: string;
          email?: string;
        }>;
        this.groupUsersBase = this.buildMembersFromGroupUsers(groupList);

        if (ticket) {
          this.urlValue = ticket.sourceUrl ?? '';
          if (ticket.enrichmentStatus === 'failed') {
            this.message.warning('获取Redmine工单失败');
            this.members = this.cloneMembers(this.groupUsersBase);
          } else {
            this.members = this.applyRedmineToBase(this.groupUsersBase, ticket.members ?? []);
          }
        } else {
          this.message.warning('获取Redmine工单失败');
          this.urlValue = '';
          this.members = this.cloneMembers(this.groupUsersBase);
        }
        this.view = 'form';
        this.cdr.markForCheck();
      });
  }

  /** 在 group_user 基准上叠加 redmine members：命中则选中，不在基准则追加并选中；空 email 跳过 */
  private applyRedmineToBase(base: ImMemberView[], redmineMembers: RedmineTicketMember[]): ImMemberView[] {
    const result = base.map((m) => ({ ...m }));
    const byEmail = new Map<string, ImMemberView>();
    result.forEach((m) => byEmail.set(m.email, m));
    for (const rm of redmineMembers) {
      const email = (rm.email ?? '').trim();
      if (!email) continue;
      const existing = byEmail.get(email);
      if (existing) {
        if (!existing.locked) existing.selected = true;
      } else {
        const nm: ImMemberView = {
          email,
          name: rm.name || email,
          field: rm.field || '',
          isCurrentUser: false,
          selected: true,
          locked: false,
        };
        result.push(nm);
        byEmail.set(email, nm);
      }
    }
    return result;
  }

  private cloneMembers(list: ImMemberView[]): ImMemberView[] {
    return list.map((m) => ({ ...m }));
  }

  confirm(): void {
    if (!this.canCreate || !this.sessionId) return;
    this.creating = true;
    this.cdr.markForCheck();
    const emails = this.selectedEmails;
    this.imGroupService
      .createImGroup(this.sessionId, emails)
      .pipe(
        takeUntil(this.destroy$),
        finalize(() => {
          if (this.disposed) return;
          this.creating = false;
          this.cdr.markForCheck();
        })
      )
      .subscribe({
        next: (res) => {
          if (res.created) {
            this.successGroupId = res.imGroupId ?? '';
            this.view = 'success';
            this.notifyImGroupResolved(this.successGroupId, '');
            this.cdr.markForCheck();
          } else if (res.group?.imGroupId) {
            this.existingGroup = { imGroupId: res.group.imGroupId, groupName: res.group.groupName ?? '' };
            this.view = 'group-exists';
            this.notifyImGroupResolved(this.existingGroup.imGroupId, this.existingGroup.groupName);
            this.cdr.markForCheck();
          } else {
            this.message.warning(res.message || '创建失败，请稍后重试');
            this.close();
          }
        },
        error: (err) => {
          this.message.error(ImGroupService.extractErrorMessage(err));
          this.close();
        },
      });
  }

  /** 通知外部 ImGroup 已确定（创建成功或检测到已有群） */
  private notifyImGroupResolved(imGroupId: string, groupName: string): void {
    this.onImGroupResolved?.({ imGroupId: imGroupId, groupName, status: 'active' });
  }

  close(): void {
    this.modalRef.close();
  }

  gotoImGroup(): void {
    const groupId = this.existingGroup?.imGroupId;
    if (!groupId) return;
    openImClient(groupId);
  }

  private buildMembersFromGroupUsers(
    list: Array<{ username: string; firstName?: string; lastName?: string; email?: string }>
  ): ImMemberView[] {
    const currentEmail = (this.userRole.userInfo?.email ?? '').trim();
    const currentName = this.currentDisplayName();
    const views: ImMemberView[] = [];
    const seen = new Set<string>();
    if (currentEmail) {
      views.push({
        email: currentEmail,
        name: currentName,
        field: '当前用户',
        isCurrentUser: true,
        selected: true,
        locked: true,
      });
      seen.add(currentEmail);
    }
    for (const u of list) {
      const email = (u.email ?? '').trim();
      if (!email || seen.has(email)) continue;
      const full = `${u.firstName ?? ''}${u.lastName ?? ''}`.trim();
      views.push({
        email,
        name: full || u.username || email,
        field: '',
        isCurrentUser: false,
        selected: false,
        locked: false,
      });
      seen.add(email);
    }
    return views;
  }

  private currentDisplayName(): string {
    const u = this.userRole.userInfo;
    if (!u) return '我';
    const full = `${u.firstName ?? ''}${u.lastName ?? ''}`.trim();
    return full || u.username || '我';
  }
}
