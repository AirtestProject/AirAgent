import { Component, OnInit, OnDestroy } from '@angular/core';
import { Subject, Subscription } from 'rxjs';
import { debounceTime, filter, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { isMemberEmailFullAddressAllowed, isProjectConfigPageEnabled } from '@config/app.config.helpers';
import {
  UserService,
  GroupUser,
  UserRole,
  RedmineConfig,
} from '../../../../../services/core/user.service';
import { UserRoleService } from '../../../../../services/core/userRole.service';
import { RedmineConfigStateService } from '../../../../../services/core/redmine-config-state.service';

/** 每页条数 */
const PAGE_SIZE = 10;

@Component({
  selector: 'app-admin-config-projects',
  templateUrl: './admin-config-projects.component.html',
  styleUrls: ['./admin-config-projects.component.less'],
})
export class AdminConfigProjectsComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();
  private redmineSub: Subscription | null = null;

  // ─── 当前组（来自 UserRoleService.selectTeamChange） ─────────────
  currentGroupName = '';
  currentGroupId: number | null = null;

  // ─── 权限缓存变量 ─────────────────────────────────────────────────
  isSystemAdmin = false;
  isDepartmentAdmin = false;
  isGroupAdmin = false;

  /** 是否拥有全局编辑权（L1 或 L2 在任意项目下均可编辑） */
  private get isGlobalAdmin(): boolean {
    return this.isSystemAdmin || this.isDepartmentAdmin;
  }

  // ─── 项目成员列表 ─────────────────────────────────────────────────
  groupUsers: GroupUser[] = [];
  groupLoading = false;
  groupTotal = 0;
  groupPageIndex = 1;
  groupPageSize = PAGE_SIZE;
  deletingGroupUserId: number | null = null;
  savingRoleId: number | null = null;
  /** 临时角色编辑映射 id → role */
  editingRoles: Record<number, UserRole> = {};

  // ─── 搜索 ─────────────────────────────────────────────────────────
  searchUsername = '';
  private searchUsername$ = new Subject<void>();

  roleOptions: Array<{ label: string; value: UserRole }> = [
    { label: '管理员', value: 'GA' },
    { label: '普通成员', value: 'GP' },
  ];

  // ─── 新增项目人员弹窗 ─────────────────────────────────────────────
  showAddGroupUserModal = false;
  addGroupUsername = '';
  addGroupUserRole: UserRole = 'GP';
  addingGroupUser = false;
  /** 成员账号输入文案：开源部署接受完整邮箱，内部部署仅邮箱前缀 */
  readonly addGroupUserHint = isMemberEmailFullAddressAllowed()
    ? '请填写成员完整邮箱或邮箱前缀并选择角色。'
    : '请填写成员邮箱前缀并选择角色。';
  readonly addGroupUserInputPlaceholder = isMemberEmailFullAddressAllowed()
    ? '请输入完整邮箱或邮箱前缀，例如 someone@example.com'
    : '请输入邮箱前缀，例如 someone';
  readonly addGroupUserEmptyWarning = isMemberEmailFullAddressAllowed()
    ? '请输入要添加的成员完整邮箱或邮箱前缀'
    : '请输入要添加的成员邮箱前缀';

  // ─── 新建项目弹窗 ─────────────────────────────────────────────────
  showCreateGroupModal = false;
  createGroupName = '';
  creatingGroup = false;

  // ─── 需求管理系统配置（只读，来自根路由 GlobalState） ───────────────────
  readonly canUseRedmine = isProjectConfigPageEnabled('redmine');
  redmineConfig: RedmineConfig | null = null;
  redmineConfigLoading = false;

  // ─── 从 Redmine 同步成员 ──────────────────────────────────────────
  syncingGroupUsers = false;

  constructor(
    private userService: UserService,
    private userRoleService: UserRoleService,
    private redmineConfigState: RedmineConfigStateService,
    private message: NzMessageService,
    private modal: NzModalService
  ) {}

  ngOnInit(): void {
    // isSystemAdmin / isDepartmentAdmin：userInfoChange 触发后取值一次即可
    this.userRoleService.userInfoChange
      .pipe(
        filter((info) => !!info && Object.keys(info).length > 0),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        this.isSystemAdmin = this.userRoleService.isSysAdmin();
        this.isDepartmentAdmin = this.userRoleService.isDepartmentAdmin();
        // 全局管理员（L1/L2）在所有组中都视为组管理员
        if (this.isGlobalAdmin && this.currentGroupName) {
          this.isGroupAdmin = true;
        }
      });

    // 订阅 selectTeamChange：更新当前组 → 刷新 isGroupAdmin → 加载数据
    this.userRoleService.selectTeamChange
      .pipe(
        filter((team) => !!team),
        takeUntil(this.destroy$)
      )
      .subscribe((team) => {
        this.currentGroupName = team as string;
        this.currentGroupId = this.userRoleService.getSeletcTeamID().id;

        // 每次切换组都重新计算组管理员权限
        // L1 / L2 对所有组拥有编辑权限
        this.isGroupAdmin =
          this.isGlobalAdmin ||
          this.userRoleService.isGroupAdmin(this.currentGroupId);
        // 切换组时重置分页与搜索并重新加载
        this.groupPageIndex = 1;
        this.searchUsername = '';
        this.loadGroupUsers();
      });

    // 需求管理系统配置：只读消费全局快照（配置入口在资源中心）
    this.redmineSub = this.redmineConfigState.subscribe((config) => {
      this.redmineConfig = config;
    });
    this.redmineConfigState.loading$
      .pipe(takeUntil(this.destroy$))
      .subscribe((loading) => {
        this.redmineConfigLoading = loading;
      });

    // 搜索防抖
    this.searchUsername$
      .pipe(debounceTime(300), takeUntil(this.destroy$))
      .subscribe(() => {
        this.groupPageIndex = 1;
        this.loadGroupUsers();
      });
  }

  ngOnDestroy(): void {
    this.redmineSub?.unsubscribe();
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ─── 新建项目 ────────────────────────────────────────────────────
  openCreateGroupModal(): void {
    this.createGroupName = '';
    this.showCreateGroupModal = true;
  }

  closeCreateGroupModal(): void {
    this.showCreateGroupModal = false;
    this.createGroupName = '';
    this.creatingGroup = false;
  }

  confirmCreateGroup(): void {
    const name = (this.createGroupName || '').trim();
    if (!name) {
      this.message.warning('请输入项目名称');
      return;
    }
    this.creatingGroup = true;
    this.userService
      .createGroup(name)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('项目创建成功');
          this.creatingGroup = false;
          this.showCreateGroupModal = false;
        },
        error: () => {
          this.message.error('项目创建失败，请重试');
          this.creatingGroup = false;
        },
      });
  }

  // ─── 新增项目人员 ────────────────────────────────────────────────
  openAddGroupUserModal(): void {
    this.addGroupUsername = '';
    this.addGroupUserRole = 'GP';
    this.showAddGroupUserModal = true;
  }

  closeAddGroupUserModal(): void {
    this.showAddGroupUserModal = false;
    this.addGroupUsername = '';
    this.addingGroupUser = false;
  }

  confirmAddGroupUser(): void {
    const username = (this.addGroupUsername || '').trim();
    if (!username) {
      this.message.warning(this.addGroupUserEmptyWarning);
      return;
    }
    this.addingGroupUser = true;
    this.userService
      .addGroupUser(username, this.addGroupUserRole, this.currentGroupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('添加成功');
          this.addingGroupUser = false;
          this.showAddGroupUserModal = false;
          this.loadGroupUsers();
        },
        error: (err) => {
          const msg =
            err?.status === 400 ? '添加失败，用户已存在' : '添加失败，请重试';
          this.message.error(msg);
          this.addingGroupUser = false;
        },
      });
  }

  /**
   * 从需求管理系统（Redmine）同步项目成员（带二次确认）。
   * 同步策略：只新增、不删除；已存在的成员不会被改动。
   */
  syncGroupUsersFromRedmine(): void {
    if (!this.checkGroupEditPermission()) return;
    if (!this.currentGroupName) {
      this.message.warning('当前未选择项目，无法同步');
      return;
    }
    if (this.redmineConfigLoading) {
      this.message.info('正在加载Redmine配置，请稍候');
      return;
    }
    if (!this.redmineConfig) {
      this.message.warning('请先在资源中心配置Redmine信息后再同步');
      return;
    }
    if (this.syncingGroupUsers) return;

    this.modal.create({
      nzTitle: '从Redmine同步项目成员',
      nzContent: `将根据Redmine成员把缺失的成员以「普通成员」角色批量加入当前项目。\n\n同步策略：只新增、不删除，已存在的成员不会被改动。是否继续？`,
      nzOkText: '确定',
      nzCancelText: '取消',
      nzOnOk: () =>
        new Promise<void>((resolve, reject) => {
          this.syncingGroupUsers = true;
          this.userService
            .syncGroupUserFrom(this.currentGroupName, 'redmine')
            .pipe(takeUntil(this.destroy$))
            .subscribe({
              next: () => {
                this.message.success('同步完成');
                this.syncingGroupUsers = false;
                // 同步后刷新到第一页，便于看到新增成员
                this.groupPageIndex = 1;
                this.loadGroupUsers();
                resolve();
              },
              error: (e) => {
                this.message.error(e?.msg || '同步失败，请重试');
                this.syncingGroupUsers = false;
                reject();
              },
            });
        }),
    });
  }

  // ─── 项目组用户列表 ─────────────────────────────────────────────
  loadGroupUsers(): void {
    this.groupLoading = true;
    const offset = (this.groupPageIndex - 1) * this.groupPageSize;
    this.userService
      .getGroupUsers(this.currentGroupName, this.groupPageSize, offset, this.searchUsername)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.groupUsers = res.results;
          this.groupTotal = res.count;
          this.editingRoles = {};
          res.results.forEach((u) => {
            this.editingRoles[u.id] = u.role;
          });
          this.groupLoading = false;
        },
        error: () => {
          this.message.error('获取项目组用户列表失败');
          this.groupLoading = false;
        },
      });
  }

  onGroupPageChange(pageIndex: number): void {
    this.groupPageIndex = pageIndex;
    this.loadGroupUsers();
  }

  /** 搜索框输入 → 触发防抖 */
  onSearchUsernameChange(): void {
    this.searchUsername$.next();
  }

  /** 清空搜索 */
  clearSearchUsername(): void {
    if (!this.searchUsername) return;
    this.searchUsername = '';
    this.groupPageIndex = 1;
    this.loadGroupUsers();
  }

  /** 编辑权限检查 */
  private checkGroupEditPermission(): boolean {
    if (!this.isGroupAdmin) {
      this.message.warning('您当前为普通用户，请联系组内管理员进行操作');
      return false;
    }
    return true;
  }

  onRoleChange(user: GroupUser, newRole: UserRole): void {
    if (!this.checkGroupEditPermission()) {
      this.editingRoles[user.id] = user.role;
      return;
    }
    this.savingRoleId = user.id;
    this.userService
      .patchGroupUser(user.id, this.currentGroupName, newRole)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('角色已更新');
          user.role = newRole;
          user.roleDisplay = newRole === 'GA' ? '管理员' : '普通成员';
          this.savingRoleId = null;
        },
        error: () => {
          this.message.error('角色更新失败，请重试');
          this.editingRoles[user.id] = user.role;
          this.savingRoleId = null;
        },
      });
  }

  confirmDeleteGroupUser(id: number): void {
    if (!this.checkGroupEditPermission()) return;
    this.deletingGroupUserId = id;
  }

  cancelDeleteGroupUser(): void {
    this.deletingGroupUserId = null;
  }

  doDeleteGroupUser(id: number): void {
    this.userService
      .deleteGroupUser(id, this.currentGroupName)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('已删除');
          this.deletingGroupUserId = null;
          if (this.groupUsers.length === 1 && this.groupPageIndex > 1) {
            this.groupPageIndex--;
          }
          this.loadGroupUsers();
        },
        error: () => {
          this.message.error('删除失败，请重试');
          this.deletingGroupUserId = null;
        },
      });
  }
}
