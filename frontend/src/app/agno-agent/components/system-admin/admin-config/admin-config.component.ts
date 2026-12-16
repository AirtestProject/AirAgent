import {
  Component,
  OnInit,
  OnDestroy,
  TemplateRef,
  ViewChild,
} from '@angular/core';
import { Subject } from 'rxjs';
import { debounceTime, filter, take, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { AdminConfigService } from '../../../../services/system-admin/admin-config.service';
import { UserRoleService } from '../../../../services/core/userRole.service';
import {
  AddAdminPayload,
  AdminType,
  AdminUserRow,
  Department,
  DepartmentRow,
  RoleFilter,
} from '@domain/admin-config';
import {
  canOpenImClient,
  getAdminEmailDomainHint,
  getAdminEmailPlaceholder,
  isAdminEmailAllowed,
} from '@config/app.config.helpers';

/** 每页条数 */
const PAGE_SIZE = 10;

/** 角色标签视图模型 */
interface RoleTag {
  label: string;
  type: AdminType;
  departmentId?: number;
  departmentName?: string;
}

/** 人员行视图模型（预计算，避免模板热点方法） */
interface UserVm {
  id: number;
  name: string;
  account: string;
  email: string;
  roleTags: RoleTag[];
  isAdmin: boolean;
  joinedAt: string;
  lastLoginText: string;
}

/** 管理弹窗内可操作的角色项 */
interface ManageRoleItem {
  tag: RoleTag;
  /** 是否允许移除 */
  removable: boolean;
  /** 不可移除时的原因（hover 提示） */
  reason?: string;
}

@Component({
  selector: 'app-admin-config',
  templateUrl: './admin-config.component.html',
  styleUrls: ['./admin-config.component.less'],
})
export class AdminConfigComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();

  // ─── Tab ──────────────────────────────────────────────────────────
  /** 'persons' | 'depts' | 'projects' | 'cases' */
  activeTab: 'persons' | 'depts' | 'projects' | 'cases' = 'persons';
  /** 案例库 Tab：仅系统管理员可见 */
  canSeeCases = false;

  // ─── 部门基础数据（下拉、筛选共用）────────────────────────────────
  departments: Department[] = [];

  // ─── 人员管理 ──────────────────────────────────────────────────────
  users: UserVm[] = [];
  usersLoading = false;
  usersError = false;
  usersTotal = 0;
  pageIndex = 1;
  pageSize = PAGE_SIZE;

  // 筛选
  keyword = '';
  private keyword$ = new Subject<void>();
  roleFilter: RoleFilter = 'all';

  // 新增管理员表单
  addEmail = '';
  /** 邮箱输入框占位（域名白名单来自配置；空则不展示域名要求） */
  readonly addEmailPlaceholder = getAdminEmailPlaceholder();
  /** 域名要求文案（预计算，避免模板 / 提交时重复拼装） */
  private readonly adminEmailDomainHint = getAdminEmailDomainHint();
  addType: AdminType = 'L2';
  addDeptId: number | null = null;
  addingAdmin = false;

  // 管理（移除角色）弹窗
  showManageModal = false;
  manageUser: UserVm | null = null;
  manageRoles: ManageRoleItem[] = [];
  removingRole = false;

  // ─── 二级部门管理 ──────────────────────────────────────────────────
  deptRows: DepartmentRow[] = [];
  deptLoading = false;
  deptError = false;

  // 新增 / 编辑部门弹窗
  showDeptModal = false;
  deptModalMode: 'create' | 'edit' = 'create';
  deptNameInput = '';
  editingDeptId: number | null = null;
  savingDept = false;

  /** 当前待删除部门（删除确认弹窗使用） */
  deletingDept: DepartmentRow | null = null;
  deletingDeptBusy = false;

  @ViewChild('deleteDeptConfirmTpl', { static: true })
  deleteDeptConfirmTpl!: TemplateRef<unknown>;

  // ─── 当前用户角色快照 ──────────────────────────────────────────────
  /** 一级系统管理员 */
  isSysAdmin = false;
  /** 二级部门管理员 */
  isDepartmentAdmin = false;

  /** 人员管理 Tab：L1 / L2 可见 */
  get canSeePersons(): boolean {
    return this.isSysAdmin || this.isDepartmentAdmin;
  }
  /** 二级部门管理 Tab：仅 L1 可见 */
  get canSeeDepts(): boolean {
    return this.isSysAdmin;
  }
  /** 项目管理 Tab：所有登录用户可见 */
  get canSeeProjects(): boolean {
    return true;
  }
  /** L2 但非 L1：UI 上需要把"管理员类型"锁定为 L2 并隐藏 L1 选项 */
  get isL2Only(): boolean {
    return this.isDepartmentAdmin && !this.isSysAdmin;
  }

  constructor(
    private adminService: AdminConfigService,
    private userRole: UserRoleService,
    private message: NzMessageService,
    public modal: NzModalService
  ) {}

  ngOnInit(): void {
    this.keyword$
      .pipe(debounceTime(300), takeUntil(this.destroy$))
      .subscribe(() => {
        this.pageIndex = 1;
        this.loadUsers();
      });

    // 等待 userInfo 就绪后再决定可见 tab 与初始加载
    this.userRole.userInfoChange
      .pipe(
        filter((info) => !!info && Object.keys(info).length > 0),
        take(1),
        takeUntil(this.destroy$)
      )
      .subscribe(() => {
        this.refreshPermissions();
        this.resolveInitialTab();
        this.loadInitialData();
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /** 同步当前用户的角色快照，并在 L2-only 时锁定新增表单类型 */
  private refreshPermissions(): void {
    this.isSysAdmin = this.userRole.isSysAdmin();
    this.isDepartmentAdmin = this.userRole.isDepartmentAdmin();
    // 案例库依赖 Im 排查链路，未配置 urls.im.openClient 视为开源环境不展示
    this.canSeeCases = this.isSysAdmin && canOpenImClient();
    if (this.isL2Only) {
      this.addType = 'L2';
      // 若筛选条件被设置为 L1，但 L2 看不到该项，重置为 'all'
      if (this.roleFilter === 'L1') {
        this.roleFilter = 'all';
      }
    }
  }

  /** 按"人员 → 二级部门 → 项目"顺序选首个可见 tab */
  private resolveInitialTab(): void {
    if (this.canSeePersons) {
      this.activeTab = 'persons';
    } else if (this.canSeeDepts) {
      this.activeTab = 'depts';
    } else {
      this.activeTab = 'projects';
    }
  }

  /** 根据初始 tab 加载所需数据；部门下拉给人员管理使用 */
  private loadInitialData(): void {
    if (this.canSeePersons || this.canSeeDepts) {
      this.loadDepartments();
    }
    if (this.activeTab === 'persons') {
      this.loadUsers();
    } else if (this.activeTab === 'depts') {
      this.loadDeptRows();
    }
  }

  // ─── Tab 切换 ──────────────────────────────────────────────────────
  selectTab(tab: 'persons' | 'depts' | 'projects' | 'cases'): void {
    if (this.activeTab === tab) {
      return;
    }
    // 越权访问拦截：若用户对该 tab 不可见，忽略点击
    if (tab === 'persons' && !this.canSeePersons) return;
    if (tab === 'depts' && !this.canSeeDepts) return;
    if (tab === 'cases' && !this.canSeeCases) return;
    this.activeTab = tab;
    if (tab === 'persons') {
      this.loadUsers();
    } else if (tab === 'depts') {
      this.loadDeptRows();
    }
  }

  // ─── 部门数据 ──────────────────────────────────────────────────────
  private loadDepartments(): void {
    this.adminService
      .getDepartments()
      .pipe(takeUntil(this.destroy$))
      .subscribe((list) => (this.departments = list));
  }

  // ─── 人员列表 ──────────────────────────────────────────────────────
  loadUsers(): void {
    this.usersLoading = true;
    this.usersError = false;

    // roleFilter 是 number(deptId) 时查部门名；'L1' 时传后端约定的固定字符串
    const filterDeptName: string | undefined =
      this.roleFilter === 'L1'
        ? '一级部门管理员'
        : typeof this.roleFilter === 'number'
          ? this.departments.find((d) => d.id === this.roleFilter)?.name
          : undefined;

    this.adminService
      .getUsers({
        keyword: this.keyword,
        role: this.roleFilter,
        departmentName: filterDeptName,
        page: this.pageIndex,
        pageSize: this.pageSize,
      })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          this.users = res.results.map((u) => this.toUserVm(u));
          this.usersTotal = res.count;
          this.usersLoading = false;
        },
        error: () => {
          this.usersError = true;
          this.usersLoading = false;
        },
      });
  }

  onKeywordChange(): void {
    this.keyword$.next();
  }

  onRoleFilterChange(): void {
    this.pageIndex = 1;
    this.loadUsers();
  }

  onPageChange(index: number): void {
    this.pageIndex = index;
    this.loadUsers();
  }

  // ─── 新增管理员 ────────────────────────────────────────────────────
  onAddTypeChange(): void {
    if (this.addType === 'L1') {
      this.addDeptId = null;
    }
  }

  submitAddAdmin(): void {
    const email = this.addEmail.trim();
    if (!email) {
      this.message.warning('请输入用户邮箱');
      return;
    }
    if (!isAdminEmailAllowed(email)) {
      this.message.warning(
        this.adminEmailDomainHint
          ? `邮箱必须为 ${this.adminEmailDomainHint} 域名`
          : '请输入有效的邮箱地址'
      );
      return;
    }
    const type: AdminType = this.addType;
    const departmentId = type === 'L2' ? this.addDeptId : undefined;
    if (type === 'L2' && departmentId == null) {
      this.message.warning('请选择关联的二级部门');
      return;
    }

    const deptName = type === 'L2'
      ? this.departments.find((d) => d.id === departmentId)?.name
      : undefined;

    const payload: AddAdminPayload = { email, type, departmentId: departmentId ?? undefined, departmentName: deptName };
    this.addingAdmin = true;
    this.adminService
      .addAdmin(payload)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('新增管理员成功');
          this.addingAdmin = false;
          this.resetAddForm();
          this.pageIndex = 1;
          this.loadUsers();
        },
        error: (e) => {
          this.message.error(e?.error?.msg || e?.error?.detail || '新增失败，请重试');
          this.addingAdmin = false;
        },
      });
  }

  private resetAddForm(): void {
    this.addEmail = '';
    this.addType = 'L2';
    this.addDeptId = null;
  }

  // ─── 管理（移除角色）弹窗 ──────────────────────────────────────────
  openManageModal(user: UserVm): void {
    this.manageUser = user;
    this.manageRoles = this.buildManageRoles(user);
    this.showManageModal = true;
  }

  closeManageModal(): void {
    this.showManageModal = false;
    this.manageUser = null;
    this.manageRoles = [];
    this.removingRole = false;
  }

  /** 计算各角色是否可移除（权限接入后在此加判断） */
  private buildManageRoles(user: UserVm): ManageRoleItem[] {
    const l1Total = this.users.filter((u) => u.roleTags.some((t) => t.type === 'L1')).length;

    return user.roleTags.map((tag) => {
      if (tag.type === 'L1') {
        if (this.isL2Only) {
          return { tag, removable: false, reason: '二级部门管理员无权移除一级管理员' };
        }
        if (l1Total <= 1) {
          return { tag, removable: false, reason: '最后一个一级管理员不可被移除' };
        }
      }
      return { tag, removable: true };
    });
  }

  removeRole(item: ManageRoleItem): void {
    if (!item.removable || !this.manageUser) {
      return;
    }
    this.removingRole = true;
    this.adminService
      .removeAdminRole({
        userId: this.manageUser.id,
        email: this.manageUser.email,
        type: item.tag.type,
        departmentId: item.tag.departmentId,
        departmentName: item.tag.departmentName,
      })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('已移除该管理员角色');
          this.removingRole = false;
          this.closeManageModal();
          this.loadUsers();
        },
        error: (e) => {
          this.message.error(e?.error?.msg || e?.error?.detail || '移除失败，请重试');
          this.removingRole = false;
        },
      });
  }

  // ─── 二级部门管理 ──────────────────────────────────────────────────
  loadDeptRows(): void {
    this.deptLoading = true;
    this.deptError = false;
    this.adminService
      .getDepartmentRows()
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (rows) => {
          this.deptRows = rows;
          this.deptLoading = false;
        },
        error: () => {
          this.deptError = true;
          this.deptLoading = false;
        },
      });
  }

  openCreateDept(): void {
    this.deptModalMode = 'create';
    this.deptNameInput = '';
    this.editingDeptId = null;
    this.showDeptModal = true;
  }

  openEditDept(row: DepartmentRow): void {
    this.deptModalMode = 'edit';
    this.deptNameInput = row.name;
    this.editingDeptId = row.id;
    this.showDeptModal = true;
  }

  closeDeptModal(): void {
    this.showDeptModal = false;
    this.savingDept = false;
  }

  submitDept(): void {
    const name = this.deptNameInput.trim();
    if (!name) {
      this.message.warning('请输入部门名称');
      return;
    }
    this.savingDept = true;
    const request$ =
      this.deptModalMode === 'edit' && this.editingDeptId != null
        ? this.adminService.updateDept(this.editingDeptId, name)
        : this.adminService.createDept(name);

    request$.pipe(takeUntil(this.destroy$)).subscribe({
      next: () => {
        this.message.success(this.deptModalMode === 'edit' ? '部门已更新' : '部门创建成功');
        this.savingDept = false;
        this.showDeptModal = false;
        this.loadDeptRows();
        this.loadDepartments();
      },
      error: (e) => {
        this.message.error(e?.error?.msg || e?.error?.detail || '保存失败，请重试');
        this.savingDept = false;
      },
    });
  }

  confirmDeleteDept(row: DepartmentRow): void {
    this.deletingDept = row;
    this.modal.create({
      nzContent: this.deleteDeptConfirmTpl,
      nzFooter: null,
      nzClosable: true,
      nzCentered: true,
      nzMaskClosable: false,
      nzWidth: 449,
      nzClassName: 'agno-confirm-modal',
      nzOnCancel: () => {
        this.deletingDept = null;
      },
    });
  }

  doDeleteDept(): void {
    const row = this.deletingDept;
    if (!row) {
      return;
    }
    this.deletingDeptBusy = true;
    this.adminService
      .deleteDept(row.id)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (res) => {
          if (res.ok) {
            this.message.success('删除成功');
            this.loadDeptRows();
            this.loadDepartments();
          } else {
            this.message.error(res.reason || '该部门暂不可删除');
          }
          this.deletingDeptBusy = false;
          this.deletingDept = null;
          this.modal.closeAll();
        },
        error: (e) => {
          this.message.error(e?.error?.msg || e?.error?.detail || '删除失败，请重试');
          this.deletingDeptBusy = false;
          this.deletingDept = null;
          this.modal.closeAll();
        },
      });
  }

  // ─── 视图模型转换 ──────────────────────────────────────────────────
  private toUserVm(u: AdminUserRow): UserVm {
    const roleTags: RoleTag[] = u.roles.map((r) => {
      if (r.type === 'L1') {
        return { label: '一级管理员', type: 'L1' };
      }
      // 后端 L2 角色只有 departmentName，通过 departments 列表反查 id
      const deptId = r.departmentId ?? this.departments.find((d) => d.name === r.departmentName)?.id;
      return {
        label: `${r.departmentName ?? '未知部门'} 管理员`,
        type: 'L2',
        departmentId: deptId,
        departmentName: r.departmentName,
      };
    });
    return {
      id: u.id,
      name: u.name,
      account: u.account,
      email: u.email,
      roleTags,
      isAdmin: roleTags.length > 0,
      joinedAt: u.joinedAt,
      lastLoginText: u.lastLoginAt ?? '—',
    };
  }

  // trackBy
  trackByUserId(_: number, u: UserVm): number {
    return u.id;
  }

  trackByDeptId(_: number, d: DepartmentRow): number {
    return d.id;
  }
}
