import { ChangeDetectionStrategy, ChangeDetectorRef, Component, OnDestroy, OnInit, computed, signal } from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { isDataDashboardL3Enabled } from '@config/app.config.helpers';
import { UserRoleService } from '../../../services/core/userRole.service';
import { DataDashboardService } from '../../../services/data-dashboard/data-dashboard.service';
import { WebSocketService } from '../../../services/core/web-socket.service';

export type DataDashboardTabKey = 'overview' | 'project' | 'agent' | 'l3-dashboard';
export type DataDashboardRoleKey = 'admin' | 'l2-admin' | 'team-lead' | 'member';

interface TabDef {
  key: DataDashboardTabKey;
  label: string;
}

interface RoleDef {
  key: DataDashboardRoleKey;
  label: string;
  icon: string;
}

/** nz-cascader 选项：一级 value=部门名，二级 value=项目组名 */
interface ScopeCascadeOption {
  value: string;
  label: string;
  isLeaf?: boolean;
  children?: ScopeCascadeOption[];
}

/** 级联「全部部门」哨兵选项值，选中等价于清空范围 */
const ALL_SCOPE_VALUE = '__all__';

const ALL_TABS: ReadonlyArray<TabDef> = [
  { key: 'overview', label: '总览' },
  { key: 'project', label: '项目组使用情况' },
  { key: 'agent', label: 'Agent 使用情况' },
  { key: 'l3-dashboard', label: 'AI标杆管线看板' },
];

@Component({
  selector: 'app-data-dashboard-page',
  templateUrl: './data-dashboard-page.component.html',
  styleUrls: ['./data-dashboard-page.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class DataDashboardPageComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();

  /** L3 看板 tab 由 app.config.ts 的 dataDashboard.l3 开关控制 */
  readonly tabs: ReadonlyArray<TabDef> = ALL_TABS.filter(
    (t) => t.key !== 'l3-dashboard' || isDataDashboardL3Enabled()
  );

  readonly roles: ReadonlyArray<RoleDef> = [
    { key: 'admin', label: '系统管理员', icon: '👤' },
    { key: 'l2-admin', label: '二级部门管理员', icon: '👤' },
    { key: 'team-lead', label: '项目组长', icon: '👤' },
    { key: 'member', label: '组员', icon: '👤' },
  ];

  readonly activeTab = signal<DataDashboardTabKey>('overview');
  readonly activeRole = signal<DataDashboardRoleKey>('member');

  /** 是否展示部门级联（仅系统管理员 / 二级部门管理员可见） */
  readonly showScopeFilter = signal(false);
  /** 级联选项：一级=部门，二级=项目组 */
  readonly scopeOptions = signal<ScopeCascadeOption[]>([]);
  /** 级联当前值：[] = 全部 | [部门] | [部门, 项目组] */
  readonly scopeValue = signal<string[]>([]);
  /**
   * 搜索过滤：忽略大小写，两级（部门 / 项目组）均参与匹配。
   * 沿用官方默认 filter 语义（p.some），仅补 toLowerCase。
   *
   * 注意：nz-cascader 搜索结果项恒为叶子终止的完整路径（源码 loopChild
   * 只在叶子产出，loopParent 仅递归），故非叶子部门无法作为独立可选项
   * 出现在搜索面板 —— 想只选一级部门，请走菜单点选，勿输入关键字。
   */
  readonly scopeShowSearch = {
    filter: (input: string, path: ScopeCascadeOption[]): boolean =>
      path.some((o) => !!o.label && o.label.toLowerCase().includes(input.toLowerCase())),
  };
  private deptLoaded = false;

  /**
   * 用于触发 activeRoleLabel 重算的版本号。
   * userRoleService.userInfo / selectTeam 是普通属性（非 signal），
   * 仅靠 activeRole 变化无法在文案依赖部门名时及时刷新，需手动 bump。
   */
  private readonly refreshTick = signal(0);

  /** 当前角色显示文案，供模板直接绑定 */
  readonly activeRoleLabel = computed(() => {
    // 显式订阅 refreshTick，使外部数据更新（refreshRole 调用）能触发重算
    this.refreshTick();

    const role = this.activeRole();
    const dept = this.userRoleService.getDepartmentName();

    switch (role) {
      case 'admin':
        return '系统管理员';
      case 'l2-admin':
        return dept ? `${dept}管理员` : '二级部门管理员';
      case 'team-lead':
        return dept ? `${dept}项目组管理员` : '项目组管理员';
      case 'member':
        return dept ? `${dept}项目组组员` : '组员';
      default:
        return '';
    }
  });

  constructor(
    private readonly userRoleService: UserRoleService,
    private readonly dashboardService: DataDashboardService,
    private readonly webSocketService: WebSocketService,
    private readonly cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    // 进入数据看板页面，建立 stats 通道连接 + 刷新角色
    // 监听 selectTeamChange 确保刷新场景（selectTeam 异步加载）也能建立连接
    this.userRoleService.selectTeamChange.pipe(takeUntil(this.destroy$)).subscribe((groupCode) => {
      if (groupCode) {
        this.webSocketService.connectStats(groupCode);
      }
      this.refreshRole();
    });

    // 用户信息加载完成后初始化角色
    this.userRoleService.userInfoChange.pipe(takeUntil(this.destroy$)).subscribe(() => {
      this.refreshRole();
    });
  }

  ngOnDestroy(): void {
    // 离开数据看板页面，延迟 30s 断开 stats 连接
    // 30s 内重新进入页面会取消延迟，复用现有连接
    this.webSocketService.disconnectStatsDelayed(30 * 1000);
    this.destroy$.next();
    this.destroy$.complete();
  }

  selectTab(key: DataDashboardTabKey): void {
    if (this.activeTab() === key) return;
    const wasL3 = this.activeTab() === 'l3-dashboard';
    const isL3 = key === 'l3-dashboard';
    // 仅管理员需要按 tab 切换部门数据源：
    //  - 进 L3 看板：带 extra=true 重载
    //  - 离开 L3 看板：恢复不带 extra 的数据，避免 L3 专属字段残留
    if (this.showScopeFilter() && (isL3 || wasL3)) {
      this.deptLoaded = false;
      this.loadDepartments(isL3);
    }
    this.activeTab.set(key);
  }

  selectRole(key: DataDashboardRoleKey): void {
    if (this.activeRole() === key) return;
    this.activeRole.set(key);
  }

  trackByTabKey(_: number, t: TabDef): string {
    return t.key;
  }

  trackByRoleKey(_: number, r: RoleDef): string {
    return r.key;
  }

  /** 按优先级计算当前用户角色：管理员 > 二级部门管理员 > 项目组长 > 组员 */
  private refreshRole(): void {
    let role: DataDashboardRoleKey = 'member';

    if (this.userRoleService.isSysAdmin()) {
      role = 'admin';
    } else if (this.userRoleService.isDepartmentAdmin()) {
      role = 'l2-admin';
    } else {
      const selectTeam = this.userRoleService.selectTeam;
      const groupId = this.userRoleService.getSeletcTeamID()?.id;
      if (selectTeam && groupId != null && this.userRoleService.isGroupAdmin(groupId)) {
        role = 'team-lead';
      }
    }

    this.activeRole.set(role);
    const showScope = role === 'admin' || role === 'l2-admin';
    this.showScopeFilter.set(showScope);
    if (showScope) this.loadDepartments();
    this.refreshTick.update((v) => v + 1);
    this.cdr.markForCheck();
  }

  /** 级联变更：[] 全部 / [部门] / [部门,项目组] → 写入全局范围并通知各 tab */
  onScopeChange(values: string[] | null): void {
    const path = values ?? [];
    // 选「全部部门」哨兵项 → 等价清空范围，回到 placeholder
    if (path[0] === ALL_SCOPE_VALUE) {
      this.scopeValue.set([]);
      this.dashboardService.setScope(null, null);
      return;
    }
    this.scopeValue.set(path);
    this.dashboardService.setScope(path[0] ?? null, path[1] ?? null);
  }

  /** 加载部门级联数据（仅首次，除非显式强制重载）
   *  @param extra 是否携带 extra=true 参数（L3 看板需要返回额外字段）
   */
  private loadDepartments(extra = false): void {
    if (this.deptLoaded) return;
    this.deptLoaded = true;
    this.dashboardService
      .getDepartmentOptions(extra)
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: (list) => {
          this.scopeOptions.set([
            { value: ALL_SCOPE_VALUE, label: '全部部门', isLeaf: true },
            ...list.map((d) => ({
              value: d.department,
              label: d.department,
              isLeaf: d.groups.length === 0,
              children: d.groups.map((g) => ({ value: g, label: g, isLeaf: true })),
            })),
          ]);
          this.cdr.markForCheck();
        },
        error: () => {
          this.deptLoaded = false; // 允许后续重试
        },
      });
  }
}
