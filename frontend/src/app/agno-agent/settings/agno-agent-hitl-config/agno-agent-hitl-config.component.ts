import { Component, OnDestroy, OnInit } from '@angular/core';
import { Subject, finalize } from 'rxjs';
import { NzMessageService } from 'ng-zorro-antd/message';
import { HitlConfigService, HitlConfigItem, HitlMatchUser } from '../../../services/settings/hitl-config.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { UserService, GroupUser } from '../../../services/core/user.service';

@Component({
  selector: 'app-agno-agent-hitl-config',
  templateUrl: './agno-agent-hitl-config.component.html',
  styleUrls: ['./agno-agent-hitl-config.component.less'],
})
export class AgnoAgentHitlConfigComponent implements OnInit, OnDestroy {
  private destroy$ = new Subject<void>();

  configs: HitlConfigItem[] = [];
  loading = false;
  errorText = '';
  pageIndex = 1;
  pageSize = 10;
  total = 0;

  modalVisible = false;
  modalTitle = '添加超时配置';
  editingId: number | null = null;
  formTitle = '';
  formEnabled = true;
  formTimeoutHours = 2;
  formType: 'choice' | 'input' = 'choice';

  matchOptions: string[] = [];
  defaultOptions: string[] = [];
  matchTagInput = '';
  defaultTagInput = '';

  kvRows: { key: string; value: string }[] = [];

  groupUsers: GroupUser[] = [];
  loadingGroupUsers = false;
  /** 多选下拉框绑定的 username 列表 */
  matchUsernames: string[] = [];

  trackByConfigId = (_: number, item: HitlConfigItem): number => item.id;

  kvPreview(record: Record<string, string>): string {
    return Object.entries(record)
      .map(([k, v]) => k + '=' + (v || '""'))
      .join(', ');
  }

  constructor(
    private hitlConfigService: HitlConfigService,
    private userRole: UserRoleService,
    private userService: UserService,
    private msg: NzMessageService,
  ) {}

  ngOnInit(): void {
    this.loadConfigs();
    this.loadGroupUsers();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  private get groupName(): string {
    return this.userRole.selectTeam || '';
  }

  /** 加载当前项目组成员，用于「匹配人」多选下拉 */
  private loadGroupUsers(): void {
    if (!this.groupName) return;
    this.loadingGroupUsers = true;
    this.userService
      .getGroupUsers(this.groupName, 500, 0)
      .pipe(finalize(() => (this.loadingGroupUsers = false)))
      .subscribe({
        next: (res) => {
          const list = (res && res.results) || [];
          // 合并已保存但可能已不在当前组的 matchUsers，避免下拉中丢失选项
          const existingUsernames = new Set(list.map((u) => u.username));
          const extras: GroupUser[] = (this.savedMatchUsers || [])
            .filter((u) => u.username && !existingUsernames.has(u.username))
            .map((u) => ({
              id: 0,
              username: u.username,
              lastName: u.lastName || u.username,
              firstName: '',
              role: 'GP' as any,
              roleDisplay: '',
              group: 0,
            }));
          this.groupUsers = [...list, ...extras];
        },
        error: (e: any) => {
          console.error('[loadGroupUsers]', e);
          this.groupUsers = [];
        },
      });
  }

  /** 编辑态从后端回填的 matchUsers，供 loadGroupUsers 合并兜底 */
  private savedMatchUsers: HitlMatchUser[] = [];

  /** nz-option 的 trackBy，避免对象引用变化导致重渲染 */
  trackByGroupUsername = (_: number, item: GroupUser): string => item.username;

  loadConfigs(): void {
    this.loading = true;
    this.errorText = '';
    const offset = (this.pageIndex - 1) * this.pageSize;
    this.hitlConfigService
      .getConfigs(this.groupName, offset, this.pageSize)
      .pipe(finalize(() => (this.loading = false)))
      .subscribe({
        next: (data: any) => {
          this.configs = data.results || data || [];
          this.total = data.total ?? data.count ?? this.configs.length;
        },
        error: (e: any) => {
          console.error(e);
          this.errorText = '加载配置失败，请稍后重试。';
        },
      });
  }

  onPageChange(page: number): void {
    this.pageIndex = page;
    this.loadConfigs();
  }

  openAddModal(): void {
    this.editingId = null;
    this.modalTitle = '添加超时配置';
    this.formTitle = '';
    this.formEnabled = true;
    this.formTimeoutHours = 2;
    this.matchOptions = [];
    this.defaultOptions = [];
    this.matchTagInput = '';
    this.defaultTagInput = '';
    this.kvRows = [];
    this.formType = 'choice';
    this.savedMatchUsers = [];
    this.matchUsernames = [];
    if (!this.groupUsers.length && this.groupName) {
      this.loadGroupUsers();
    }
    this.modalVisible = true;
  }

  editConfig(item: HitlConfigItem): void {
    this.editingId = item.id;
    this.modalTitle = '编辑超时配置';
    this.formTitle = item.title || '';
    this.formEnabled = item.enabled;
    this.formTimeoutHours = item.timeoutHours;
    this.matchOptions = [...(item.matchOptionValues || [])];
    this.defaultOptions = [...(item.defaultOptionValues || [])];
    this.matchTagInput = '';
    this.defaultTagInput = '';
    this.kvRows = Object.entries(item.matchInputDefaults || {}).map(([k, v]) => ({
      key: k,
      value: v,
    }));
    const isChoice = item.matchOptionValues && item.matchOptionValues.length > 0;
    this.formType = isChoice ? 'choice' : 'input';
    this.savedMatchUsers = [...(item.matchUsers || [])];
    this.matchUsernames = this.savedMatchUsers.map((u) => u.username);
    // 重新拉取组成员，确保合并最新列表与已保存的 matchUsers
    if (this.groupName) {
      this.loadGroupUsers();
    }
    this.modalVisible = true;
  }

  saveConfig(): void {
    if (!this.formTitle.trim()) {
      this.msg.warning('标题不能为空');
      return;
    }
    if (this.formTimeoutHours == null || this.formTimeoutHours < 0) {
      this.msg.warning('超时时间不能为负');
      return;
    }
    if (this.formType === 'choice') {
      if (this.matchOptions.length === 0) {
        this.msg.warning('请至少添加一个匹配选项');
        return;
      }
      if (this.defaultOptions.length === 0) {
        this.msg.warning('请至少添加一个默认选项');
        return;
      }
    }
    if (this.formType === 'input') {
      const validRows = this.kvRows.filter((r) => r.key.trim() && r.value.trim());
      if (validRows.length === 0) {
        this.msg.warning('请至少添加一对字段名和默认值');
        return;
      }
    }

    const body = {
      groupName: this.groupName,
      title: this.formTitle.trim(),
      enabled: this.formEnabled,
      timeoutHours: this.formTimeoutHours,
      matchOptionValues: this.formType === 'choice' ? this.matchOptions : [],
      defaultOptionValues: this.formType === 'choice' ? this.defaultOptions : [],
      matchInputDefaults:
        this.formType === 'input'
          ? Object.fromEntries(this.kvRows.filter((r) => r.key.trim()).map((r) => [r.key.trim(), r.value.trim()]))
          : {},
      matchUsers: this.buildMatchUsers(),
    };

    const req$ = this.editingId
      ? this.hitlConfigService.updateConfig(this.editingId, body)
      : this.hitlConfigService.createConfig(body);

    req$.subscribe({
      next: () => {
        this.modalVisible = false;
        this.loadConfigs();
      },
      error: (e: any) => console.error(e),
    });
  }

  deleteConfig(id: number): void {
    this.hitlConfigService.deleteConfig(id, this.groupName).subscribe({
      next: () => this.loadConfigs(),
      error: (e: any) => console.error(e),
    });
  }

  toggleEnabled(item: HitlConfigItem, enabled: boolean): void {
    this.hitlConfigService.toggleEnabled(item.id, enabled).subscribe({
      next: () => (item.enabled = enabled),
      error: (e: any) => {
        console.error(e);
        this.loadConfigs();
      },
    });
  }

  addMatchTag(): void {
    const val = this.matchTagInput.trim();
    if (val && !this.matchOptions.includes(val)) {
      this.matchOptions = [...this.matchOptions, val];
    }
    this.matchTagInput = '';
  }

  removeMatchTag(idx: number): void {
    this.matchOptions = this.matchOptions.filter((_, i) => i !== idx);
  }

  addDefaultTag(): void {
    const val = this.defaultTagInput.trim();
    if (val && !this.defaultOptions.includes(val)) {
      this.defaultOptions = [...this.defaultOptions, val];
    }
    this.defaultTagInput = '';
  }

  removeDefaultTag(idx: number): void {
    this.defaultOptions = this.defaultOptions.filter((_, i) => i !== idx);
  }

  addKvRow(key = '', value = ''): void {
    this.kvRows = [...this.kvRows, { key, value }];
  }

  removeKvRow(idx: number): void {
    this.kvRows = this.kvRows.filter((_, i) => i !== idx);
  }

  /** 依据选中的 username 列表，结合 groupUsers 构造提交用 matchUsers */
  private buildMatchUsers(): HitlMatchUser[] {
    return this.matchUsernames.map((username) => {
      const found = this.groupUsers.find((u) => u.username === username);
      return {
        username,
        lastName: found?.lastName || '',
      };
    });
  }
}
