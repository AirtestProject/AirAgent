import { ChangeDetectionStrategy, Component, Input, OnDestroy, OnInit, TemplateRef, ViewChild, computed, signal } from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { Subject } from 'rxjs';
import { finalize, takeUntil } from 'rxjs/operators';
import { environment } from '../../../../environments/environment';
import { canOpenImClient, getImProductName } from '@config/app.config.helpers';
import { HttpClientService } from '../../../services/core/httpClient.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { GroupSettingService } from '../../../services/settings/group-setting.service';
import { NotifyApiConfig } from '../task-notify-config/task-notify-config.component';
import { NotifyConfigService, NotifyLogItem } from '../../../services/settings/notify-config.service';

type MonitorChannelType = 'im_dm' | 'im_group' | 'Webhook';

interface MonitorChannel {
  type: MonitorChannelType;
  target: string;
  enabled: boolean;
}

interface MonitorChannelSummary {
  type: MonitorChannel['type'];
  count: number;
}

interface MonitorReceiverSummary {
  visible: string[];
  hidden: string[];
}

interface MonitorConfigItem {
  id: string;
  agentId: number;
  name: string;
  agentName: string;
  group: string;
  enabled: boolean;
  configured: boolean;
  editable: boolean;
  cooldownMinutes: number;
  repeatInterval: string;
  channels: MonitorChannel[];
  channelSummary: MonitorChannelSummary[];
  receiverSummary: MonitorReceiverSummary;
  status: '空闲' | '执行中';
  updatedAt: string;
}

interface MonitorApiItem {
  agent_id: number;
  agent_name: string;
  display_name: string;
  group_name: string;
  editable: boolean;
  config: {
    enabled: boolean;
    alert_type: string;
    cooldown_minutes: number;
    repeat_minutes: number;
    channels: {
      channel_type: 'im_dm' | 'im_group' | 'webhook';
      target: string;
      enabled: boolean;
    }[];
    updated_at: string;
  } | null;
  updated_at: string | null;
}

interface MonitorRequestItem {
  agentId: number;
  enabled: boolean;
  alertType: 'offline';
  cooldownMinutes: number;
  repeatMinutes: number;
  channels: { channelType: 'im_dm' | 'im_group' | 'webhook'; target: string; enabled: boolean }[];
}

const MONITOR_BASE_URL = `${environment.serverHost}/agent/dw-monitor`;
const REPEAT_INTERVALS: Record<string, number> = {
  '不重复（只通知一次）': 0,
  '每 30 分钟': 30,
  '每 1 小时': 60,
  '每 4 小时': 240,
  每天: 1440,
};
const REPEAT_LABELS: Record<number, string> = {
  0: '不重复（只通知一次）',
  30: '每 30 分钟',
  60: '每 1 小时',
  240: '每 4 小时',
  1440: '每天',
};
const IM_NAME = getImProductName();
const CHANNEL_TYPE_TO_LABEL: Record<MonitorChannelType, 'im_dm' | 'im_group' | 'webhook'> = {
  im_dm: 'im_dm',
  im_group: 'im_group',
  Webhook: 'webhook',
};
const CHANNEL_LABEL_TO_TYPE: Record<'im_dm' | 'im_group' | 'webhook', MonitorChannelType> = {
  im_dm: 'im_dm',
  im_group: 'im_group',
  webhook: 'Webhook',
};

/** app.config.ts 未配置 urls.im.openClient 时，IM 渠道不可用 */
const IM_CHANNEL_AVAILABLE = canOpenImClient();
const ALL_CHANNEL_TYPE_OPTIONS: ReadonlyArray<{ value: MonitorChannelType; label: string }> = [
  { value: 'im_dm', label: `${IM_NAME}单聊` },
  { value: 'im_group', label: `${IM_NAME}群` },
  { value: 'Webhook', label: 'Webhook' },
];
const DEFAULT_CHANNEL_TYPE: MonitorChannelType = IM_CHANNEL_AVAILABLE ? 'im_dm' : 'Webhook';


@Component({
  selector: 'app-agno-agent-monitor-config',
  templateUrl: './agno-agent-monitor-config.component.html',
  styleUrls: ['./agno-agent-monitor-config.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AgnoAgentMonitorConfigComponent implements OnInit, OnDestroy {
  private readonly destroy$ = new Subject<void>();
  private teamInitialized = false;
  private prevTeam: string | null = null;

  @Input() isFullscreen = false;

  readonly statusOptions = ['已开启', '未开启', '未配置'];
  readonly configs = signal<MonitorConfigItem[]>([]);
  readonly loading = signal(false);
  readonly saving = signal(false);
  readonly errorText = signal('');
  readonly pageIndex = signal(1);
  readonly pageSize = signal(10);
  readonly total = signal(0);
  readonly statusOptionsApi = { '全部状态': 'all', 已开启: 'on', 未开启: 'off', 未配置: 'none' } as const;

  selectedStatus = signal('全部状态');
  searchValue = signal('');
  selectedIds = signal<string[]>([]);
  configVisible = signal(false);
  editingConfig = signal<MonitorConfigItem | null>(null);
  batchEditing = signal(false);
  confirmModalTitle = '';
  confirmModalContent = '';
  confirmModalOkText = '确认';
  confirmModalIcon = 'warning';
  confirmModalDanger = false;
  draftEnabled = true;
  draftAlertType = '离线';
  draftCooldown = 5;
  draftRepeatInterval = '不重复（只通知一次）';
  draftChannels: MonitorChannel[] = [];
  newChannelType: MonitorChannel['type'] = DEFAULT_CHANNEL_TYPE;
  newChannelTarget = '';

  /** 通知渠道类型选项（下拉 nz-option 数据源）；IM 未配置时只保留 Webhook */
  readonly channelTypeOptions = ALL_CHANNEL_TYPE_OPTIONS.filter(
    (opt) => IM_CHANNEL_AVAILABLE || opt.value === 'Webhook'
  );
  readonly imName = IM_NAME;
  readonly channelTypeLabels: Record<MonitorChannelType, string> = {
    im_dm: `${IM_NAME}单聊`,
    im_group: `${IM_NAME}群`,
    Webhook: 'Webhook',
  };

  // ── Im单聊 用户搜索（新增行） ──
  editingChannelIndex: number | null = null;
  editingChannelType: MonitorChannel['type'] = IM_CHANNEL_AVAILABLE ? 'im_group' : 'Webhook';
  editingChannelTarget = '';

  // ── 任务执行通知配置 ──
  notifyConfig: NotifyApiConfig = {
    notifyMode: 'off',
    enabled: false,
    onStart: false,
    onSuccess: false,
    onFailure: false,
    onTimeout: false,
    onHitl: false,
    targets: [
      { targetType: 'task_creator', displayName: '任务发起人' },
      { targetType: 'related_person', displayName: '任务关联人' },
    ],
  };
  readonly notifyLoading = signal(false);
  readonly notifySaving = signal(false);
  // ── 数字员工超时设置 ──
  agentTimeoutValue: number | null = 30;
  agentTimeoutSettingId: number | null = null;
  agentTimeoutLoading = signal(false);
  agentTimeoutSaving = signal(false);

  // ── 任务处理超时设置 ──
  taskTimeoutValue: number | null = 60;

  // ── 发送流水 ──
  readonly notifyLogPanelOpen = signal(false);
  readonly notifyLogLoading = signal(false);
  readonly notifyLogEventFilter = signal<string[]>([]);
  readonly NOTIFY_LOG_EVENTS = [
    { value: 'on_start' },
    { value: 'on_success' },
    { value: 'on_failure' },
    { value: 'on_timeout' },
    { value: 'on_hitl' },
  ] as const;
  private readonly notifyLogs = signal<NotifyLogItem[]>([]);
  readonly filteredNotifyLogs = computed(() => {
    const filter = this.notifyLogEventFilter();
    const logs = this.notifyLogs();
    return filter.length === 0 ? logs : logs.filter((l) => filter.includes(l.eventType));
  });
  taskTimeoutSaving = signal(false);

  constructor(
    private readonly http: HttpClientService,
    private readonly userRole: UserRoleService,
    private readonly message: NzMessageService,
    private readonly modal: NzModalService,
    private readonly groupSettingService: GroupSettingService,
    private readonly notifyConfigService: NotifyConfigService,
  ) {}

  ngOnInit(): void {
    this.userRole.selectTeamChange.pipe(takeUntil(this.destroy$)).subscribe((next) => {
      const nextTeam = (next ?? '').trim();
      if (!this.teamInitialized) {
        // BehaviorSubject 首次同步 replay，作为初始加载，避免与 ngOnInit 重复请求
        this.teamInitialized = true;
        this.prevTeam = nextTeam;
        this.loadConfigs();
        this.loadAgentTimeout();
        this.loadNotifyConfig();
        return;
      }
      if (nextTeam === this.prevTeam) return;
      this.prevTeam = nextTeam;
      this.pageIndex.set(1);
      this.loadConfigs();
      this.loadAgentTimeout();
      this.loadNotifyConfig();
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  // ---------------------------------------------------------------------------
  // 任务执行通知配置
  // ---------------------------------------------------------------------------

  loadNotifyConfig(): void {
    if (!this.groupName) return;
    this.notifyLoading.set(true);
    this.notifyConfigService.getGlobal(this.groupName)
      .pipe(takeUntil(this.destroy$), finalize(() => this.notifyLoading.set(false)))
      .subscribe({
        next: (res) => {
          this.notifyConfig = res;
          this.taskTimeoutValue = res.timeoutMinutes ?? null;
        },
        error: () => {},
      });
  }

  saveNotifyConfig(): void {
    if (!this.groupName) return;
    const { onStart, onSuccess, onFailure, onTimeout, onHitl, notifyMode } = this.notifyConfig;
    if (notifyMode !== 'off' && !onStart && !onSuccess && !onFailure && !onTimeout && !onHitl) {
      this.message.warning('请至少选择一个触发事件');
      return;
    }
    if (notifyMode !== 'off' && !this.notifyConfig.targets?.length) {
      this.message.warning('通知目标不能为空，请至少添加一个目标');
      return;
    }
    this.notifySaving.set(true);
    this.notifyConfigService.saveGlobal(this.groupName, this.notifyConfig)
      .pipe(takeUntil(this.destroy$), finalize(() => this.notifySaving.set(false)))
      .subscribe({
        next: () => this.message.success('全局通知配置已保存'),
        error: (err) => {
          if (err?.status === 403) {
            this.message.error('无权限：仅项目组管理员或平台管理员可修改通知配置');
          } else if (err?.status === 404) {
            this.message.error('保存失败：项目组不存在');
          } else {
            this.message.error('保存失败，请重试');
          }
        },
      });
  }

  // ---------------------------------------------------------------------------
  // 数字员工超时设置
  // ---------------------------------------------------------------------------

  loadAgentTimeout(): void {
    if (!this.groupName) return;
    this.agentTimeoutLoading.set(true);
    this.groupSettingService
      .get(this.groupName)
      .pipe(takeUntil(this.destroy$), finalize(() => this.agentTimeoutLoading.set(false)))
      .subscribe({
        next: (res) => {
          const item = Array.isArray(res) && res.length > 0 ? res[0] : null;
          if (item) {
            this.agentTimeoutSettingId = item.id;
            this.agentTimeoutValue = item.agentTimeout ?? 30;
          } else {
            this.agentTimeoutSettingId = null;
            this.agentTimeoutValue = 30;
          }
        },
        error: () => {
          this.agentTimeoutSettingId = null;
          this.agentTimeoutValue = 30;
        },
      });
  }

  saveAgentTimeout(): void {
    if (!this.groupName) return;
    const timeout = this.agentTimeoutValue ?? 30;
    this.agentTimeoutSaving.set(true);
    if (this.agentTimeoutSettingId != null) {
      this.groupSettingService
        .update(this.agentTimeoutSettingId, { agentTimeout: timeout, groupName: this.groupName })
        .pipe(takeUntil(this.destroy$), finalize(() => this.agentTimeoutSaving.set(false)))
        .subscribe({
          next: () => this.message.success('超时时间已更新'),
          error: () => this.message.error('更新失败，请重试'),
        });
    } else {
      this.groupSettingService
        .create({ groupName: this.groupName, agentTimeout: timeout })
        .pipe(takeUntil(this.destroy$), finalize(() => this.agentTimeoutSaving.set(false)))
        .subscribe({
          next: (res) => {
            this.agentTimeoutSettingId = res?.id ?? null;
            this.message.success('超时时间已设置');
          },
          error: () => this.message.error('设置失败，请重试'),
        });
    }
  }

  saveTaskTimeout(): void {
    if (!this.groupName) return;
    this.taskTimeoutSaving.set(true);
    this.notifyConfigService.saveGlobal(this.groupName, { ...this.notifyConfig, timeoutMinutes: this.taskTimeoutValue })
      .pipe(takeUntil(this.destroy$), finalize(() => this.taskTimeoutSaving.set(false)))
      .subscribe({
        next: () => this.message.success('超时时间已更新'),
        error: () => this.message.error('更新失败，请重试'),
      });
  }

  private get groupName(): string {
    return this.userRole.selectTeam || '';
  }

  // ---------------------------------------------------------------------------
  // 发送流水
  // ---------------------------------------------------------------------------

  onNotifyLogPanelChange(open: boolean): void {
    this.notifyLogPanelOpen.set(open);
    if (open && !this.notifyLogs().length) {
      this.loadNotifyLogs();
    }
  }

  onNotifyLogEventFilterChange(val: string): void {
    this.notifyLogEventFilter.set(val as any);
  }

  toggleNotifyLogEventFilter(val: string): void {
    const cur = this.notifyLogEventFilter();
    this.notifyLogEventFilter.set(
      cur.includes(val) ? cur.filter((v) => v !== val) : [...cur, val],
    );
  }

  clearNotifyLogEventFilter(): void {
    this.notifyLogEventFilter.set([]);
  }

  private loadNotifyLogs(): void {
    if (!this.groupName) return;
    this.notifyLogLoading.set(true);
    this.notifyConfigService.getLogs(this.groupName)
      .pipe(takeUntil(this.destroy$), finalize(() => this.notifyLogLoading.set(false)))
      .subscribe({
        next: (res) => {
          this.notifyLogs.set(res?.results ?? []);
        },
        error: () => this.notifyLogs.set([]),
      });
  }

  loadConfigs(): void {
    if (!this.groupName) {
      this.configs.set([]);
      return;
    }
    this.loading.set(true);
    this.errorText.set('');
    const status = this.statusOptionsApi[this.selectedStatus() as keyof typeof this.statusOptionsApi];
    const params: Record<string, string | number> = {
      groupName: this.groupName,
      status,
      limit: this.pageSize(),
      offset: (this.pageIndex() - 1) * this.pageSize(),
    };
    const search = this.searchValue().trim();
    if (search) {
      params.search = search;
    }
    this.http.getRaw(MONITOR_BASE_URL, params)
      .pipe(finalize(() => this.loading.set(false)), takeUntil(this.destroy$))
      .subscribe({
        next: (response) => {
          this.total.set(response?.count ?? 0);
          this.configs.set((response?.results ?? []).map((item:any) => this.mapApiItem(item)));
          this.selectedIds.set([]);
        },
        error: () => {
          this.total.set(0);
          this.configs.set([]);
          this.errorText.set('加载监控配置失败，请稍后重试。');
        },
      });
  }

  private mapApiItem(item: MonitorApiItem): MonitorConfigItem {
    const config = item.config;
    const channels = (config?.channels ?? []).map((channel) => ({
      type: CHANNEL_LABEL_TO_TYPE[channel.channel_type],
      target: channel.target,
      enabled: channel.enabled,
    }));
    return {
      id: String(item.agent_id),
      agentId: item.agent_id,
      name: item.display_name || item.agent_name,
      agentName: item.agent_name,
      group: item.group_name,
      enabled: config?.enabled ?? false,
      configured: config !== null,
      editable: item.editable,
      cooldownMinutes: config?.cooldown_minutes ?? 5,
      repeatInterval: REPEAT_LABELS[config?.repeat_minutes ?? 60] ?? '每 1 小时',
      channels,
      channelSummary: this.createChannelSummary(channels),
      receiverSummary: this.createReceiverSummary(channels),
      status: '空闲',
      updatedAt: this.formatDate(config?.updated_at ?? item.updated_at),
    };
  }

  private formatDate(value: string | null): string {
    return value ? new Date(value).toLocaleString('zh-CN', { hour12: false }) : '—';
  }

  filteredConfigs = computed(() => this.configs());

  selectedConfigs = computed(() => {
    const selectedIds = new Set(this.selectedIds());
    return this.configs().filter((item) => selectedIds.has(item.id));
  });

  get allSelected(): boolean {
    const visible = this.filteredConfigs();
    return visible.length > 0 && visible.every((item) => this.selectedIds().includes(item.id));
  }

  selectStatus(status: string): void {
    this.selectedStatus.set(status);
    this.pageIndex.set(1);
    this.loadConfigs();
  }

  onSearchChange(value: string): void {
    this.searchValue.set(value);
    this.pageIndex.set(1);
    this.loadConfigs();
  }

  onPageIndexChange(page: number): void {
    this.pageIndex.set(page);
    this.loadConfigs();
  }

  onPageSizeChange(size: number): void {
    this.pageSize.set(size);
    this.pageIndex.set(1);
    this.loadConfigs();
  }

  toggleSelection(id: string): void {
    const selected = this.selectedIds();
    this.selectedIds.set(selected.includes(id) ? selected.filter((item) => item !== id) : [...selected, id]);
  }

  toggleAll(): void {
    const visibleIds = this.filteredConfigs().map((item) => item.id);
    this.selectedIds.set(
      this.allSelected
        ? this.selectedIds().filter((id) => !visibleIds.includes(id))
        : Array.from(new Set([...this.selectedIds(), ...visibleIds]))
    );
  }

  toggleConfig(item: MonitorConfigItem): void {
    if (this.saving()) return;
    const nextEnabled = !item.enabled;
    this.saveItems([{ ...this.toRequestItem(item), enabled: nextEnabled }], () => {
      this.configs.update((items) => items.map((config) => config.id === item.id ? { ...config, enabled: nextEnabled, configured: true } : config));
      this.message.success(nextEnabled ? '监控已开启' : '监控已关闭');
    });
  }

  openConfig(item?: MonitorConfigItem): void {
    const selectedConfigs = this.selectedConfigs();
    const isBatch = !item && selectedConfigs.length > 1;
    const source = item ?? selectedConfigs[0] ?? this.configs()[0];
    if (!source) return;
    this.batchEditing.set(isBatch);
    this.editingConfig.set(isBatch ? null : source);
    this.draftEnabled = isBatch ? false : source.enabled;
    this.draftAlertType = '离线';
    this.draftCooldown = isBatch ? 5 : source.cooldownMinutes;
    this.draftRepeatInterval = isBatch ? '每 1 小时' : source.repeatInterval;
    this.draftChannels = isBatch ? [] : source.channels.map((channel) => ({ ...channel }));
    this.newChannelType = DEFAULT_CHANNEL_TYPE;
    this.newChannelTarget = '';
    this.editingChannelIndex = null;
    this.configVisible.set(true);
  }

  closeConfig(): void {
    if (!this.saving()) {
      this.configVisible.set(false);
      this.batchEditing.set(false);
      this.editingConfig.set(null);
    }
  }

  private validateChannelTarget(type: MonitorChannel['type'], target: string): string | null {
    if (!target) return '请输入通知渠道内容';
    if (type === 'im_group' && !/^\d+$/.test(target)) return `${IM_NAME}群必须是数字`;
    if (type === 'im_dm' && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(target)) return `${IM_NAME}单聊必须是邮箱格式`;
    if (type === 'Webhook') {
      try {
        const url = new URL(target);
        if (url.protocol !== 'http:' && url.protocol !== 'https:') return 'Webhook必须是网址';
      } catch {
        return 'Webhook必须是网址';
      }
    }
    return null;
  }

  addChannel(): void {
    const target = this.newChannelTarget.trim();
    const error = this.validateChannelTarget(this.newChannelType, target);
    if (error) {
      this.message.warning(error);
      return;
    }
    this.draftChannels = [...this.draftChannels, { type: this.newChannelType, target, enabled: true }];
    this.newChannelTarget = '';
  }

  removeChannel(index: number): void {
    this.draftChannels = this.draftChannels.filter((_, channelIndex) => channelIndex !== index);
    if (this.editingChannelIndex === index) this.editingChannelIndex = null;
  }

  editChannel(index: number): void {
    const channel = this.draftChannels[index];
    if (!channel) return;
    this.editingChannelIndex = index;
    this.editingChannelType = channel.type;
    this.editingChannelTarget = channel.target;
  }

  cancelEditChannel(): void {
    this.editingChannelIndex = null;
  }

  saveChannelEdit(): void {
    const index = this.editingChannelIndex;
    const target = this.editingChannelTarget.trim();
    const error = this.validateChannelTarget(this.editingChannelType, target);
    if (index === null || error) {
      if (error) this.message.warning(error);
      return;
    }
    this.draftChannels = this.draftChannels.map((channel, channelIndex) => channelIndex === index
      ? { ...channel, type: this.editingChannelType, target }
      : channel);
    this.editingChannelIndex = null;
  }

  toggleChannel(index: number): void {
    this.draftChannels = this.draftChannels.map((channel, channelIndex) => channelIndex === index ? { ...channel, enabled: !channel.enabled } : channel);
  }

  testChannel(channel: MonitorChannel): void {
    const current = this.editingConfig();
    if (!current || !this.groupName || this.batchEditing()) return;
    this.http.postRaw(`${MONITOR_BASE_URL}/test-channel`, {
      groupName: this.groupName,
      agentId: current.agentId,
      channel: { channelType: CHANNEL_TYPE_TO_LABEL[channel.type], target: channel.target },
    }).pipe(takeUntil(this.destroy$)).subscribe({
      next: (response: { ok?: boolean; error?: string }) => response?.ok === false ? this.message.error(response.error || '测试通知发送失败') : this.message.success('测试消息已发送'),
      error: () => this.message.error('测试通知发送失败，请稍后重试'),
    });
  }

  saveConfig(): void {
    const current = this.editingConfig();
    if (!current && !this.batchEditing()) return;
    const pendingTarget = this.newChannelTarget.trim();
    if (pendingTarget) {
      this.message.warning('有未添加的通知渠道内容，请先点击添加');
      return;
    }
    const selectedConfigs = this.selectedConfigs();
    const targets = this.batchEditing() ? selectedConfigs : current ? [current] : [];
    if (!targets.length) return;
    this.saveItems(targets.map((item) => this.toRequestItem(item)), () => {
      this.configVisible.set(false);
      this.batchEditing.set(false);
      this.editingConfig.set(null);
      this.selectedIds.set([]);
      this.pageIndex.set(1);
      this.loadConfigs();
    });
  }

  private saveItems(items: MonitorRequestItem[], onSuccess: () => void): void {
    this.saving.set(true);
    const isBatch = items.length > 1;
    this.http.postRaw(`${MONITOR_BASE_URL}/batch_config`, { groupName: this.groupName, items })
      .pipe(finalize(() => this.saving.set(false)), takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success(isBatch ? `已批量保存 ${items.length} 个监控配置` : '监控配置已保存');
          onSuccess();
        },
        error: () => this.message.error('保存监控配置失败，请稍后重试'),
      });
  }

  private toRequestItem(item: MonitorConfigItem): MonitorRequestItem {
    const isSingleEditing = !this.batchEditing() && this.editingConfig()?.id === item.id;
    const channels = isSingleEditing || this.batchEditing() ? this.draftChannels : item.channels;
    return {
      agentId: item.agentId,
      enabled: isSingleEditing || this.batchEditing() ? this.draftEnabled : item.enabled,
      alertType: 'offline',
      cooldownMinutes: isSingleEditing || this.batchEditing() ? this.draftCooldown : item.cooldownMinutes,
      repeatMinutes: isSingleEditing || this.batchEditing() ? (REPEAT_INTERVALS[this.draftRepeatInterval] ?? 60) : (REPEAT_INTERVALS[item.repeatInterval] ?? 60),
      channels: channels.map((channel) => ({
        channelType: CHANNEL_TYPE_TO_LABEL[channel.type],
        target: channel.target,
        enabled: channel.enabled,
      })),
    };
  }

  confirmDelete(item: MonitorConfigItem): void {
    this.showConfirmModal({
      title: '删除监控配置',
      content: `确定删除「${item.name}」的监控配置吗？`,
      okText: '删除',
      danger: true,
    }).then((confirmed) => {
      if (confirmed) this.executeBatchDelete([item.agentId]);
    });
  }

  batchDelete(): void {
    const agentIds = this.selectedIds().map((id) => Number(id));
    if (!agentIds.length) return;
    this.showConfirmModal({
      title: '删除监控配置',
      content: `确定删除选中的 ${agentIds.length} 个监控配置吗？`,
      okText: '删除',
      danger: true,
    }).then((confirmed) => {
      if (!confirmed) return;
      this.executeBatchDelete(agentIds);
    });
  }

  private executeBatchDelete(agentIds: number[]): void {
    this.http.postRaw(`${MONITOR_BASE_URL}/batch_destroy`, { group_name: this.groupName, agent_ids: agentIds })
      .pipe(takeUntil(this.destroy$))
      .subscribe({
        next: () => {
          this.message.success('监控配置已删除');
          this.selectedIds.set([]);
          this.loadConfigs();
        },
        error: () => this.message.error('删除监控配置失败，请稍后重试'),
      });
  }

  private showConfirmModal(options: {
    title: string;
    content: string;
    okText?: string;
    icon?: string;
    danger?: boolean;
  }): Promise<boolean> {
    this.confirmModalTitle = options.title;
    this.confirmModalContent = options.content;
    this.confirmModalOkText = options.okText ?? '确认';
    this.confirmModalIcon = options.icon ?? 'warning';
    this.confirmModalDanger = options.danger ?? false;
    return new Promise((resolve) => {
      this.modal.create<unknown, 'confirm' | 'cancel' | undefined>({
        nzContent: this.confirmModalTpl,
        nzFooter: null,
        nzClosable: true,
        nzCentered: true,
        nzMaskClosable: false,
        nzWidth: 449,
        nzClassName: 'agno-confirm-modal',
      }).afterClose.pipe(takeUntil(this.destroy$), finalize(() => undefined)).subscribe((result) => {
        resolve(result === 'confirm');
      });
    });
  }

  @ViewChild('confirmModalTpl', { static: true }) confirmModalTpl!: TemplateRef<unknown>;

  channelLabel(channel: MonitorChannel): string {
    return channel.type === 'Webhook' ? channel.type : `${channel.type}：${channel.target}`;
  }

  channelLabels(channels: MonitorChannel[]): string {
    return channels.length ? channels.map((channel) => `${channel.type.padEnd(8, '　')} ${channel.target || '—'}`).join('\n') : '未配置';
  }

  private createChannelSummary(channels: MonitorChannel[]): MonitorChannelSummary[] {
    const counts = new Map<MonitorChannel['type'], number>();
    channels.forEach((channel) => counts.set(channel.type, (counts.get(channel.type) ?? 0) + 1));
    return (['im_dm', 'im_group', 'Webhook'] as const)
      .filter((type) => counts.has(type))
      .map((type) => ({ type, count: counts.get(type) ?? 0 }));
  }

  private createReceiverSummary(channels: MonitorChannel[]): MonitorReceiverSummary {
    const receivers = channels
      .filter((channel) => channel.type !== 'Webhook')
      .map((channel) => channel.type === 'im_group' ? `群：${channel.target}` : channel.target);
    return {
      visible: receivers.slice(0, 2),
      hidden: receivers.slice(2),
    };
  }

  isSelected(id: string): boolean {
    return this.selectedIds().includes(id);
  }
}
