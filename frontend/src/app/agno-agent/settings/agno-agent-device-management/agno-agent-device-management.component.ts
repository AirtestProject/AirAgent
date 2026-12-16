import { ChangeDetectionStrategy, Component, OnInit, OnDestroy, computed, signal } from '@angular/core';
import { Subject } from 'rxjs';
import { distinctUntilChanged, finalize, map, skip, takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { DeviceInfo, DeviceManagementService, DeviceStats } from '../../../services/settings/device-management.service';
import { UserRoleService } from '../../../services/core/userRole.service';
import { buildAirlabDeviceUrl, EXTERNAL_URLS, hasConfiguredUrl, openExternalUrl } from '@config/app.config.helpers';

type DeviceType = 'mobile' | 'pc';
type StatusFilter = '' | 'idle' | 'occupied' | 'fault';
type DeviceStatus = 'idle' | 'occupied' | 'fault';

@Component({
  selector: 'app-agno-agent-device-management',
  templateUrl: './agno-agent-device-management.component.html',
  styleUrls: ['./agno-agent-device-management.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AgnoAgentDeviceManagementComponent implements OnInit, OnDestroy {
  readonly canOpenAirlab = hasConfiguredUrl(EXTERNAL_URLS.airlab.origin);
  readonly deviceTabs: { key: DeviceType; label: string }[] = [
    { key: 'mobile', label: '移动端' },
    { key: 'pc', label: 'PC 端' },
  ];

  readonly statusFilters: { value: StatusFilter; label: string }[] = [
    { value: 'idle', label: '空闲' },
    { value: 'occupied', label: '被占用' },
    { value: 'fault', label: '故障' },
  ];

  readonly platformFilters: { value: 'ios' | 'android'; label: string }[] = [
    { value: 'android', label: 'Android' },
    { value: 'ios', label: 'iOS' },
  ];

  deviceType = signal<DeviceType>('mobile');
  stats = signal<DeviceStats>({ total: 0, occupied: 0, fault: 0, idle: 0 });
  devices = signal<DeviceInfo[]>([]);
  loading = signal(false);

  searchValue = signal('');
  statusFilter = signal<StatusFilter>('');
  brandFilter = signal('');
  platformFilter = signal<'' | 'ios' | 'android'>('');

  /** 当前端类型下出现的品牌清单（仅移动端有品牌列） */
  brandOptions = computed<string[]>(() => {
    if (this.deviceType() !== 'mobile') {
      return [];
    }
    const brands = this.devices()
      .map((d) => this.readBrand(d))
      .filter((b): b is string => !!b && b !== '-');
    return Array.from(new Set(brands)).sort((a, b) => a.localeCompare(b));
  });

  /** 经搜索 + 状态 + 品牌筛选后的列表 */
  filteredDevices = computed<DeviceInfo[]>(() => {
    const keyword = this.searchValue().trim().toLowerCase();
    const status = this.statusFilter();
    const brand = this.brandFilter();
    const platform = this.platformFilter();
    return this.devices().filter((d) => {
      if (status && this.resolveStatus(d) !== status) {
        return false;
      }
      if (brand && this.readBrand(d) !== brand) {
        return false;
      }
      if (platform && d.platform !== platform) {
        return false;
      }
      if (!keyword) {
        return true;
      }
      return this.matchKeyword(d, keyword);
    });
  });

  private destroy$ = new Subject<void>();
  private currentGroupName = '';

  constructor(
    private deviceService: DeviceManagementService,
    private userRole: UserRoleService,
    private msg: NzMessageService,
  ) {}

  ngOnInit(): void {
    this.currentGroupName = this.getGroupName();
    this.loadDevices();
    // selectTeamChange 是 BehaviorSubject，订阅即发当前值；跳过首发，仅响应真正的团队切换
    this.userRole.selectTeamChange
      .pipe(
        skip(1),
        map((g) => (g ?? '').trim()),
        distinctUntilChanged(),
        takeUntil(this.destroy$),
      )
      .subscribe((groupName) => {
        this.currentGroupName = groupName;
        this.loadDevices();
      });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  switchDeviceType(type: DeviceType): void {
    if (this.deviceType() === type) {
      return;
    }
    this.deviceType.set(type);
    this.searchValue.set('');
    this.statusFilter.set('');
    this.brandFilter.set('');
    this.platformFilter.set('');
    this.loadDevices();
  }

  /** 刷新当前设备列表 */
  refreshDevices(): void {
    this.loadDevices();
  }

  onSearch(value: string): void {
    this.searchValue.set(value);
  }

  onStatusChange(value: StatusFilter | null): void {
    this.statusFilter.set((value ?? '') as StatusFilter);
  }

  onBrandChange(value: string | null): void {
    this.brandFilter.set(value ?? '');
  }

  onPlatformChange(value: '' | 'ios' | 'android' | null): void {
    this.platformFilter.set((value ?? '') as '' | 'ios' | 'android');
  }

  openSession(sessionId: string): void {
    window.open(`/?session=${encodeURIComponent(sessionId)}`, '_blank');
  }

  viewScreen(device: DeviceInfo): void {
    const serialno = this.readSerialno(device);
    if (!serialno || serialno === '-') {
      return;
    }
    let path: string;
    if (this.deviceType() === 'pc') {
      path = 'remote-pc';
    } else {
      path = device.platform === 'ios' ? 'remote-device-ios' : 'remote-device';
    }
    openExternalUrl(buildAirlabDeviceUrl(path, serialno));
  }

  /** 解析设备状态：占用 > 离线(故障) > 空闲。移动端看 remoteOnline，PC 端看 online */
  resolveStatus(d: DeviceInfo): DeviceStatus {
    if (d.occupied) {
      return 'occupied';
    }
    const online = this.deviceType() === 'mobile' ? d.remoteOnline : d.online;
    if (online === false) {
      return 'fault';
    }
    return 'idle';
  }

  /** 状态在状态栏下方的副文案 */
  statusSubText(d: DeviceInfo): string {
    const status = this.resolveStatus(d);
    if (status === 'occupied') {
      const group = (d.occupyGroup || '').trim();
      const user = (d.occupyUsername || '').trim();
      if (group && user) {
        return `${group}-${user}`;
      }
      return group || user;
    }
    if (status === 'fault') {
      return '设备离线';
    }
    return '';
  }

  /** PC 端名称：alias */
  readName(d: DeviceInfo): string {
    return d.alias || d.deviceInfo?.name || '-';
  }

  readSerialno(d: DeviceInfo): string {
    return d.serialno || '-';
  }

  /** 移动端品牌：manufacturer */
  readBrand(d: DeviceInfo): string {
    return d.manufacturer || '-';
  }

  /** 移动端型号：modelName 优先于 model */
  readModel(d: DeviceInfo): string {
    return d.modelName || d.model || '-';
  }

  /** 移动端系统版本：按 platform 拼 iOS/Android 前缀 */
  readOsVersion(d: DeviceInfo): string {
    if (d.platform === 'ios') {
      return d.iosVersion ? `iOS ${d.iosVersion}` : '-';
    }
    if (d.platform === 'android') {
      return d.androidVersion ? `Android ${d.androidVersion}` : '-';
    }
    return d.iosVersion || d.androidVersion || '-';
  }

  /** PC 端 IP */
  readIp(d: DeviceInfo): string {
    return d.ip || '-';
  }

  /** session 短展示（两端目前均无 session 字段，预留） */
  readSessionShort(d: DeviceInfo): string {
    if (!d.sessionId) {
      return '-';
    }
    return d.sessionId.length > 8 ? `${d.sessionId.slice(0, 8)}…` : d.sessionId;
  }

  /** 关键词匹配：移动端查 序列号/品牌/型号；PC 端查 名称/序列号/IP */
  private matchKeyword(d: DeviceInfo, keyword: string): boolean {
    if (this.deviceType() === 'mobile') {
      const fields = [d.serialno, this.readBrand(d), this.readModel(d)];
      return fields.some((f) => (f ?? '').toLowerCase().includes(keyword));
    }
    const fields = [this.readName(d), d.serialno, this.readIp(d)];
    return fields.some((f) => (f ?? '').toLowerCase().includes(keyword));
  }

  trackByDevice(_: number, d: DeviceInfo): number {
    return d.id;
  }

  private loadDevices(): void {
    const groupName = this.getGroupName();
    if (!groupName) {
      this.devices.set([]);
      this.stats.set({ total: 0, occupied: 0, fault: 0, idle: 0 });
      return;
    }
    this.loading.set(true);
    const req = this.deviceType() === 'mobile'
      ? this.deviceService.getMobileDevices(groupName)
      : this.deviceService.getPcDevices(groupName);
    req
      .pipe(
        finalize(() => this.loading.set(false)),
        takeUntil(this.destroy$),
      )
      .subscribe({
        next: (res) => {
          this.stats.set(res?.stats ?? { total: 0, occupied: 0, fault: 0, idle: 0 });
          this.devices.set(Array.isArray(res?.data) ? res.data : []);
        },
        error: (err) => {
          const body = (err as Record<string, unknown>)?.error;
          const msg = (typeof body === 'object' && body && typeof (body as Record<string, unknown>)['error'] === 'string')
            ? (body as Record<string, unknown>)['error'] as string
            : '设备列表加载失败';
          this.msg.error(msg);
        },
      });
  }

  private getGroupName(): string {
    return (this.currentGroupName || this.userRole.getSelectTeam() || '').trim();
  }
}
