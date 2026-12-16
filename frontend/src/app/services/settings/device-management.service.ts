import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

const mobileDevicesUrl = `${environment.serverHost}/api/dk/mobile_devices`;
const pcDevicesUrl = `${environment.serverHost}/api/dk/pc_devices`;

/** 设备统计数据 */
export interface DeviceStats {
  total: number;
  occupied: number;
  fault: number;
  idle: number;
}

/**
 * 单台设备信息。
 * 移动端字段为扁平结构（serialno/manufacturer/modelName/iosVersion/remoteOnline...）；
 * PC 端字段含 device_info/perform 嵌套（alias/ip/online/deviceInfo...）。
 * 两端字段集合不同，这里用宽接口 + 索引签名兼容，统一以驼峰读取。
 */
export interface DeviceInfo {
  id: number;
  serialno: string;
  alias?: string;
  ip?: string;
  manufacturer?: string;
  model?: string;
  modelName?: string;
  platform?: string;
  iosVersion?: string;
  androidVersion?: string;
  /** 移动端在线标记 */
  remoteOnline?: boolean;
  /** PC 端在线标记 */
  online?: boolean;
  occupied?: boolean;
  occupyUsername?: string | null;
  occupyExpireTime?: string | null;
  occupyGroup?: string | null;
  occupyCategory?: string | null;
  sessionId?: string | null;
  /** PC 端设备详情 */
  deviceInfo?: Record<string, any>;
  [key: string]: any;
}

/** 设备列表响应 */
export interface DeviceListResponse {
  status: string;
  stats: DeviceStats;
  data: DeviceInfo[];
}

@Injectable({ providedIn: 'root' })
export class DeviceManagementService {
  constructor(private http: HttpClientService) {}

  /** 获取移动端设备列表 */
  getMobileDevices(groupName: string): Observable<DeviceListResponse> {
    return this.http.get(mobileDevicesUrl, { groupName });
  }

  /** 获取 PC 端设备列表 */
  getPcDevices(groupName: string): Observable<DeviceListResponse> {
    return this.http.get(pcDevicesUrl, { groupName });
  }
}
