import { Injectable } from '@angular/core';
import { interval, Subject, Subscription } from 'rxjs';
import { environment } from '../../../environments/environment';
import { toWebSocketUrl } from '@config/app.config.helpers';

/** WebSocket 通道类型，按业务域划分 */
export type WsChannel = 'chat' | 'stats';

/** 全部通道列表，用于初始化和批量操作 */

/** 心跳检测周期：10 分钟 */
const HEARTBEAT_PERIOD = 60 * 1000 * 10;
/** 重连周期：5 秒 */
const RECONNECT_PERIOD = 5 * 1000;

/** 单个通道的连接状态 */
interface ChannelConnection {
  webSocket: WebSocket | null;
  url: string;
  connectSuccess: boolean;
  messageSubject: Subject<unknown>;
  connected$: Subject<void>;
  disconnected$: Subject<void>;
  reconnectFlag: boolean;
  reconnectSubscription: Subscription | null;
  serverTimeoutSubscription: Subscription | null;
  /** 意外断开时是否自动重连。chat 全局 true；stats 按需控制 */
  autoReconnect: boolean;
}

/**
 * 多通道 WebSocket 管理器。
 *
 * - chat 通道：切组时全局建立，自动重连。承载会话/任务大盘/数字员工实时消息 + 全部 action。
 * - stats 通道：按需建立，进入数据看板页面时连接，离开后延迟 30s 断开。
 *   不在数据看板页面时断线不自动重连。
 *
 * 各通道独立心跳、独立重连，互不影响。
 */
@Injectable({ providedIn: 'root' })
export class WebSocketService {
  private readonly channels = new Map<WsChannel, ChannelConnection>();

  /** stats 通道当前绑定的 groupCode */
  private statsGroupCode = '';
  /** 数据看板页面是否活跃（控制 stats 自动重连） */
  private statsActive = false;
  /** stats 延迟断开定时器 */
  private statsDisconnectTimer: ReturnType<typeof setTimeout> | null = null;

  constructor() {
    this.channels.set('chat', this.createChannelConnection(true));
    this.channels.set('stats', this.createChannelConnection(false));
  }

  private createChannelConnection(autoReconnect: boolean): ChannelConnection {
    return {
      webSocket: null,
      url: '',
      connectSuccess: false,
      messageSubject: new Subject<unknown>(),
      connected$: new Subject<void>(),
      disconnected$: new Subject<void>(),
      reconnectFlag: false,
      reconnectSubscription: null,
      serverTimeoutSubscription: null,
      autoReconnect,
    };
  }

  private getConn(channel: WsChannel): ChannelConnection {
    const conn = this.channels.get(channel);
    if (!conn) throw new Error(`[WebSocketService] 未知通道: ${channel}`);
    return conn;
  }

  // ---------------------------------------------------------------------------
  // 公共 API：消息流
  // ---------------------------------------------------------------------------

  /** 获取指定通道的消息流 */
  messages(channel: WsChannel): Subject<unknown> {
    return this.getConn(channel).messageSubject;
  }

  /** 通道连接（或重连）成功事件 */
  connected(channel: WsChannel): Subject<void> {
    return this.getConn(channel).connected$;
  }

  /** 通道意外断开事件（主动 disconnectAll 不触发） */
  disconnected(channel: WsChannel): Subject<void> {
    return this.getConn(channel).disconnected$;
  }

  /** 通道是否已连接 */
  isConnected(channel: WsChannel): boolean {
    return this.getConn(channel).connectSuccess;
  }

  /**
   * chat 正在握手或自动重连。
   * 用于 join-session-group：已连接则立即发；正在连则等 onopen；从未建连则不阻塞后续 HTTP。
   */
  isChatConnecting(): boolean {
    const conn = this.getConn('chat');
    if (conn.connectSuccess) return false;
    const state = conn.webSocket?.readyState;
    return state === WebSocket.CONNECTING || conn.reconnectFlag;
  }

  // ---------------------------------------------------------------------------
  // 公共 API：连接管理
  // ---------------------------------------------------------------------------

  /**
   * 切组后建立 chat 通道连接。
   * stats 通道：先清理旧连接（取消延迟断开定时器 + 断开旧 WS），
   * 若 stats 活跃（数据看板页面打开中）则重建，否则只清理不重建。
   */
  connectAll(groupCode: string): void {
    if (!groupCode) return;
    // chat 通道（全局）
    const chatUrl = `${environment.serverHost}/ws/agent/${groupCode}/chat/`;
    this.connectChannel('chat', chatUrl);
    // stats 通道：切组时必须清理旧连接
    this.cancelStatsDelayedDisconnect();
    if (this.statsActive) {
      // 数据看板页面活跃，重建 stats 连接
      this.statsGroupCode = groupCode;
      const statsUrl = `${environment.serverHost}/ws/agent/${groupCode}/stats/`;
      this.connectChannel('stats', statsUrl);
    } else {
      // 不在数据看板页面，直接断开旧 stats 连接（不重建）
      this.disconnectChannel('stats');
    }
  }

  /** 断开 chat 通道（主动关闭，不触发 disconnected$，不启动重连） */
  disconnectAll(): void {
    this.disconnectChannel('chat');
  }

  // ---------------------------------------------------------------------------
  // stats 通道按需连接管理
  // ---------------------------------------------------------------------------

  /**
   * 进入数据看板页面时调用。
   * 取消可能存在的延迟断开；若 stats 未连接则建立连接，已连接则复用。
   */
  connectStats(groupCode: string): void {
    if (!groupCode) return;
    this.statsActive = true;
    this.getConn('stats').autoReconnect = true;
    this.cancelStatsDelayedDisconnect();

    if (!this.isConnected('stats')) {
      this.statsGroupCode = groupCode;
      const statsUrl = `${environment.serverHost}/ws/agent/${groupCode}/stats/`;
      this.connectChannel('stats', statsUrl);
    }
  }

  /**
   * 离开数据看板页面时调用。
   * 延迟 delayMs 后断开 stats 连接；延迟期间若重新进入页面（调用 connectStats）则取消断开。
   */
  disconnectStatsDelayed(delayMs: number): void {
    this.statsActive = false;
    this.getConn('stats').autoReconnect = false;
    this.cancelStatsDelayedDisconnect();
    this.statsDisconnectTimer = setTimeout(() => {
      this.disconnectChannel('stats');
      this.statsDisconnectTimer = null;
    }, delayMs);
  }

  /** 取消 stats 延迟断开（内部方法，connectStats 时调用） */
  private cancelStatsDelayedDisconnect(): void {
    if (this.statsDisconnectTimer) {
      clearTimeout(this.statsDisconnectTimer);
      this.statsDisconnectTimer = null;
    }
  }

  /**
   * 向指定通道发送消息。
   * 仅 chat 通道用于发送 action；stats 通道只接收事件。
   */
  sendMessage(channel: WsChannel, message: string): void {
    const conn = this.getConn(channel);
    if (conn.webSocket) {
      conn.webSocket.send(message);
    }
  }

  // ---------------------------------------------------------------------------
  // 单通道连接生命周期
  // ---------------------------------------------------------------------------

  private connectChannel(channel: WsChannel, url: string): void {
    const conn = this.getConn(channel);
    this.cleanupChannel(channel);
    conn.url = toWebSocketUrl(url);
    conn.connectSuccess = false;
    this.createWebSocket(channel);
  }

  private createWebSocket(channel: WsChannel): void {
    const conn = this.getConn(channel);
    const ws = new WebSocket(conn.url);
    conn.webSocket = ws;
    ws.onopen = (e) => this.onOpen(channel, e);
    ws.onmessage = (e) => this.onMessage(channel, e);
    ws.onclose = (e) => this.onClose(channel, e);
    ws.onerror = (e) => this.onError(channel, e);
  }

  private onOpen(channel: WsChannel, _e: Event): void {
    const conn = this.getConn(channel);
    conn.connectSuccess = true;
    this.stopReconnect(channel);
    this.heartCheckStart(channel);
    conn.connected$.next();
  }

  private onMessage(channel: WsChannel, event: MessageEvent): void {
    const conn = this.getConn(channel);
    let message: unknown;
    try {
      message = JSON.parse(event.data);
    } catch {
      return;
    }
    conn.messageSubject.next(message);
  }

  private onClose(channel: WsChannel, _e: CloseEvent): void {
    console.log(`[WebSocketService] 通道 ${channel} 连接关闭`);
    const conn = this.getConn(channel);
    conn.connectSuccess = false;
    if (conn.webSocket != null) {
      conn.webSocket.close();
    }
    conn.disconnected$.next();
    if (conn.autoReconnect) {
      this.reconnect(channel);
    }
    this.heartCheckStop(channel);
  }

  private onError(channel: WsChannel, _e: Event): void {
    console.log(`[WebSocketService] 通道 ${channel} 连接异常`);
    this.getConn(channel).connectSuccess = false;
  }

  // ---------------------------------------------------------------------------
  // 重连
  // ---------------------------------------------------------------------------

  private reconnect(channel: WsChannel): void {
    const conn = this.getConn(channel);
    if (conn.connectSuccess) {
      this.stopReconnect(channel);
      return;
    }
    if (conn.reconnectFlag) return;
    conn.reconnectFlag = true;
    conn.reconnectSubscription = interval(RECONNECT_PERIOD).subscribe((val) => {
      console.log(`[WebSocketService] 通道 ${channel} 重连: 第 ${val} 次`);
      this.connectChannel(channel, conn.url);
    });
  }

  private stopReconnect(channel: WsChannel): void {
    const conn = this.getConn(channel);
    conn.reconnectFlag = false;
    if (conn.reconnectSubscription) {
      conn.reconnectSubscription.unsubscribe();
      conn.reconnectSubscription = null;
    }
  }

  // ---------------------------------------------------------------------------
  // 心跳
  // ---------------------------------------------------------------------------

  private heartCheckStart(channel: WsChannel): void {
    const conn = this.getConn(channel);
    this.heartCheckStop(channel);
    conn.serverTimeoutSubscription = interval(HEARTBEAT_PERIOD).subscribe(() => {
      if (conn.webSocket != null && conn.webSocket.readyState === 1) {
        // 连接正常
      } else {
        this.heartCheckStop(channel);
        if (conn.autoReconnect) {
          this.reconnect(channel);
          console.log(`[WebSocketService] 通道 ${channel} 心跳检测断开，开始重连`);
        }
      }
    });
  }

  private heartCheckStop(channel: WsChannel): void {
    const conn = this.getConn(channel);
    if (conn.serverTimeoutSubscription) {
      conn.serverTimeoutSubscription.unsubscribe();
      conn.serverTimeoutSubscription = null;
    }
  }

  // ---------------------------------------------------------------------------
  // 清理
  // ---------------------------------------------------------------------------

  /**
   * 建新连接前清理旧连接（不触发 disconnected$，不启动重连，不停心跳——由调用方决定）
   */
  private cleanupChannel(channel: WsChannel): void {
    const conn = this.getConn(channel);
    this.stopReconnect(channel);
    this.heartCheckStop(channel);
    if (conn.webSocket != null) {
      conn.webSocket.onclose = null;
      conn.webSocket.close();
      conn.webSocket = null;
    }
  }

  /** 主动断开通道（清理 + 重置状态） */
  private disconnectChannel(channel: WsChannel): void {
    this.cleanupChannel(channel);
    const conn = this.getConn(channel);
    conn.connectSuccess = false;
    conn.url = '';
  }
}
