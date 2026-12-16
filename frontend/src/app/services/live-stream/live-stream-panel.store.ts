import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';
import { Subject } from 'rxjs';

export type StreamItemState = 'live' | 'video' | 'error';
export type LiveDisplayMode = 'tab' | 'stack';

export interface LiveStreamItem {
  /** 身份 key：服务端 TaskInfo.info.stream，全局唯一 */
  stream: string;
  sessionId: string;
  /** 上下文用：所属 workflow run（一个 run 可对应多个 stream） */
  runId?: string;
  /** 可选展示标签，优先用于 tab 标题；无则降级到 shortId(stream) */
  label?: string;
  state: StreamItemState;
  /** VOD 录像地址，state=video 时有值 */
  videoUrl?: string;
}

interface LiveStreamPanelState {
  /**
   * 当前 session 的推流列表。
   * 切换 session 时由 setActiveSessionId 清空，WS replay 重新注入。
   */
  streams: LiveStreamItem[];
  /** 当前活跃的 session，由 bridge 同步 AgentChatStateService.sessionId */
  activeSessionId: string | null;
  /** 悬浮直播窗口是否可见 */
  panelVisible: boolean;
  /** 展示模式，持久化到 localStorage */
  displayMode: LiveDisplayMode;
  /** tab 模式下当前激活的 stream */
  activeStreamId: string | null;
}

const LS_MODE_KEY = 'liveStreamPanelMode';

function loadDisplayMode(): LiveDisplayMode {
  try {
    const v = localStorage.getItem(LS_MODE_KEY);
    if (v === 'tab' || v === 'stack') return v;
  } catch { /* ignore */ }
  return 'tab';
}

const initialState: LiveStreamPanelState = {
  streams: [],
  activeSessionId: null,
  panelVisible: false,
  displayMode: loadDisplayMode(),
  activeStreamId: null,
};

/** 每当有新推流加入时，emit 该 stream，供悬浮球弹气泡 */
export const liveStreamNewItem$ = new Subject<string>();

export const LiveStreamPanelStore = signalStore(
  { providedIn: 'root' },
  withState(initialState),
  withComputed((store) => ({
    /** 当前正在直播的流（state = live） */
    liveItems: computed(() => store.streams().filter((s) => s.state === 'live')),
    /** 是否有推流（控制悬浮球显隐） */
    hasAnyStream: computed(() => store.streams().length > 0),
    /**
     * 用于向后兼容：直接等于 streams（已过滤为当前 session）
     * 组件可统一用 visibleStreams()
     */
    visibleStreams: computed(() => store.streams()),
    hasVisibleStream: computed(() => store.streams().length > 0),
  })),
  withMethods((store) => ({
    /**
     * 推流开始（bridge 已确保只处理当前 session 的消息）。
     * 首条推流自动打开面板。
     */
    setLive(stream: string, sessionId: string, runId?: string, label?: string): void {
      const isNew = !store.streams().some((item) => item.stream === stream);

      patchState(store, (s) => {
        if (s.streams.some((item) => item.stream === stream)) {
          return {
            streams: s.streams.map((item) =>
              item.stream === stream
                ? { ...item, state: 'live' as StreamItemState, videoUrl: undefined, label: label || item.label }
                : item
            ),
          };
        }
        const newItem: LiveStreamItem = { stream, sessionId, runId, label: label || undefined, state: 'live' };
        const newStreams = [...s.streams, newItem];
        const isFirst = s.streams.length === 0;
        return {
          streams: newStreams,
          panelVisible: isFirst ? true : s.panelVisible,
          activeStreamId: s.activeStreamId ?? stream,
        };
      });

      if (isNew) {
        liveStreamNewItem$.next(stream);
      }
    },

    /** 推流结束：切换状态为 video；若无先行 live 记录则直接创建 */
    setVideo(stream: string, sessionId: string, runId: string | undefined, videoUrl: string, label?: string): void {
      const isNew = !store.streams().some((item) => item.stream === stream);

      patchState(store, (s) => {
        if (s.streams.some((item) => item.stream === stream)) {
          return {
            streams: s.streams.map((item) =>
              item.stream === stream
                ? { ...item, state: 'video' as StreamItemState, videoUrl, label: label || item.label }
                : item
            ),
          };
        }
        // 没有先行 live 记录（仅有 stop replay）→ 直接创建 video 条目
        const newItem: LiveStreamItem = { stream, sessionId, runId, label: label || undefined, state: 'video', videoUrl };
        const isFirst = s.streams.length === 0;
        return {
          streams: [...s.streams, newItem],
          panelVisible: isFirst ? true : s.panelVisible,
          activeStreamId: s.activeStreamId ?? stream,
        };
      });

      // 新建 video 条目时通知组件添加到 stableStreams
      if (isNew) {
        liveStreamNewItem$.next(stream);
      }
    },

    /**
     * 流异常中断 / 无录像（stop 但无 video_url）。
     * 不自动打开面板，不弹气泡通知。
     */
    setError(stream: string, sessionId: string, runId?: string, label?: string): void {
      patchState(store, (s) => {
        if (s.streams.some((item) => item.stream === stream)) {
          return {
            streams: s.streams.map((item) =>
              item.stream === stream
                ? { ...item, state: 'error' as StreamItemState, videoUrl: undefined, label: label || item.label }
                : item
            ),
          };
        }
        // 无先行 live 记录 → 直接创建 error 条目（不开面板、不通知）
        const newItem: LiveStreamItem = { stream, sessionId, runId, label: label || undefined, state: 'error' };
        return {
          streams: [...s.streams, newItem],
          activeStreamId: s.activeStreamId ?? stream,
        };
      });
    },

    /** 拖拽排序后更新顺序 */
    reorder(streams: string[]): void {
      patchState(store, (s) => {
        const map = new Map(s.streams.map((item) => [item.stream, item]));
        const reordered = streams
          .map((id) => map.get(id))
          .filter((item): item is LiveStreamItem => !!item);
        return { streams: reordered };
      });
    },

    /**
     * 同步当前活跃 session。
     * 切换时清空 streams（WS replay 会重新注入新 session 的推流）。
     */
    setActiveSessionId(sessionId: string | null): void {
      patchState(store, {
        activeSessionId: sessionId,
        streams: [],       // 清空，等 WS replay
        panelVisible: false,
        activeStreamId: null,
      });
    },

    /** 控制悬浮直播窗口可见性 */
    setPanelVisible(visible: boolean): void {
      patchState(store, { panelVisible: visible });
    },

    /** 切换展示模式，并持久化到 localStorage */
    setDisplayMode(mode: LiveDisplayMode): void {
      try {
        localStorage.setItem(LS_MODE_KEY, mode);
      } catch { /* ignore */ }
      patchState(store, { displayMode: mode });
    },

    /** 切换 tab 模式下的 active 流 */
    setActiveStreamId(stream: string): void {
      patchState(store, { activeStreamId: stream });
    },
  }))
);

/** LiveStreamPanelStore 的实例类型，供组件和服务注入时使用 */
export type LiveStreamPanelStoreType = InstanceType<typeof LiveStreamPanelStore>;
