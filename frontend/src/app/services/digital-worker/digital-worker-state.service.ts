import { Injectable } from '@angular/core';
import { BehaviorSubject, Observable, combineLatest } from 'rxjs';
import { map, distinctUntilChanged } from 'rxjs/operators';
import { AgentChatStateService } from '../chat/agent-chat-state.service';
import { buildPromptHintTexts } from '@domain/digital-worker';

/** 已召唤的数字员工信息（精简版，用于输入框 Tag 展示 + WS 发送） */
export interface SummonedWorker {
  id: number;
  name: string;
  displayName: string;
  description: string;
  avatar: string;
  agentUrl: string;
  samplePrompt: string;
  suggestedPrompts?: string[];
}

/** 把列表/建议接口里的员工压成召唤态；空 suggestedPrompts 视为 [] */
export function toSummonedWorker(w: {
  id: number;
  name: string;
  displayName: string;
  description?: string;
  avatar?: string;
  agentUrl?: string;
  samplePrompt?: string;
  suggestedPrompts?: string[] | null;
}): SummonedWorker {
  const suggestedPrompts = Array.isArray(w.suggestedPrompts)
    ? w.suggestedPrompts.filter((s): s is string => typeof s === 'string' && !!s.trim()).map((s) => s.trim())
    : [];
  return {
    id: w.id,
    name: w.name,
    displayName: w.displayName,
    description: w.description || '',
    avatar: w.avatar || '',
    agentUrl: w.agentUrl || '',
    samplePrompt: w.samplePrompt || '',
    suggestedPrompts,
  };
}

export interface WorkerPromptHintItem {
  ord: number;
  text: string;
}

/** 输入框上方「你可以问」浮层的预计算视图 */
export interface WorkerPromptHintVm {
  visible: boolean;
  workerName: string;
  ariaLabel: string;
  items: WorkerPromptHintItem[];
}

const EMPTY_PROMPT_HINT: WorkerPromptHintVm = {
  visible: false,
  workerName: '',
  ariaLabel: '',
  items: [],
};

/**
 * 管理当前会话中已召唤的数字员工列表。
 *
 * - 会话级别：切换/新建会话时自动清空
 * - 同一专家只能召唤一次（按 id 去重）
 * - 广场卡片状态、输入框 @Tag、WS 发送均读取此 Service
 */
@Injectable({ providedIn: 'root' })
export class DigitalWorkerStateService {
  private workers$ = new BehaviorSubject<SummonedWorker[]>([]);
  /** 用户开始自定义输入或点选提示后，当前这次召唤不再展示浮层；新 summon 会复位 */
  private promptHintDismissed$ = new BehaviorSubject(false);
  /**
   * 已知 worker displayName 白名单：按「最近使用」有序保留，最多 100 个，跨会话 + 跨页面刷新保留。
   * 用于历史消息 @worker chip 高亮判定：既避免"被删字符串伪装成 chip"，
   * 又让曾经召唤过的 worker 在释放/刷新后仍保持历史气泡的高亮视觉。
   */
  private static readonly KNOWN_NAMES_STORAGE_KEY = 'agno.knownWorkerDisplayNames.v1';
  private static readonly MAX_KNOWN_DISPLAY_NAMES = 100;
  private knownDisplayNames$ = new BehaviorSubject<Set<string>>(this.loadKnownNamesFromStorage());

  /** 已召唤列表（observable） */
  readonly summonedWorkers$: Observable<SummonedWorker[]> = this.workers$.asObservable();

  /** 已知 displayName 白名单（最多 100 个最新，observable） */
  readonly knownDisplayNames: Observable<Set<string>> = this.knownDisplayNames$.asObservable();

  /** 已召唤的 id 集合（用于广场卡片快速判断） */
  readonly summonedIds$: Observable<Set<number>> = this.workers$.pipe(
    map((list) => new Set(list.map((w) => w.id))),
    distinctUntilChanged((a, b) => a.size === b.size && [...a].every((id) => b.has(id)))
  );

  /** 最后一个已召唤员工的建议提问浮层（非 schema；schema 时输入框本身会卸载） */
  readonly promptHint$: Observable<WorkerPromptHintVm> = combineLatest([this.workers$, this.promptHintDismissed$]).pipe(
    map(([workers, dismissed]) => this.buildPromptHintVm(workers, dismissed))
  );

  constructor(private chatState: AgentChatStateService) {
    // 会话切换时清空已召唤列表
    this.chatState.state$
      .pipe(
        map((s) => s.sessionId),
        distinctUntilChanged()
      )
      .subscribe(() => {
        this.clear();
      });
  }

  /** 当前已召唤列表快照 */
  get snapshot(): SummonedWorker[] {
    return this.workers$.value;
  }

  /** 已知 displayName 白名单快照（最多 100 个最新） */
  get knownDisplayNamesSnapshot(): Set<string> {
    return this.knownDisplayNames$.value;
  }

  /** 判断某个 worker 是否已被召唤 */
  isSummoned(workerId: number): boolean {
    return this.workers$.value.some((w) => w.id === workerId);
  }

  /** 召唤一个数字员工（去重）。showHint 默认 true；从输入框回扫 @Tag 时传 false，避免切会话把已关掉的浮层再次打开 */
  summon(worker: SummonedWorker, opts?: { showHint?: boolean }): void {
    if (worker.displayName) {
      this.rememberKnownDisplayNames([worker.displayName]);
    }
    if (this.isSummoned(worker.id)) return;
    this.workers$.next([...this.workers$.value, worker]);
    if (opts?.showHint !== false) {
      this.promptHintDismissed$.next(false);
    }
  }

  /** 用户点选提示或开始自定义输入后关闭当前浮层 */
  dismissPromptHint(): void {
    if (!this.promptHintDismissed$.value) {
      this.promptHintDismissed$.next(true);
    }
  }

  /** 当前这次召唤是否已关闭提示浮层 */
  isPromptHintDismissed(): boolean {
    return this.promptHintDismissed$.value;
  }

  private buildPromptHintVm(workers: SummonedWorker[], dismissed: boolean): WorkerPromptHintVm {
    const last = workers[workers.length - 1];
    if (!last || dismissed) return EMPTY_PROMPT_HINT;
    const texts = buildPromptHintTexts(last.suggestedPrompts, last.samplePrompt);
    return {
      visible: true,
      workerName: last.displayName,
      ariaLabel: `你可以问「${last.displayName}」`,
      items: texts.map((text, i) => ({ ord: i + 1, text })),
    };
  }

  /**
   * 批量注册 displayName 到白名单（不改变 summonedWorkers$）。
   * 用于把"后端返回的可召唤候选列表"一次性喂进白名单，
   * 这样历史消息里即使是用户从未主动召唤过、但系统确实存在的 worker，
   * 也能在气泡里正确显示绿色 chip。最多保留最新 100 个。
   */
  registerKnownDisplayNames(displayNames: string[]): void {
    this.rememberKnownDisplayNames(displayNames);
  }

  /**
   * 将 displayName 记为「最新」并写入白名单：已存在则挪到末尾，超出 100 则丢弃最旧。
   * Set 保持插入序，末尾即最近使用。
   */
  private rememberKnownDisplayNames(displayNames: string[]): void {
    if (!displayNames || displayNames.length === 0) return;
    const incoming = displayNames.filter((name): name is string => typeof name === 'string' && !!name);
    if (incoming.length === 0) return;

    const next = new Set(this.knownDisplayNames$.value);
    for (const name of incoming) {
      if (next.has(name)) next.delete(name);
      next.add(name);
    }

    let ordered = [...next];
    if (ordered.length > DigitalWorkerStateService.MAX_KNOWN_DISPLAY_NAMES) {
      ordered = ordered.slice(-DigitalWorkerStateService.MAX_KNOWN_DISPLAY_NAMES);
    }
    const trimmed = new Set(ordered);
    this.knownDisplayNames$.next(trimmed);
    this.saveKnownNamesToStorage(trimmed);
  }

  /** 临时标志：抑制 remove 后的订阅回调重新 summon */
  suppressResync = false;

  /** 移除一个已召唤的数字员工 */
  remove(workerId: number): void {
    const next = this.workers$.value.filter((w) => w.id !== workerId);
    if (next.length !== this.workers$.value.length) {
      this.workers$.next(next);
    }
  }

  /** 通过 displayName 移除（输入框删除 @Tag 时使用） */
  removeByDisplayName(displayName: string): void {
    const next = this.workers$.value.filter((w) => w.displayName !== displayName);
    if (next.length !== this.workers$.value.length) {
      this.workers$.next(next);
    }
  }

  /** 通过 displayName 查找 worker */
  findByDisplayName(displayName: string): SummonedWorker | undefined {
    return this.workers$.value.find((w) => w.displayName === displayName);
  }

  /** 清空所有已召唤。dismissed=true，避免随后从残留文本回扫 summon 时再次弹出建议浮层 */
  clear(): void {
    this.promptHintDismissed$.next(true);
    if (this.workers$.value.length > 0) {
      this.workers$.next([]);
    }
  }

  /** 批量设置（用于从输入框解析结果同步） */
  syncFromDisplayNames(displayNames: string[]): void {
    const nameSet = new Set(displayNames);
    const current = this.workers$.value;
    // 移除不在 nameSet 中的
    const filtered = current.filter((w) => nameSet.has(w.displayName));
    if (filtered.length !== current.length) {
      this.workers$.next(filtered);
    }
  }

  /** 从 localStorage 加载已知 worker 白名单（初始化用；失败静默返回空集；超出上限取最新 100） */
  private loadKnownNamesFromStorage(): Set<string> {
    try {
      const raw = typeof localStorage !== 'undefined' ? localStorage.getItem(DigitalWorkerStateService.KNOWN_NAMES_STORAGE_KEY) : null;
      if (!raw) return new Set();
      const arr = JSON.parse(raw);
      if (Array.isArray(arr)) {
        const names = arr.filter((v): v is string => typeof v === 'string' && !!v);
        return new Set(names.slice(-DigitalWorkerStateService.MAX_KNOWN_DISPLAY_NAMES));
      }
    } catch {
      // JSON 损坏或 localStorage 不可用（SSR/隐私模式），忽略
    }
    return new Set();
  }

  /** 持久化已知 worker 白名单到 localStorage */
  private saveKnownNamesToStorage(names: Set<string>): void {
    try {
      if (typeof localStorage === 'undefined') return;
      localStorage.setItem(DigitalWorkerStateService.KNOWN_NAMES_STORAGE_KEY, JSON.stringify([...names]));
    } catch {
      // 存储超限/隐私模式，忽略
    }
  }
}
