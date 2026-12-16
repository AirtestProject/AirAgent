import { ChangeDetectionStrategy, ChangeDetectorRef, Component, Input, inject } from '@angular/core';
import { NzMessageService } from 'ng-zorro-antd/message';
import { AgentWsStreamService } from '../../../../services/chat/agent-ws-stream.service';
import { SessionStreamStore } from '../../../store/session-stream.store';
import { toSessionKey } from '../../../store/session-stream.types';
import { WorkflowCheckpointItem } from '@domain/workflow';

@Component({
  selector: 'app-workflow-checkpoint-card',
  templateUrl: './workflow-checkpoint-card.component.html',
  styleUrls: ['./workflow-checkpoint-card.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class WorkflowCheckpointCardComponent {
  @Input() item!: WorkflowCheckpointItem;
  @Input() sessionId = '';
  @Input() runId = '';
  /**
   * 只读模式（007-embed-conversation-view）：内嵌页只读快照复用时置 true，
   * 隐藏「从此处继续执行」入口，杜绝 onStartExecute → sendContinueFromCheckpoint
   * 等服务端副作用（FR-005 / SC-006）。
   */
  @Input() readonly = false;

  /** 是否展开续跑输入区 */
  inputExpanded = false;
  /** 续跑可选追加输入（可空） */
  continueInput = '';

  private readonly wsStreamService = inject(AgentWsStreamService);
  private readonly sessionStreamStore = inject(SessionStreamStore);
  private readonly message = inject(NzMessageService);
  private readonly cdr = inject(ChangeDetectorRef);

  get formattedCreatedAt(): string {
    if (!this.item?.createdAt) return '';
    return new Date(this.item.createdAt * 1000).toLocaleString('zh-CN', { hour12: false });
  }

  /** 状态展示文案；空/未知时不渲染 badge */
  get statusLabel(): string {
    const raw = (this.item?.status ?? '').trim();
    if (!raw) return '';
    return raw.toUpperCase();
  }

  /** badge 色调：running / success / warning / neutral */
  get statusTone(): 'running' | 'success' | 'warning' | 'neutral' {
    const status = this.statusLabel.toLowerCase();
    if (!status) return 'neutral';
    if (/(run|progress|active|pending)/.test(status)) return 'running';
    if (/(complete|success|done|ok)/.test(status)) return 'success';
    if (/(fail|error|cancel|abort)/.test(status)) return 'warning';
    return 'neutral';
  }

  /** 展开续跑输入区 */
  onContinue(): void {
    this.inputExpanded = true;
    this.cdr.markForCheck();
  }

  /** 提交 continue-from-checkpoint */
  onStartExecute(): void {
    const sessionId = (this.sessionId || '').trim();
    const runId = (this.runId || '').trim();
    if (!sessionId || !runId) {
      this.message.warning('缺少会话信息，无法从此处继续执行');
      return;
    }

    if (this.hasRunningConversation(sessionId)) {
      // 有正在执行的任务：仅提示，不清空用户输入
      this.message.warning('当前有正在执行的任务，请稍后再试');
      return;
    }

    this.wsStreamService.sendContinueFromCheckpoint({
      sessionId,
      runId,
      continueFrom: this.item?.continueFrom ?? 0,
      input: this.continueInput ?? '',
    });

    // 发送成功后清空并收起输入区
    this.continueInput = '';
    this.inputExpanded = false;
    this.cdr.markForCheck();
  }

  /** 当前 session 是否已有进行中的对话（inflight 或历史重连中的 running run） */
  private hasRunningConversation(sessionId: string): boolean {
    const key = toSessionKey(sessionId);
    const inflight = this.sessionStreamStore.inflightBySession()[key] ?? [];
    const historyRunningRunId = this.sessionStreamStore.historyRunningRunIdBySession()[key];
    return inflight.length > 0 || !!historyRunningRunId;
  }
}
