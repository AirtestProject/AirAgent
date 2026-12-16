import { ChangeDetectionStrategy, ChangeDetectorRef, Component, EventEmitter, Input, OnChanges, OnDestroy, OnInit, Output, SimpleChanges } from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzMessageService } from 'ng-zorro-antd/message';
import { NzModalService } from 'ng-zorro-antd/modal';
import { AgentWsStreamService } from '../../../../services/chat/agent-ws-stream.service';
import { TaskDashboardWsService } from '../../../../services/task-dashboard/task-dashboard-ws.service';
import { CreateImGroupModalComponent } from '../../../../modules/shared/components/create-im-group-modal/create-im-group-modal.component';
import { canOpenImClient, getImProductName, openImClient } from '@config/app.config.helpers';
import { StepRequirement, TaskSession, UserConfirmationRequest, UserFeedbackSchema, UserInputField, UserOutputReviewRequest } from '@domain/task-dashboard';

/** 面板当前呈现的交互形态 */
type HitlPanelKind = 'input' | 'feedback' | 'confirmation' | 'output_review' | 'external' | 'none';

/**
 * HITL（Human-in-the-loop）交互面板。
 *
 * 仅在 task card 的 review 状态下渲染，两种形态互斥：
 * - 填空（userInputSchema）：每个字段渲染一个输入控件
 * - 选择（userFeedbackSchema）：单选 → radio，多选 → checkbox
 *
 * 提交后：
 * - 立即禁用表单 & 展示 loading
 * - 成功路径：后端推送 SessionUpdated → 父组件把卡片移出 review 组，
 *   组件随之销毁，无需手动复位 submitting
 * - 失败路径：后端推送 HitlResumeError → 仅本实例（submitting=true &
 *   sessionId 匹配）复位并展示友好错误，其他客户端无感知
 */
@Component({
  selector: 'app-task-hitl-panel',
  templateUrl: './task-hitl-panel.component.html',
  styleUrls: ['./task-hitl-panel.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TaskHitlPanelComponent implements OnInit, OnChanges, OnDestroy {
  @Input() session!: TaskSession;
  /** ImGroup 已确定（创建成功或检测到已有群），通知父组件更新 session 列表 */
  @Output() imGroupResolved = new EventEmitter<{ sessionId: string; imGroup: { imGroupId: string; groupName: string; status: string } }>();

  /** 当前面板类型（用于模板分支） */
  kind: HitlPanelKind = 'none';
  readonly canOpenIm = canOpenImClient();
  readonly imName = getImProductName();

  /** 填空题字段副本（ngModel 绑定） */
  inputFields: UserInputField[] = [];

  /** 选择题 schema 副本 */
  feedbackSchemas: UserFeedbackSchema[] = [];

  /** 二次确认列表副本 */
  confirmationRequests: UserConfirmationRequest[] = [];

  /** 输出审核列表副本 */
  outputReviewRequests: UserOutputReviewRequest[] = [];

  /** 单选答案：schemaIndex → 选中的 label */
  singleSelections: Record<number, string> = {};

  /** 多选答案：schemaIndex → 选中 label 集合 */
  multiSelections: Record<number, Set<string>> = {};

  /** 选择题"其他"自由输入：schemaIndex → 用户输入值（仅 allowFreeText 时启用） */
  otherFreeTexts: Record<number, string> = {};

  /** "其他"选项哨兵值，提交时替换为用户实际输入 */
  readonly OTHER_VALUE = '__other__';

  /** 提交中（锁定表单） */
  submitting = false;

  /** 客户端校验错误提示 */
  errorMessage: string | null = null;

  /**
   * 上一次同步的轮次标识。
   * 用来判断 @Input() session 的变化是否意味着新的 HITL 轮次：
   * - 同一轮次内后端可能多次推送 SessionUpdated（agents/running_agents 增量），
   *   此时不应抹掉 submitting / errorMessage / 已选项，否则用户体验错乱。
   * - 仅当轮次 key 变化 或 review 数据消失时才重建表单状态。
   *
   * 两种协议下轮次 key 取法：
   * - hitl-resume：hitl_id
   * - continue-workflow：executor_requirements[0].id（后端保证唯一），
   *   兜底 step_id
   */
  private lastSyncedRoundKey: string | null = null;

  private destroy$ = new Subject<void>();

  constructor(
    private agentWsStreamService: AgentWsStreamService,
    private taskWsService: TaskDashboardWsService,
    private message: NzMessageService,
    private modal: NzModalService,
    private cdr: ChangeDetectorRef
  ) {}

  ngOnInit(): void {
    // 订阅 WS 的 HITL 续跑失败广播。
    // 关键点：WS 广播给所有在线 dashboard 实例，但只有「真正按过提交按钮的
    // 那个组件实例」处于 submitting=true 状态 —— 以此 + sessionId 匹配作为
    // 判定条件，保证其他同事的客户端完全无感知。
    this.taskWsService.hitlResumeError$.pipe(takeUntil(this.destroy$)).subscribe((event) => {
      if (!this.submitting) return;
      if (event.sessionId && event.sessionId !== this.session?.sessionId) return;
      // 若事件带了 hitlId，进一步校验，避免同 session 多次提交的错位匹配
      const currentHitlId = this.session?.lastActivity?.review?.hitlId;
      if (event.hitlId && currentHitlId && event.hitlId !== currentHitlId) return;

      this.submitting = false;
      this.errorMessage = this.humanizeError(event.content);
      this.cdr.markForCheck();
    });
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (!changes['session']) return;
    this.syncFromSession();
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  /**
   * 错误文案展示策略
   *
   * 暂直接透传后端原文（例如：
   *   "hitl resume 请求失败: HTTP 404, {\"detail\":\"...not found or expired...\"}"）
   * 因为不同 HTTP 状态、不同 detail 对应的用户语义尚未对齐，
   * 贸然本地化翻译可能误导用户。后续与后端对齐错误分类后再做映射。
   *
   * 空值兜底一个极简提示。
   */
  private humanizeError(raw: string): string {
    const text = (raw ?? '').toString().trim();
    return text || '提交失败';
  }

  /**
   * 解析当前 review 的轮次 key（见 lastSyncedRoundKey 注释）。
   * 仅进行浅层 O(1) 读取，保证每次变更检测成本可控。
   */
  private resolveRoundKey(): string | null {
    const review = this.session?.lastActivity?.review;
    if (!review) return null;
    if (review.hitlId) return `hitl:${review.hitlId}`;
    const firstStep = review.stepRequirements?.[0];
    const firstReq = firstStep?.executor_requirements?.[0];
    const reqId = typeof firstReq?.id === 'string' ? firstReq.id : '';
    if (reqId) return `step:${reqId}`;
    const stepId = typeof firstStep?.step_id === 'string' ? firstStep.step_id : '';
    if (stepId) return `step:${stepId}`;
    return null;
  }

  /** 根据当前 session.lastActivity.review 重建表单状态 */
  private syncFromSession(): void {
    const review = this.session?.lastActivity?.review;
    const inputSchema = review?.userInputSchema;
    const feedbackSchema = review?.userFeedbackSchema;
    const confirmationList = review?.userConfirmationRequests;
    const outputReviewList = review?.userOutputReviewRequests;
    const currentRoundKey = this.resolveRoundKey();

    // 守卫：同一轮次（roundKey 未变 & 仍有 review 数据）直接跳过。
    // 避免提交过程中后端再推 SessionUpdated（状态仍是 review、只是其它字段更新）
    // 导致 submitting 被复位、已填/已选被清空。
    const stillSameRound = currentRoundKey && currentRoundKey === this.lastSyncedRoundKey;
    if (stillSameRound) {
      return;
    }
    this.lastSyncedRoundKey = currentRoundKey;

    this.errorMessage = null;
    this.submitting = false;

    // 外部审核：服务端强制中断，前端仅展示等待提示
    if (review?.externalExecution) {
      this.kind = 'external';
      this.inputFields = [];
      this.feedbackSchemas = [];
      this.confirmationRequests = [];
      this.singleSelections = {};
      this.multiSelections = {};
      this.otherFreeTexts = {};
      return;
    }

    if (Array.isArray(inputSchema) && inputSchema.length > 0) {
      this.kind = 'input';
      this.inputFields = inputSchema.map((f) => ({
        ...f,
        value: f.value ?? '',
      }));
      this.feedbackSchemas = [];
      this.confirmationRequests = [];
      this.singleSelections = {};
      this.multiSelections = {};
      this.otherFreeTexts = {};
      return;
    }

    if (Array.isArray(feedbackSchema) && feedbackSchema.length > 0) {
      this.kind = 'feedback';
      this.feedbackSchemas = feedbackSchema.map((s) => ({
        ...s,
        options: s.options.map((o) => ({ ...o })),
      }));
      this.singleSelections = {};
      this.multiSelections = {};
      this.otherFreeTexts = {};
      feedbackSchema.forEach((s, idx) => {
        this.otherFreeTexts[idx] = '';
        const presetLabels = new Set<string>();
        if (Array.isArray(s.selectedOptions)) {
          s.selectedOptions.forEach((label) => presetLabels.add(label));
        }
        s.options.forEach((opt) => {
          if (opt.selected) presetLabels.add(opt.label);
        });
        if (s.multiSelect) {
          this.multiSelections[idx] = presetLabels;
        } else {
          const first = presetLabels.size > 0 ? Array.from(presetLabels)[0] : '';
          this.singleSelections[idx] = first ?? '';
        }
      });
      this.inputFields = [];
      this.confirmationRequests = [];
      return;
    }

    if (Array.isArray(confirmationList) && confirmationList.length > 0) {
      this.kind = 'confirmation';
      this.confirmationRequests = confirmationList.map((c) => ({
        ...c,
        confirmed: c.confirmed ?? null,
        rejectNote: c.rejectNote ?? '',
      }));
      this.inputFields = [];
      this.feedbackSchemas = [];
      this.outputReviewRequests = [];
      this.singleSelections = {};
      this.multiSelections = {};
      this.otherFreeTexts = {};
      return;
    }

    if (Array.isArray(outputReviewList) && outputReviewList.length > 0) {
      this.kind = 'output_review';
      this.outputReviewRequests = outputReviewList.map((r) => ({
        ...r,
        approved: r.approved ?? null,
      }));
      this.inputFields = [];
      this.feedbackSchemas = [];
      this.confirmationRequests = [];
      this.singleSelections = {};
      this.multiSelections = {};
      this.otherFreeTexts = {};
      return;
    }

    this.kind = 'none';
    this.inputFields = [];
    this.feedbackSchemas = [];
    this.confirmationRequests = [];
    this.outputReviewRequests = [];
    this.singleSelections = {};
    this.multiSelections = {};
  }

  /** 多选切换 */
  toggleMulti(schemaIndex: number, label: string, checked: boolean): void {
    const set = this.multiSelections[schemaIndex] ?? new Set<string>();
    if (checked) {
      set.add(label);
    } else {
      set.delete(label);
    }
    this.multiSelections[schemaIndex] = set;
    this.cdr.markForCheck();
  }

  /** 多选是否命中 */
  isMultiChecked(schemaIndex: number, label: string): boolean {
    return !!this.multiSelections[schemaIndex]?.has(label);
  }

  /** 当前 schema 是否选中了"其他"（单选/多选通用） */
  isOtherSelected(schemaIndex: number): boolean {
    const schema = this.feedbackSchemas[schemaIndex];
    if (!schema) return false;
    return schema.multiSelect
      ? !!this.multiSelections[schemaIndex]?.has(this.OTHER_VALUE)
      : this.singleSelections[schemaIndex] === this.OTHER_VALUE;
  }

  /** 取某 schema 的选中 label 列表，"其他"哨兵替换为用户实际输入 */
  private getSelectedLabels(idx: number, schema: UserFeedbackSchema): string[] {
    let labels: string[];
    if (schema.multiSelect) {
      labels = Array.from(this.multiSelections[idx] ?? new Set<string>());
    } else {
      const single = this.singleSelections[idx];
      labels = single ? [single] : [];
    }
    if (labels.includes(this.OTHER_VALUE)) {
      const freeText = (this.otherFreeTexts[idx] ?? '').trim();
      labels = labels.filter((l) => l !== this.OTHER_VALUE);
      if (freeText) labels.push(freeText);
    }
    return labels;
  }

  /** 打开"创建Im群"弹窗（弹窗内部统一按 Im-group → redmine-ticket → group_user 解析成员） */
  openImGroup(event?: Event): void {
    event?.stopPropagation();
    const sessionId = this.session?.sessionId;
    if (!sessionId) return;
    this.modal.create({
      nzContent: CreateImGroupModalComponent,
      nzData: {
        sessionId,
        onImGroupResolved: (pg: { imGroupId: string; groupName: string; status: string }) => {
          this.session.imGroup = pg;
          this.imGroupResolved.emit({ sessionId, imGroup: pg });
          this.cdr.markForCheck();
        },
      },
      nzTitle: `创建${this.imName}澄清群`,
      nzWidth: 480,
      nzCentered: true,
      nzMaskClosable: false,
      nzClosable: true,
      nzKeyboard: false,
      nzFooter: null,
      nzBodyStyle: { padding: '0' },
      nzClassName: 'create-im-group-modal',
    });
  }

  /** 跳转当前会话关联的需求管理系统工单 */
  openRedmineIssue(event?: Event): void {
    event?.stopPropagation();
    const url = this.session?.redmineUrl?.trim();
    if (!url) return;
    window.open(url, '_blank', 'noopener');
  }

  /** 跳转到已关联的 Im 群 */
  openExistingImGroup(event?: Event): void {
    event?.stopPropagation();
    const pg = this.session?.imGroup;
    if (!pg?.imGroupId) return;
    openImClient(pg.imGroupId);
  }

  /**
   * 整次 HITL 仅有 1 条 confirmation（task 面板 kind 已互斥）。
   * 此时点确认/拒绝直接提交，不再显示底部「提交」按钮。
   */
  get isSingleConfirmOnly(): boolean {
    return this.kind === 'confirmation' && this.confirmationRequests.length === 1;
  }

  /** 设置 confirmation 用户决策 */
  setConfirmed(index: number, value: boolean): void {
    if (this.submitting) return;
    const item = this.confirmationRequests[index];
    if (!item) return;
    // 单题 confirm：点「确认」直接提交；点「拒绝」先展开理由框，再点一次「拒绝」才提交
    if (this.isSingleConfirmOnly) {
      if (value) {
        item.confirmed = true;
        this.cdr.markForCheck();
        this.submit();
        return;
      }
      if (item.confirmed === false) {
        this.cdr.markForCheck();
        this.submit();
        return;
      }
      item.confirmed = false;
      this.cdr.markForCheck();
      return;
    }
    item.confirmed = value;
    this.cdr.markForCheck();
  }

  isConfirmed(index: number): boolean {
    return this.confirmationRequests[index]?.confirmed === true;
  }

  isRejected(index: number): boolean {
    return this.confirmationRequests[index]?.confirmed === false;
  }

  /**
   * 用户是否已经对当前 HITL 卡片做过任何交互。
   *
   * 用于控制底部 footer / 提交按钮的可见性 —— 卡片刚渲染、用户尚未操作时
   * 不展示提交按钮，避免视觉噪音；一旦填入任意字符 / 勾选任意选项 /
   * 做出任何确认决策，立即显示按钮（即便整体还未填完也先显示出来，
   * 通过 canSubmit() 的 disabled 给出"还差几项"的反馈）。
   *
   * 注：不同 kind 的判定策略不同，使用 .some() 短路求值，命中即返回。
   */
  hasInteracted(): boolean {
    if (this.kind === 'input') {
      return this.inputFields.some((f) => (f.value ?? '').trim().length > 0);
    }
    if (this.kind === 'feedback') {
      return this.feedbackSchemas.some((s, idx) => {
        if (s.multiSelect) {
          return (this.multiSelections[idx]?.size ?? 0) > 0;
        }
        return !!this.singleSelections[idx];
      });
    }
    if (this.kind === 'confirmation') {
      return this.confirmationRequests.some((c) => c.confirmed !== null);
    }
    if (this.kind === 'output_review') {
      return this.outputReviewRequests.some((r) => r.approved !== null);
    }
    return false;
  }

  /**
   * footer（错误提示 + 提交按钮）整体可见性。
   * 抽成 getter 以便模板两处复用：footer 自身的 *ngIf 与外层容器的
   * `--no-footer` 修饰类（用于撤销给 absolute footer 预留的底部 padding，
   * 避免按钮隐藏时仍留出 52px 空白）。
   */
  get showFooter(): boolean {
    if (this.kind === 'external') return false;
    // 单条 confirm：点选即提交，未提交前不展示 footer；仅保留提交中/错误态
    if (this.isSingleConfirmOnly) {
      return this.submitting || !!this.errorMessage;
    }
    return this.submitting || !!this.errorMessage || this.hasInteracted();
  }

  /** 提交按钮 disabled 条件（供模板使用） */
  canSubmit(): boolean {
    if (this.submitting) return false;
    if (this.kind === 'input') {
      return this.inputFields.every((f) => (f.value ?? '').trim().length > 0);
    }
    if (this.kind === 'feedback') {
      return this.feedbackSchemas.every((s, idx) => {
        if (s.multiSelect) {
          if ((this.multiSelections[idx]?.size ?? 0) === 0) return false;
          // "其他"被选时自由输入不能为空
          if (this.multiSelections[idx]?.has(this.OTHER_VALUE) && !this.otherFreeTexts[idx]?.trim()) {
            return false;
          }
          return true;
        }
        const sel = this.singleSelections[idx];
        if (!sel) return false;
        if (sel === this.OTHER_VALUE && !this.otherFreeTexts[idx]?.trim()) return false;
        return true;
      });
    }
    if (this.kind === 'confirmation') {
      return this.confirmationRequests.every((c) => c.confirmed !== null);
    }
    if (this.kind === 'output_review') {
      return this.outputReviewRequests.every((r) => r.approved !== null);
    }
    return false;
  }

  /** 提交 → 组装 payload → 发送 WS */
  submit(): void {
    if (this.submitting) return;
    const review = this.session?.lastActivity?.review;
    const hitlId = review?.hitlId;
    const runId = review?.runId;
    const stepRequirements = review?.stepRequirements;
    const sessionId = this.session?.sessionId;

    if (!sessionId) {
      this.errorMessage = '缺少 session_id，无法提交，请刷新后再试';
      this.cdr.markForCheck();
      return;
    }

    // 协议判定：优先走 hitl-resume；否则走 continue-workflow
    const canHitlResume = !!hitlId;
    const canContinueWorkflow = !canHitlResume && !!runId && Array.isArray(stepRequirements) && stepRequirements.length > 0;

    if (!canHitlResume && !canContinueWorkflow) {
      this.errorMessage = '缺少 hitl_id / run_id，无法提交，请刷新后再试';
      this.cdr.markForCheck();
      return;
    }

    if (this.kind === 'input') {
      const missing = this.inputFields.filter((f) => !(f.value ?? '').trim());
      if (missing.length > 0) {
        this.errorMessage = `请完整填写：${missing.map((f) => f.description || f.name).join('、')}`;
        this.cdr.markForCheck();
        return;
      }

      this.errorMessage = null;
      this.submitting = true;
      this.cdr.markForCheck();

      if (canHitlResume) {
        this.agentWsStreamService.sendHitlResume({
          sessionId,
          hitlId: hitlId!,
          userInputs: this.inputFields.map((f) => ({
            name: f.name,
            field_type: f.fieldType,
            description: f.description,
            value: (f.value ?? '').trim(),
          })),
          userSelections: null,
        });
        return;
      }

      // continue-workflow：原样回传 step_requirements，内部按用户输入回写 value
      const patched = this.buildPatchedStepRequirements(stepRequirements!);
      this.agentWsStreamService.sendContinueWorkflow({
        sessionId,
        runId: runId!,
        stepRequirements: patched,
      });
      return;
    }

    if (this.kind === 'feedback') {
      const userSelections = this.feedbackSchemas.map((schema, idx) => {
        const selectedLabels = this.getSelectedLabels(idx, schema);

        const selectedSet = new Set(selectedLabels);
        return {
          question: schema.question,
          header: schema.header,
          multi_select: schema.multiSelect,
          selected_options: selectedLabels,
          options: schema.options.map((o) => ({
            label: o.label,
            description: o.description,
            selected: selectedSet.has(o.label),
          })),
        };
      });

      const emptySchemaIdx = userSelections.findIndex((s) => s.selected_options.length === 0);
      if (emptySchemaIdx >= 0) {
        this.errorMessage = `请选择：${this.feedbackSchemas[emptySchemaIdx].question || this.feedbackSchemas[emptySchemaIdx].header}`;
        this.cdr.markForCheck();
        return;
      }

      // "其他"被选但未填写内容
      const otherEmptyIdx = this.feedbackSchemas.findIndex((s, idx) => {
        const otherSelected = s.multiSelect
          ? !!this.multiSelections[idx]?.has(this.OTHER_VALUE)
          : this.singleSelections[idx] === this.OTHER_VALUE;
        return otherSelected && !this.otherFreeTexts[idx]?.trim();
      });
      if (otherEmptyIdx >= 0) {
        this.errorMessage = `请填写"其他"内容：${this.feedbackSchemas[otherEmptyIdx].question || this.feedbackSchemas[otherEmptyIdx].header}`;
        this.cdr.markForCheck();
        return;
      }

      this.errorMessage = null;
      this.submitting = true;
      this.cdr.markForCheck();

      if (canHitlResume) {
        this.agentWsStreamService.sendHitlResume({
          sessionId,
          hitlId: hitlId!,
          userInputs: null,
          userSelections,
        });
        return;
      }

      // continue-workflow：原样回传 step_requirements，内部按用户选择回写 selected_options
      const patched = this.buildPatchedStepRequirements(stepRequirements!);
      this.agentWsStreamService.sendContinueWorkflow({
        sessionId,
        runId: runId!,
        stepRequirements: patched,
      });
      return;
    }

    if (this.kind === 'confirmation') {
      const missingIdx = this.confirmationRequests.findIndex((c) => c.confirmed === null);
      if (missingIdx >= 0) {
        const item = this.confirmationRequests[missingIdx];
        this.errorMessage = `请确认或拒绝：${item.toolName || '工具调用'}`;
        this.cdr.markForCheck();
        return;
      }

      this.errorMessage = null;
      this.submitting = true;
      this.cdr.markForCheck();

      const confirmations = this.confirmationRequests.map((c) => {
        if (c.confirmed === true) {
          return { id: c.id, confirmed: true, note: null as string | null };
        }
        const note = (c.rejectNote ?? '').trim();
        return { id: c.id, confirmed: false, note: note.length > 0 ? note : null };
      });

      if (canHitlResume) {
        this.agentWsStreamService.sendHitlResume({
          sessionId,
          hitlId: hitlId!,
          userInputs: null,
          userSelections: null,
          confirmations,
        });
        return;
      }

      const patched = this.buildPatchedStepRequirements(stepRequirements!);
      this.agentWsStreamService.sendContinueWorkflow({
        sessionId,
        runId: runId!,
        stepRequirements: patched,
      });
      return;
    }

    if (this.kind === 'output_review') {
      const missing = this.outputReviewRequests.findIndex((r) => r.approved === null);
      if (missing >= 0) {
        this.errorMessage = `请批准或拒绝：${this.outputReviewRequests[missing].message || '审核项'}`;
        this.cdr.markForCheck();
        return;
      }

      this.errorMessage = null;
      this.submitting = true;
      this.cdr.markForCheck();

      const outputReviews = this.outputReviewRequests.map((r) => ({
        id: r.id,
        approved: r.approved === true,
      }));

      if (canHitlResume) {
        this.agentWsStreamService.sendHitlResume({
          sessionId,
          hitlId: hitlId!,
          userInputs: null,
          userSelections: null,
          confirmations: null,
          output_reviews: outputReviews,
        });
        return;
      }

      const patched = this.buildPatchedStepRequirements(stepRequirements!);
      this.agentWsStreamService.sendContinueWorkflow({
        sessionId,
        runId: runId!,
        stepRequirements: patched,
      });
      return;
    }

    this.message.warning('当前没有可提交的人工反馈');
  }

  /**
   * 深拷贝后端原始 step_requirements，并把用户答案回写到当前待交互的
   * executor_requirement 下：
   * - tool_execution.answered = true
   * - tool_execution.user_feedback_schema[].selected_options = [用户选中 label]
   * - tool_execution.user_input_schema[].value = 用户输入值
   * - executor_requirement 外层 user_feedback_schema / user_input_schema 镜像
   *
   * 匹配策略：每个 step 内 executor_requirements 可能堆积多轮历史，从后往前
   * 找到第一个 "tool_execution.answered !== true && 带可交互 schema" 的项作为
   * 回写目标，前面已答（answered === true）的项原样保留 selected_options /
   * value（上一轮答案）；按当前面板 kind 只回写一种 schema，避免空值覆盖。
   */
  private buildPatchedStepRequirements(source: StepRequirement[]): Record<string, unknown>[] {
    const cloned = JSON.parse(JSON.stringify(source)) as StepRequirement[];

    // 选择题答案：schemaIndex → label[]（"其他"哨兵已替换为用户输入）
    const feedbackAnswers: string[][] = this.feedbackSchemas.map((schema, idx) =>
      this.getSelectedLabels(idx, schema)
    );

    // 填空题答案：fieldName → value
    const inputAnswers = new Map<string, string>();
    this.inputFields.forEach((f) => {
      inputAnswers.set(f.name, (f.value ?? '').trim());
    });

    // 二次确认答案：按 id 索引到用户决策
    const confirmAnswers = new Map<string, { confirmed: boolean; note: string | null }>();
    this.confirmationRequests.forEach((c) => {
      if (c.confirmed === null) return;
      const note = (c.rejectNote ?? '').trim();
      confirmAnswers.set(c.id, {
        confirmed: c.confirmed,
        note: c.confirmed ? null : note.length > 0 ? note : null,
      });
    });

    // 多 requirement 场景下，前面的项是已答历史轮次（answered === true，
    // selected_options / value 是上一轮答案），必须原样保留；只有最后一个
    // 未答的 requirement 才是当前要回写的目标。每个 step 内从后往前找到
    // 第一个 "answered !== true && 带可交互内容" 的 requirement 就回写并 break。
    for (const step of cloned) {
      const reqs = Array.isArray(step.executor_requirements) ? step.executor_requirements : [];
      for (let i = reqs.length - 1; i >= 0; i--) {
        const req = reqs[i];
        if (!req) continue;
        const toolExec = req.tool_execution;
        if (toolExec?.answered === true) continue;

        const fbSchemas = Array.isArray(toolExec?.user_feedback_schema) ? toolExec!.user_feedback_schema as Record<string, unknown>[] : null;
        const inputSchemas = Array.isArray(toolExec?.user_input_schema) ? toolExec!.user_input_schema as Record<string, unknown>[] : null;
        const confirmList = Array.isArray(req.confirmation_requests) ? req.confirmation_requests as Record<string, unknown>[] : null;
        const requiresConfirm = toolExec?.['requires_confirmation'] === true || toolExec?.['requiresConfirmation'] === true;
        const hasInteractive = (fbSchemas && fbSchemas.length > 0)
          || (inputSchemas && inputSchemas.length > 0)
          || (confirmList && confirmList.length > 0)
          || requiresConfirm;
        if (!hasInteractive) continue;

        const outerFb = Array.isArray(req.user_feedback_schema) ? req.user_feedback_schema : null;
        const outerInput = Array.isArray(req.user_input_schema) ? req.user_input_schema : null;

        if (this.kind === 'feedback' && fbSchemas && fbSchemas.length > 0 && toolExec) {
          fbSchemas.forEach((schema, idx) => {
            const answer = feedbackAnswers[idx] ?? [];
            this.applyFeedbackAnswer(schema as Record<string, unknown>, answer);
            const mirror = outerFb?.[idx] as Record<string, unknown> | undefined;
            if (mirror) this.applyFeedbackAnswer(mirror, answer);
          });
          toolExec.answered = true;
        }

        if (this.kind === 'input' && inputSchemas && inputSchemas.length > 0 && toolExec) {
          inputSchemas.forEach((schema, idx) => {
            const rec = schema as Record<string, unknown>;
            const fieldName = String(rec.name ?? '');
            const value = inputAnswers.get(fieldName) ?? '';
            rec.value = value;
            const mirror = outerInput?.[idx] as Record<string, unknown> | undefined;
            if (mirror) mirror.value = value;
          });
          toolExec.answered = true;
        }

        if (this.kind === 'confirmation' && (requiresConfirm || (confirmList && confirmList.length > 0))) {
          const teConfirm = toolExec
            ? (Array.isArray(toolExec['confirmation_requests']) ? toolExec['confirmation_requests'] as Record<string, unknown>[] : null)
            : null;
          const written: Record<string, unknown>[] = [];
          const sourceList = confirmList && confirmList.length > 0
            ? confirmList
            : this.confirmationRequests.map((c) => ({ id: c.id } as Record<string, unknown>));
          sourceList.forEach((c, idx) => {
            const id = String(c['id'] ?? this.confirmationRequests[idx]?.id ?? '');
            const ans = confirmAnswers.get(id);
            if (!ans) return;
            c['confirmed'] = ans.confirmed;
            c['note'] = ans.note;
            const mirror = teConfirm?.[idx];
            if (mirror) {
              mirror['confirmed'] = ans.confirmed;
              mirror['note'] = ans.note;
            }
            written.push({ id, confirmed: ans.confirmed, note: ans.note });
          });
          if (toolExec) {
            toolExec.answered = true;
            if (!teConfirm) {
              toolExec['confirmation_requests'] = written;
            }
          }
        }

        // 每个 step 内只回写一个目标 requirement，前面的已答历史项保持原样
        break;
      }
    }

    return cloned as Record<string, unknown>[];
  }

  /**
   * 把一组用户选中 label 写入到一个 user_feedback_schema 对象上：
   * 1. selected_options = 选中 label 数组
   * 2. options[].selected = 命中即 true，未命中显式置 false（保证一致性）
   *
   * 仅作用于"当前待交互"轮次的 schema；已答历史轮次由调用方提前过滤跳过。
   */
  private applyFeedbackAnswer(schema: Record<string, unknown>, answer: string[]): void {
    schema.selected_options = answer;
    const options = schema.options;
    if (!Array.isArray(options)) return;
    const selectedSet = new Set(answer);
    options.forEach((opt) => {
      const rec = opt as Record<string, unknown>;
      rec.selected = selectedSet.has(String(rec.label ?? ''));
    });
  }

  /** trackBy */
  trackByFieldName(_: number, field: UserInputField): string {
    return field.name;
  }

  trackBySchemaIndex(index: number): number {
    return index;
  }

  trackByOptionLabel(_: number, opt: { label: string }): string {
    return opt.label;
  }

  trackByConfirmId(_: number, item: UserConfirmationRequest): string {
    return item.id;
  }

  trackByReviewId(_: number, item: UserOutputReviewRequest): string {
    return item.id;
  }

  setOutputReviewApproved(item: UserOutputReviewRequest, value: boolean): void {
    if (this.submitting) return;
    item.approved = value;
    this.cdr.markForCheck();
  }

  formatToolArgs(toolArgs: unknown): string | null {
    if (toolArgs == null) return null;
    try {
      return JSON.stringify(toolArgs, null, 2);
    } catch {
      return null;
    }
  }
}
