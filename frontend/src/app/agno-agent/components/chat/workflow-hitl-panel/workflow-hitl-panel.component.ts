import { ChangeDetectionStrategy, ChangeDetectorRef, Component, Input, OnChanges, OnDestroy, SimpleChanges } from '@angular/core';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';
import { NzModalService } from 'ng-zorro-antd/modal';
import { AgentWsStreamService } from '../../../../services/chat/agent-ws-stream.service';
import { AgentChatStateService } from '../../../../services/chat/agent-chat-state.service';
import { CreateImGroupModalComponent } from '../../../../modules/shared/components/create-im-group-modal/create-im-group-modal.component';
import { canOpenImClient, getImProductName, openImClient } from '@config/app.config.helpers';
import { WorkflowHitlConfirmation, WorkflowHitlItem, WorkflowHitlOutputReview, WorkflowHitlRequirement } from '@domain/workflow';

/** 单个 confirmation 在面板中的本地状态 */
interface ConfirmationLocalState {
  /** null=未选, true=确认, false=拒绝 */
  confirmed: boolean | null;
  /** 拒绝时填写的理由 */
  rejectNote: string;
}

@Component({
  selector: 'app-workflow-hitl-panel',
  templateUrl: './workflow-hitl-panel.component.html',
  styleUrls: ['./workflow-hitl-panel.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class WorkflowHitlPanelComponent implements OnChanges, OnDestroy {
  @Input() hitlItem!: WorkflowHitlItem;
  /** 所属 workflow 已终态（completed/error/cancelled）时只读，不可再编辑提交 */
  @Input() workflowEnded = false;

  private destroy$ = new Subject<void>();
  /** 当前 session 的 ImGroup（chatState 变更时自动更新 + 触发 CD） */
  imGroup: { imGroupId: string; groupName: string; status: string } | null = null;
  redmineUrl = '';
  redmineTooltip = '跳转Redmine';
  readonly canOpenIm = canOpenImClient();
  readonly imName = getImProductName();

  /**
   * 选择题状态：复合 key "reqIdx-schemaIdx" → 单选值或多选集合
   */
  singleSelections: Record<string, string> = {};
  multiSelections: Record<string, Set<string>> = {};

  /**
   * 填空题状态：复合 key "reqIdx-inputIdx" → 用户输入值
   */
  inputValues: Record<string, string> = {};

  /**
   * 选择题"其他"自由输入状态：复合 key "reqIdx-schemaIdx" → 用户输入值
   * 仅当 schema.allowFreeText=true 且选中"其他"选项时启用
   */
  otherFreeTexts: Record<string, string> = {};

  /** "其他"选项的哨兵值，提交时替换为用户实际输入 */
  readonly OTHER_VALUE = '__other__';

  /**
   * 二次确认状态：复合 key "reqIdx-confirmIdx" → { confirmed, rejectNote }
   */
  confirmationStates: Record<string, ConfirmationLocalState> = {};

  /**
   * 输出审核状态：复合 key "reqIdx-reviewIdx" → approved (null=未选)
   */
  outputReviewStates: Record<string, boolean | null> = {};

  submitting = false;
  errorMessage: string | null = null;

  private lastHitlId: string | null = null;

  constructor(
    private wsStreamService: AgentWsStreamService,
    private modal: NzModalService,
    private cdr: ChangeDetectorRef,
    private chatState: AgentChatStateService
  ) {
    this.chatState.state$.pipe(takeUntil(this.destroy$)).subscribe((s) => {
      this.imGroup = s.imGroup ?? null;
      this.redmineUrl = (s.redmineUrl || '').trim();
      const issueId = (s.redmineIssueId || '').trim();
      this.redmineTooltip = issueId ? `跳转Redmine #${issueId}` : '跳转Redmine';
      this.cdr.markForCheck();
    });
  }

  ngOnChanges(changes: SimpleChanges): void {
    if (!changes['hitlItem']) return;
    const item = this.hitlItem;
    if (!item) return;

    // 同一条目状态更新（如 markHitlSubmitted / Resumed）：清除本地 submitting，避免「正在提交」常驻
    if (item.id === this.lastHitlId) {
      if (item.state.submitted && this.submitting) {
        this.submitting = false;
        this.errorMessage = null;
        this.cdr.markForCheck();
      }
      // 同步已回写的填空 / output review / confirmation 答案（Resumed 到达时 id 不变）
      if (item.state.submitted) {
        item.state.requirements.forEach((req, reqIdx) => {
          req.inputSchemas.forEach((inp, inputIdx) => {
            if (inp.value != null && inp.value !== '') {
              this.inputValues[this.inputKey(reqIdx, inputIdx)] = inp.value;
            }
          });
          (req.outputReviewRequests ?? []).forEach((r, rIdx) => {
            if (r.approved !== null && r.approved !== undefined) {
              this.outputReviewStates[`${reqIdx}-${rIdx}`] = r.approved;
            }
          });
          (req.confirmationRequests ?? []).forEach((c, cIdx) => {
            if (c.confirmed !== null && c.confirmed !== undefined) {
              const key = `${reqIdx}-${cIdx}`;
              this.confirmationStates[key] = {
                confirmed: c.confirmed,
                rejectNote: c.rejectNote ?? this.confirmationStates[key]?.rejectNote ?? '',
              };
            }
          });
        });
        this.cdr.markForCheck();
      }
      return;
    }

    this.lastHitlId = item.id;
    this.submitting = false;
    this.errorMessage = null;
    this.singleSelections = {};
    this.multiSelections = {};
    this.inputValues = {};
    this.otherFreeTexts = {};
    this.confirmationStates = {};
    this.outputReviewStates = {};

    item.state.requirements.forEach((req, reqIdx) => {
      // 预设选择题已选项
      req.feedbackSchemas.forEach((schema, schemaIdx) => {
        const key = `${reqIdx}-${schemaIdx}`;
        this.otherFreeTexts[key] = '';
        const presetLabels = new Set<string>();
        if (Array.isArray(schema.selectedOptions)) {
          schema.selectedOptions.forEach((label) => presetLabels.add(label));
        }
        schema.options.forEach((opt) => {
          if (opt.selected) presetLabels.add(opt.label);
        });
        if (schema.multiSelect) {
          this.multiSelections[key] = presetLabels;
        } else {
          this.singleSelections[key] = presetLabels.size > 0 ? Array.from(presetLabels)[0] ?? '' : '';
        }
      });

      // 预设填空题已有值
      req.inputSchemas.forEach((inp, inputIdx) => {
        const key = `${reqIdx}-${inputIdx}`;
        this.inputValues[key] = inp.value ?? '';
      });

      // 预设二次确认状态（来自后端已有数据，通常初始为 null）
      (req.confirmationRequests ?? []).forEach((c, cIdx) => {
        const key = `${reqIdx}-${cIdx}`;
        this.confirmationStates[key] = {
          confirmed: c.confirmed,
          rejectNote: c.rejectNote ?? '',
        };
      });

      // 预设输出审核状态
      (req.outputReviewRequests ?? []).forEach((r, rIdx) => {
        const key = `${reqIdx}-${rIdx}`;
        this.outputReviewStates[key] = r.approved;
      });
    });
  }

  ngOnDestroy(): void {
    this.destroy$.next();
    this.destroy$.complete();
  }

  toggleMulti(key: string, label: string, checked: boolean): void {
    if (this.isInteractionLocked) return;
    const set = this.multiSelections[key] ?? new Set<string>();
    if (checked) {
      set.add(label);
    } else {
      set.delete(label);
    }
    this.multiSelections[key] = set;
    this.cdr.markForCheck();
  }

  isMultiChecked(key: string, label: string): boolean {
    return !!this.multiSelections[key]?.has(label);
  }

  /** 当前 schema 是否选中了"其他"（单选/多选通用） */
  isOtherSelected(reqIdx: number, schemaIdx: number): boolean {
    const key = `${reqIdx}-${schemaIdx}`;
    const schema = this.hitlItem?.state?.requirements?.[reqIdx]?.feedbackSchemas?.[schemaIdx];
    if (!schema) return false;
    return schema.multiSelect
      ? !!this.multiSelections[key]?.has(this.OTHER_VALUE)
      : this.singleSelections[key] === this.OTHER_VALUE;
  }

  /** 是否包含填空题 */
  get hasInputType(): boolean {
    return this.hitlItem?.state?.requirements?.some((r) => r.inputSchemas.length > 0) ?? false;
  }

  /** 是否包含二次确认 */
  get hasConfirmationType(): boolean {
    return this.hitlItem?.state?.requirements?.some((r) => (r.confirmationRequests?.length ?? 0) > 0) ?? false;
  }

  /** 是否包含输出审核 */
  get hasOutputReviewType(): boolean {
    return this.hitlItem?.state?.requirements?.some((r) => (r.outputReviewRequests?.length ?? 0) > 0) ?? false;
  }

  /**
   * 整次 HITL 仅有 1 条 confirmation，且无选择题/填空/输出审核。
   * 此时点确认/拒绝直接提交，不再显示底部「提交」按钮。
   */
  get isSingleConfirmOnly(): boolean {
    const reqs = this.hitlItem?.state?.requirements;
    if (!reqs?.length) return false;
    let confirmCount = 0;
    for (const req of reqs) {
      if (req.feedbackSchemas.length > 0) return false;
      if (req.inputSchemas.length > 0) return false;
      if ((req.outputReviewRequests?.length ?? 0) > 0) return false;
      confirmCount += req.confirmationRequests?.length ?? 0;
    }
    return confirmCount === 1;
  }

  /** 打开"创建Im群"弹窗（弹窗内部统一按 Im-group → redmine-ticket → group_user 解析成员） */
  openImGroup(event?: Event): void {
    event?.stopPropagation();
    const sessionId = this.hitlItem?.state?.sessionId;
    if (!sessionId) return;
    this.modal.create({
      nzContent: CreateImGroupModalComponent,
      nzData: {
        sessionId,
        onImGroupResolved: (pg: { imGroupId: string; groupName: string; status: string }) => {
          this.chatState.update({ imGroup: pg });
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
    const url = this.redmineUrl;
    if (!url) return;
    window.open(url, '_blank', 'noopener');
  }

  /** 跳转到已关联的 Im 群 */
  openExistingImGroup(event?: Event): void {
    event?.stopPropagation();
    const pg = this.imGroup;
    if (!pg?.imGroupId) return;
    openImClient(pg.imGroupId);
  }

  /** 复合 key 生成（模板中使用） */
  schemaKey(reqIdx: number, schemaIdx: number): string {
    return `${reqIdx}-${schemaIdx}`;
  }

  inputKey(reqIdx: number, inputIdx: number): string {
    return `${reqIdx}-${inputIdx}`;
  }

  confirmKey(reqIdx: number, confirmIdx: number): string {
    return `${reqIdx}-${confirmIdx}`;
  }

  reviewKey(reqIdx: number, reviewIdx: number): string {
    return `${reqIdx}-${reviewIdx}`;
  }

  setReviewApproved(reqIdx: number, reviewIdx: number, value: boolean): void {
    if (this.isInteractionLocked) return;
    this.outputReviewStates[this.reviewKey(reqIdx, reviewIdx)] = value;
    this.cdr.markForCheck();
  }

  isReviewApproved(reqIdx: number, reviewIdx: number): boolean {
    return this.outputReviewStates[this.reviewKey(reqIdx, reviewIdx)] === true;
  }

  isReviewRejected(reqIdx: number, reviewIdx: number): boolean {
    return this.outputReviewStates[this.reviewKey(reqIdx, reviewIdx)] === false;
  }

  reviewEchoText(reqIdx: number, reviewIdx: number): string {
    const v = this.outputReviewStates[this.reviewKey(reqIdx, reviewIdx)];
    if (v === true) return '已批准';
    if (v === false) return '已拒绝';
    return '未操作';
  }

  /** 将 toolArgs 格式化为可读 JSON 字符串，格式化失败则返回 null */
  formatToolArgs(toolArgs: unknown): string | null {
    if (toolArgs == null) return null;
    try {
      return JSON.stringify(toolArgs, null, 2);
    } catch {
      return null;
    }
  }
  setConfirmed(reqIdx: number, confirmIdx: number, value: boolean): void {
    if (this.isInteractionLocked) return;
    const key = this.confirmKey(reqIdx, confirmIdx);
    const prev = this.confirmationStates[key];
    // 单题 confirm：点「确认」直接提交；点「拒绝」先展开理由框，再点一次「拒绝」才提交
    if (this.isSingleConfirmOnly) {
      if (value) {
        this.confirmationStates[key] = { confirmed: true, rejectNote: prev?.rejectNote ?? '' };
        this.cdr.markForCheck();
        this.submit();
        return;
      }
      if (prev?.confirmed === false) {
        this.cdr.markForCheck();
        this.submit();
        return;
      }
      this.confirmationStates[key] = { confirmed: false, rejectNote: prev?.rejectNote ?? '' };
      this.cdr.markForCheck();
      return;
    }
    this.confirmationStates[key] = {
      confirmed: value,
      rejectNote: prev?.rejectNote ?? '',
    };
    this.cdr.markForCheck();
  }

  /** 更新拒绝理由 */
  updateRejectNote(reqIdx: number, confirmIdx: number, note: string): void {
    if (this.isInteractionLocked) return;
    const key = this.confirmKey(reqIdx, confirmIdx);
    const prev = this.confirmationStates[key];
    if (!prev) return;
    this.confirmationStates[key] = { ...prev, rejectNote: note };
  }

  isConfirmed(reqIdx: number, confirmIdx: number): boolean {
    return this.confirmationStates[this.confirmKey(reqIdx, confirmIdx)]?.confirmed === true;
  }

  isRejected(reqIdx: number, confirmIdx: number): boolean {
    return this.confirmationStates[this.confirmKey(reqIdx, confirmIdx)]?.confirmed === false;
  }

  /** 已提交回显文案 */
  confirmationEchoText(reqIdx: number, confirmIdx: number): string {
    const state = this.confirmationStates[this.confirmKey(reqIdx, confirmIdx)];
    if (!state || state.confirmed === null) return '未操作';
    if (state.confirmed) return '已确认';
    const note = (state.rejectNote ?? '').trim();
    return note ? `已拒绝：${note}` : '已拒绝';
  }

  /** 已提交、所属对话已终态、或提交中：不可再编辑 */
  get isInteractionLocked(): boolean {
    return !!this.hitlItem?.state?.submitted || this.workflowEnded || this.submitting;
  }

  /** 是否允许填写并提交（未提交且对话仍在运行） */
  get canInteract(): boolean {
    return !!this.hitlItem?.state && !this.hitlItem.state.submitted && !this.workflowEnded && !this.submitting;
  }

  get canSubmit(): boolean {
    if (!this.canInteract || !this.hitlItem?.state) return false;
    return this.hitlItem.state.requirements.every((req, reqIdx) => {
      // 选择题校验
      const feedbackOk = req.feedbackSchemas.every((schema, schemaIdx) => {
        const key = `${reqIdx}-${schemaIdx}`;
        if (schema.multiSelect) {
          if ((this.multiSelections[key]?.size ?? 0) === 0) return false;
          // "其他"被选时自由输入不能为空
          if (this.multiSelections[key]?.has(this.OTHER_VALUE) && !this.otherFreeTexts[key]?.trim()) {
            return false;
          }
          return true;
        }
        const sel = this.singleSelections[key];
        if (!sel) return false;
        if (sel === this.OTHER_VALUE && !this.otherFreeTexts[key]?.trim()) return false;
        return true;
      });
      // 填空题校验
      const inputOk = req.inputSchemas.every((_, inputIdx) => {
        const key = `${reqIdx}-${inputIdx}`;
        return !!(this.inputValues[key]?.trim());
      });
      // 二次确认校验
      const confirmOk = (req.confirmationRequests ?? []).every((_, cIdx) => {
        const key = `${reqIdx}-${cIdx}`;
        const state = this.confirmationStates[key];
        return !!state && state.confirmed !== null;
      });
      // 输出审核校验
      const reviewOk = (req.outputReviewRequests ?? []).every((_, rIdx) => {
        const key = `${reqIdx}-${rIdx}`;
        return this.outputReviewStates[key] !== null && this.outputReviewStates[key] !== undefined;
      });
      return feedbackOk && inputOk && confirmOk && reviewOk;
    });
  }

  submit(): void {
    if (!this.canInteract || !this.hitlItem?.state) return;
    const { sessionId, runId, requirements, rawStepRequirements } = this.hitlItem.state;

    // 校验
    for (let reqIdx = 0; reqIdx < requirements.length; reqIdx++) {
      const req = requirements[reqIdx];
      // 选择题
      for (let schemaIdx = 0; schemaIdx < req.feedbackSchemas.length; schemaIdx++) {
        const schema = req.feedbackSchemas[schemaIdx];
        const key = `${reqIdx}-${schemaIdx}`;
        const hasSelection = schema.multiSelect
          ? (this.multiSelections[key]?.size ?? 0) > 0
          : !!this.singleSelections[key];
        if (!hasSelection) {
          this.errorMessage = `请选择：${schema.question || schema.header || '选项'}`;
          this.cdr.markForCheck();
          return;
        }
        // "其他"被选时自由输入不能为空
        const otherSelected = schema.multiSelect
          ? !!this.multiSelections[key]?.has(this.OTHER_VALUE)
          : this.singleSelections[key] === this.OTHER_VALUE;
        if (otherSelected && !this.otherFreeTexts[key]?.trim()) {
          this.errorMessage = `请填写"其他"内容：${schema.question || schema.header || '选项'}`;
          this.cdr.markForCheck();
          return;
        }
      }
      // 填空题
      for (let inputIdx = 0; inputIdx < req.inputSchemas.length; inputIdx++) {
        const inp = req.inputSchemas[inputIdx];
        const key = `${reqIdx}-${inputIdx}`;
        if (!(this.inputValues[key]?.trim())) {
          this.errorMessage = `请填写：${inp.name || inp.description || '输入项'}`;
          this.cdr.markForCheck();
          return;
        }
      }
      // 二次确认
      const confirmList = req.confirmationRequests ?? [];
      for (let cIdx = 0; cIdx < confirmList.length; cIdx++) {
        const c = confirmList[cIdx];
        const key = `${reqIdx}-${cIdx}`;
        const state = this.confirmationStates[key];
        if (!state || state.confirmed === null) {
          this.errorMessage = `请确认或拒绝：${c.toolName || '工具调用'}`;
          this.cdr.markForCheck();
          return;
        }
      }
      // 输出审核校验
      const reviewList = req.outputReviewRequests ?? [];
      for (let rIdx = 0; rIdx < reviewList.length; rIdx++) {
        const r = reviewList[rIdx];
        const key = `${reqIdx}-${rIdx}`;
        const v = this.outputReviewStates[key];
        if (v === null || v === undefined) {
          this.errorMessage = `请确认或拒绝：${r.message || '审核项'}`;
          this.cdr.markForCheck();
          return;
        }
      }
    }

    this.errorMessage = null;
    this.submitting = true;
    this.cdr.markForCheck();

    const { hitlType } = this.hitlItem.state;

    if (hitlType === 'remote') {
      this.submitRemoteHitl();
    } else {
      const stepRequirements = this.buildStepRequirements(requirements, rawStepRequirements);
      this.wsStreamService.sendContinueWorkflow({
        sessionId,
        runId,
        stepRequirements,
      });
    }

    this.wsStreamService.markHitlSubmitted(sessionId, this.hitlItem.id, this.hitlItem.state);
  }

  /** 子 agent HITL 提交：构建 hitl-resume 消息 */
  private submitRemoteHitl(): void {
    const { sessionId, remoteHitlId, requirements } = this.hitlItem.state;
    if (!remoteHitlId) return;

    // 取第一个 requirement（子 agent HITL 只有一个 requirement）
    const req = requirements[0];
    if (!req) return;

    let userSelections: Array<{
      question: string; header: string; multi_select: boolean;
      selected_options: string[]; options: Array<{ label: string; description: string; selected: boolean }>;
    }> | null = null;
    if (req.feedbackSchemas.length > 0) {
      userSelections = req.feedbackSchemas.map((schema, schemaIdx) => {
        const selectedLabels = this.getSelectedLabels(0, schemaIdx, schema);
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
    }

    let userInputs: Array<{ name: string; field_type: string; description: string; value: string }> | null = null;
    if (req.inputSchemas.length > 0) {
      userInputs = req.inputSchemas.map((inp, inputIdx) => ({
        name: inp.name,
        field_type: inp.fieldType,
        description: inp.description,
        value: this.inputValues[`0-${inputIdx}`] ?? '',
      }));
    }

    const confirmList = req.confirmationRequests ?? [];
    const confirmations: Array<{ id: string; confirmed: boolean; note: string | null }> | null = confirmList.length > 0
      ? confirmList.map((c, cIdx) => this.buildConfirmationPayload(c, 0, cIdx))
      : null;

    const reviewList = req.outputReviewRequests ?? [];
    const outputReviews: Array<{ id: string; approved: boolean }> | null = reviewList.length > 0
      ? reviewList.map((r, rIdx) => ({
          id: r.id,
          approved: this.outputReviewStates[`0-${rIdx}`] === true,
        }))
      : null;

    this.wsStreamService.sendHitlResume({
      sessionId,
      hitlId: remoteHitlId,
      userInputs,
      userSelections,
      confirmations,
      output_reviews: outputReviews,
    });
  }

  /** 构造单个 confirmation 的提交 payload */
  private buildConfirmationPayload(
    c: WorkflowHitlConfirmation,
    reqIdx: number,
    cIdx: number
  ): { id: string; confirmed: boolean; note: string | null } {
    const key = this.confirmKey(reqIdx, cIdx);
    const state = this.confirmationStates[key];
    const confirmed = state?.confirmed === true;
    if (confirmed) {
      return { id: c.id, confirmed: true, note: null };
    }
    const trimmed = (state?.rejectNote ?? '').trim();
    return { id: c.id, confirmed: false, note: trimmed.length > 0 ? trimmed : null };
  }

  private getSelectedLabels(reqIdx: number, schemaIdx: number, schema: { multiSelect: boolean }): string[] {
    const key = `${reqIdx}-${schemaIdx}`;
    let labels: string[];
    if (schema.multiSelect) {
      labels = Array.from(this.multiSelections[key] ?? new Set<string>());
    } else {
      labels = this.singleSelections[key] ? [this.singleSelections[key]] : [];
    }
    // "其他"选项：用用户实际输入替换哨兵值，放入 selected_options
    if (labels.includes(this.OTHER_VALUE)) {
      const freeText = (this.otherFreeTexts[key] ?? '').trim();
      labels = labels.filter((l) => l !== this.OTHER_VALUE);
      if (freeText) labels.push(freeText);
    }
    return labels;
  }

  private buildStepRequirements(
    requirements: WorkflowHitlRequirement[],
    rawStepRequirements: unknown[]
  ): unknown[] {
    const result = JSON.parse(JSON.stringify(rawStepRequirements)) as Record<string, unknown>[];
    if (!Array.isArray(result) || result.length === 0) return result;

    const stepReq = result[0] as Record<string, unknown>;
    const execReqs = (stepReq['executor_requirements'] ?? stepReq['executorRequirements']) as Record<string, unknown>[] | undefined;
    if (!Array.isArray(execReqs)) return result;

    requirements.forEach((req, localIdx) => {
      const targetIdx = req.originalIndex;
      if (targetIdx >= execReqs.length) return;
      const execReq = execReqs[targetIdx];
      const toolExec = (execReq['tool_execution'] ?? execReq['toolExecution']) as Record<string, unknown> | undefined;

      // ========== 选择题回填 ==========
      if (req.feedbackSchemas.length > 0) {
        req.feedbackSchemas.forEach((schema, schemaIdx) => {
          const selectedLabels = this.getSelectedLabels(localIdx, schemaIdx, schema);
          const selectedSet = new Set(selectedLabels);

          if (toolExec) {
            toolExec['answered'] = true;
            const teFeedback = (toolExec['user_feedback_schema'] ?? toolExec['userFeedbackSchema']) as Record<string, unknown>[] | undefined;
            if (Array.isArray(teFeedback) && teFeedback[schemaIdx]) {
              const opts = teFeedback[schemaIdx]['options'] as Record<string, unknown>[] | undefined;
              if (Array.isArray(opts)) {
                opts.forEach((o) => { o['selected'] = selectedSet.has(String(o['label'] ?? '')); });
              }
              teFeedback[schemaIdx]['selected_options'] = selectedLabels;
            }
            const toolArgs = (toolExec['tool_args'] ?? toolExec['toolArgs']) as Record<string, unknown> | undefined;
            if (toolArgs) {
              const questions = toolArgs['questions'] as Record<string, unknown>[] | undefined;
              if (Array.isArray(questions) && questions[schemaIdx]) {
                const qOpts = questions[schemaIdx]['options'] as Record<string, unknown>[] | undefined;
                if (Array.isArray(qOpts)) {
                  qOpts.forEach((o) => { o['selected'] = selectedSet.has(String(o['label'] ?? '')); });
                }
              }
            }
          }
          const topFeedback = (execReq['user_feedback_schema'] ?? execReq['userFeedbackSchema']) as Record<string, unknown>[] | undefined;
          if (Array.isArray(topFeedback) && topFeedback[schemaIdx]) {
            const opts = topFeedback[schemaIdx]['options'] as Record<string, unknown>[] | undefined;
            if (Array.isArray(opts)) {
              opts.forEach((o) => { o['selected'] = selectedSet.has(String(o['label'] ?? '')); });
            }
            topFeedback[schemaIdx]['selected_options'] = selectedLabels;
          }
        });
      }

      // ========== 填空题回填 ==========
      if (req.inputSchemas.length > 0) {
        if (toolExec) {
          toolExec['answered'] = true;
          const teInput = (toolExec['user_input_schema'] ?? toolExec['userInputSchema']) as Record<string, unknown>[] | undefined;
          if (Array.isArray(teInput)) {
            req.inputSchemas.forEach((_, inputIdx) => {
              if (teInput[inputIdx]) {
                teInput[inputIdx]['value'] = this.inputValues[`${localIdx}-${inputIdx}`] ?? '';
              }
            });
          }
        }
        const topInput = (execReq['user_input_schema'] ?? execReq['userInputSchema']) as Record<string, unknown>[] | undefined;
        if (Array.isArray(topInput)) {
          req.inputSchemas.forEach((_, inputIdx) => {
            if (topInput[inputIdx]) {
              topInput[inputIdx]['value'] = this.inputValues[`${localIdx}-${inputIdx}`] ?? '';
            }
          });
        }
      }

      // ========== 二次确认回填（顶层 + tool_execution 镜像） ==========
      const confirmList = req.confirmationRequests ?? [];
      if (confirmList.length > 0) {
        if (toolExec) {
          toolExec['answered'] = true;
        }
        const topConfirm = (execReq['confirmation_requests'] ?? execReq['confirmationRequests']) as Record<string, unknown>[] | undefined;
        const teConfirm = toolExec
          ? (toolExec['confirmation_requests'] ?? toolExec['confirmationRequests']) as Record<string, unknown>[] | undefined
          : undefined;

        const written = confirmList.map((c, cIdx) => {
          const payload = this.buildConfirmationPayload(c, localIdx, cIdx);
          if (Array.isArray(topConfirm) && topConfirm[cIdx]) {
            topConfirm[cIdx]['confirmed'] = payload.confirmed;
            topConfirm[cIdx]['note'] = payload.note;
          }
          if (Array.isArray(teConfirm) && teConfirm[cIdx]) {
            teConfirm[cIdx]['confirmed'] = payload.confirmed;
            teConfirm[cIdx]['note'] = payload.note;
          }
          return { id: payload.id, confirmed: payload.confirmed, note: payload.note };
        });
        if (toolExec && !Array.isArray(teConfirm)) {
          toolExec['confirmation_requests'] = written;
        }
      }
    });

    return result;
  }

  trackByLabel(_: number, opt: { label: string }): string {
    return opt.label;
  }

  trackByReqIndex(index: number): number {
    return index;
  }

  trackBySchemaIndex(index: number): number {
    return index;
  }

  trackByInputIndex(index: number): number {
    return index;
  }

  trackByConfirmIndex(index: number): number {
    return index;
  }

  trackByReviewIndex(index: number): number {
    return index;
  }
}
