/**
 * 设备执行计划 - 状态管理（@ngrx/signals）
 *
 * 职责：
 * - 维护 TestAgentExecution 列表（按 testagent_session_id 索引）
 * - 维护每个 execution 的步骤结果（xmind_node_id → StepResult）
 * - 暴露派生 devicePlans（按设备分组，分组 key 即 serialno）+ activeCaseDetail
 *
 * 数据流：
 *   1. WS get-test-agent-executions 返回 TestAgentExecutionList → applyExecutionList
 *   2. WS TestAgentStart 推送                                    → upsertExecutionStart（含 xmind）
 *   3. WS TestAgentStep 推送                                     → applyStepResult
 *   4. WS TestAgentEnd 推送                                      → applyEnd
 *   5. HTTP GET /agent/test-agent-execution/<id> 详情             → setDetail
 */

import { computed } from '@angular/core';
import { patchState, signalStore, withComputed, withMethods, withState } from '@ngrx/signals';
import {
  CaseStatus,
  DeviceTestPlan,
  MindNode,
  StepResult,
  TestAgentStatistics,
  TestCase,
} from '../components/task-dashboard/device-execution-plan-modal/device-execution-plan.types';
import type { RawTestAgentExecution } from '@domain/test-agent';
import {
  applyStepResultsToTree,
  buildStepResult,
  groupByDevice,
  mapExecutionToTestCase,
  mapStatus,
  mapXmindToMindNode,
  pickDeviceKey,
} from '../components/task-dashboard/device-execution-plan-modal/device-execution-plan.mapper';

// ---------------------------------------------------------------------------
// 内部辅助
// ---------------------------------------------------------------------------

interface TestAgentExecutionState {
  /** 当前关联的 ChatSession session_id（=== qa_agent_session_id） */
  sessionId: string | null;
  /** 主存储：testagent_session_id → TestCase（detail 为原始树，不含 stepResult 合并） */
  executions: Record<string, TestCase>;
  /** 步骤结果：[testagentSessionId][xmindNodeId] → StepResult */
  stepResults: Record<string, Record<string, StepResult>>;
  /** 详情视图当前选中的 case id（= testagent_session_id） */
  activeCaseId: string | null;
  /** 列表加载状态 */
  loading: boolean;
  /** 列表加载错误 */
  loadError: string | null;
  /** 单个 case 的详情加载中标志 */
  detailLoadingByCase: Record<string, boolean>;
  /** 单个 case 的详情错误 */
  detailErrorByCase: Record<string, string | null>;
}

const initialState: TestAgentExecutionState = {
  sessionId: null,
  executions: {},
  stepResults: {},
  activeCaseId: null,
  loading: false,
  loadError: null,
  detailLoadingByCase: {},
  detailErrorByCase: {},
};

function updateRecord<T>(record: Record<string, T>, key: string, value: T): Record<string, T> {
  return { ...record, [key]: value };
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

export const TestAgentExecutionStore = signalStore(
  { providedIn: 'root' },
  withState(initialState),
  withComputed((store) => ({
    /** 按设备分组的执行计划（列表 / sidebar 用）— 分组 key + 显示名都是 serialno */
    devicePlans: computed<DeviceTestPlan[]>(() => {
      const cases = Object.values(store.executions());
      return groupByDevice(cases);
    }),

    /** 当前激活 case 的原始 TestCase（无 stepResults 合并） */
    activeCase: computed<TestCase | undefined>(() => {
      const id = store.activeCaseId();
      if (!id) return undefined;
      return store.executions()[id];
    }),

    /**
     * 当前激活 case 的详情树（已应用 stepResults）
     *
     * 仅对激活 case 做树遍历，避免 list 视图刷新时全量遍历所有 case 的 detail。
     */
    activeCaseDetail: computed<MindNode | undefined>(() => {
      const id = store.activeCaseId();
      if (!id) return undefined;
      const ex = store.executions()[id];
      if (!ex?.detail) return undefined;
      const stepRes = store.stepResults()[id];
      if (!stepRes || Object.keys(stepRes).length === 0) return ex.detail;
      return applyStepResultsToTree(ex.detail, stepRes);
    }),

    /** 当前激活 case 所属设备显示名（面包屑）— 直接返回 deviceKey（即 serialno） */
    activeDeviceName: computed<string>(() => {
      const id = store.activeCaseId();
      if (!id) return '';
      const ex = store.executions()[id];
      return ex?.deviceKey ?? '';
    }),

    /** 当前激活 case 的详情加载中标志 */
    activeDetailLoading: computed<boolean>(() => {
      const id = store.activeCaseId();
      if (!id) return false;
      return !!store.detailLoadingByCase()[id];
    }),

    /** 当前激活 case 的详情错误 */
    activeDetailError: computed<string | null>(() => {
      const id = store.activeCaseId();
      if (!id) return null;
      return store.detailErrorByCase()[id] ?? null;
    }),
  })),
  withMethods((store) => ({
    // -----------------------------------------------------------------------
    // 会话与 UI 状态
    // -----------------------------------------------------------------------
    setSessionId(sessionId: string | null): void {
      patchState(store, { sessionId });
    },

    setActiveCaseId(caseId: string | null): void {
      patchState(store, { activeCaseId: caseId });
    },

    setLoading(loading: boolean): void {
      patchState(store, { loading });
    },

    setLoadError(loadError: string | null): void {
      patchState(store, { loadError });
    },

    // -----------------------------------------------------------------------
    // 数据接入
    // -----------------------------------------------------------------------

    /**
     * 应用 TestAgentExecutionList（WS / HTTP 列表响应）
     *
     * 替换语义：完全替换当前 sessionId 下的 executions；
     * 保留 stepResults（断线重连后步骤结果可能仍有用，但若 sessionId 不变保留无副作用）
     */
    applyExecutionList(rawList: RawTestAgentExecution[]): void {
      const executions: Record<string, TestCase> = {};

      for (const raw of rawList) {
        if (!raw.testagent_session_id) continue;
        const tc = mapExecutionToTestCase(raw);
        executions[tc.id] = tc;
      }

      patchState(store, {
        executions,
        loading: false,
        loadError: null,
      });
    },

    /**
     * TestAgentStart 推送 → upsert 一条 execution（按 testagent_session_id 唯一）
     *
     * 替换语义：
     * - 已存在：用 raw 数据覆盖 status / detail / deviceKey / name / sessionId；保留 dbId、清空 statistics
     * - 不存在：新增（运行期开始）
     * - 同时清空该 case 的旧 stepResults（新一轮执行旧节点结果失效）
     *
     * 分组：deviceKey = serialno（pickDeviceKey），自动归到对应 deviceName 分组
     */
    upsertExecutionStart(raw: RawTestAgentExecution): void {
      if (!raw.testagent_session_id) return;
      const id = raw.testagent_session_id;
      const deviceKey = pickDeviceKey(raw);

      const existing = store.executions()[id];
      const detail = mapXmindToMindNode(raw.xmind);
      const next: TestCase = {
        id,
        sessionId: raw.session_id ?? existing?.sessionId,
        dbId: existing?.dbId ?? raw.id,
        name: raw.case_name ?? existing?.name ?? '(未命名用例)',
        status: 'running',
        // 新一轮执行，旧 statistics 清空；后续 TestAgentEnd 会写入新的
        statistics: undefined,
        deviceKey,
        detail: detail ?? existing?.detail,
      };

      // 清空对应 case 的 stepResults（新树节点 id 可能与旧不一致，避免脏数据）
      const allSteps = store.stepResults();
      const nextSteps = { ...allSteps };
      delete nextSteps[id];

      patchState(store, {
        executions: updateRecord(store.executions(), id, next),
        stepResults: nextSteps,
      });
    },

    /**
     * TestAgentStep 推送 → 记录单个节点结果（不直接改 detail tree，由 computed 合并）
     *
     * 双重匹配：(sessionId 主会话, testagentSessionId 用例) → 同时一致才应用；
     * 防止跨主会话 / 跨 case 污染
     */
    applyStepResult(args: {
      sessionId?: string;
      testagentSessionId: string;
      xmindNodeId: string;
      success: boolean;
      description?: string;
      assertion?: string;
    }): void {
      if (!args.testagentSessionId || !args.xmindNodeId) return;
      const { sessionId, testagentSessionId: tesId, xmindNodeId, success, description, assertion } = args;
      const existing = store.executions()[tesId];
      if (!existing) return;
      // 双重匹配：若 case 已知 sessionId，事件的 sessionId 必须一致（缺失则放行）
      if (existing.sessionId && sessionId && existing.sessionId !== sessionId) {
        return;
      }
      const result: StepResult = buildStepResult(success, description, assertion);
      const current = store.stepResults();
      const caseSteps = current[tesId] ?? {};
      const nextCaseSteps = updateRecord(caseSteps, xmindNodeId, result);
      patchState(store, {
        stepResults: updateRecord(current, tesId, nextCaseSteps),
      });
    },

    /**
     * TestAgentEnd 推送 → 仅更新 case 顶层状态 + 统计
     * 后端此事件**不带 xmind**，本方法用 `{ ...existing }` 展开保留原 detail，绝不删除已有思维导图
     *
     * 双重匹配：sessionId + testagentSessionId 都对应才更新（防止跨主会话污染）
     */
    applyEnd(args: {
      sessionId?: string;
      testagentSessionId: string;
      status?: string;
      success?: boolean;
      statistics?: TestAgentStatistics;
    }): void {
      const { sessionId, testagentSessionId: tesId, status, success, statistics } = args;
      if (!tesId) return;
      const existing = store.executions()[tesId];
      if (!existing) return;
      if (existing.sessionId && sessionId && existing.sessionId !== sessionId) {
        return;
      }

      const nextStatus: CaseStatus = mapStatus(status, success);
      const next: TestCase = {
        ...existing,
        status: nextStatus,
        statistics: statistics ?? existing.statistics,
        // detail 显式保留（来自 ...existing），TestAgentEnd 不携带 xmind
      };
      patchState(store, {
        executions: updateRecord(store.executions(), tesId, next),
      });
    },

    // -----------------------------------------------------------------------
    // 详情加载
    // -----------------------------------------------------------------------

    setDetailLoading(caseId: string, loading: boolean): void {
      patchState(store, {
        detailLoadingByCase: updateRecord(store.detailLoadingByCase(), caseId, loading),
      });
    },

    setDetailError(caseId: string, error: string | null): void {
      patchState(store, {
        detailErrorByCase: updateRecord(store.detailErrorByCase(), caseId, error),
      });
    },

    /** HTTP 详情接口返回 → 合并 xmind 到对应 execution */
    setDetail(testagentSessionId: string, raw: RawTestAgentExecution): void {
      const existing = store.executions()[testagentSessionId];
      if (!existing) return;
      const detail = mapXmindToMindNode(raw.xmind);
      const next: TestCase = {
        ...existing,
        detail: detail ?? existing.detail,
        // raw.status 缺失时保持现状
        status: raw.status ? mapStatus(raw.status) : existing.status,
        statistics: raw.statistics ?? existing.statistics,
      };
      patchState(store, {
        executions: updateRecord(store.executions(), testagentSessionId, next),
        detailLoadingByCase: updateRecord(store.detailLoadingByCase(), testagentSessionId, false),
        detailErrorByCase: updateRecord(store.detailErrorByCase(), testagentSessionId, null),
      });
    },

    // -----------------------------------------------------------------------
    // 重置
    // -----------------------------------------------------------------------
    reset(): void {
      patchState(store, initialState);
    },
  }))
);
