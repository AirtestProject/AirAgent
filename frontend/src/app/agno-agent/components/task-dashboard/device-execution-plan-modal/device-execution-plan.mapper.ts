/**
 * 设备执行计划 - 数据映射器
 *
 * 后端 → 前端类型转换。所有 mapper 函数都接受**原始 snake_case JSON**：
 * - WS 推送：未经转换的原始 JSON
 * - HTTP 详情：service 层用 getRaw() 取原值，避免 _.camelCase 把嵌套 xmind 的 key 弄乱
 *
 * Mapper 是纯函数，便于单元测试。
 */

import { CaseStatus, DevicePlatform, DeviceTestPlan, MindNode, MindNodeLevel, StepResult, TestCase } from './device-execution-plan.types';
import type { RawNodeKindObj, RawTestAgentExecution, RawXmindNode, RawXmindWrapper } from '@domain/test-agent';

// ---------------------------------------------------------------------------
// 状态映射
// ---------------------------------------------------------------------------

/** 后端 status → 前端 CaseStatus */
export function mapStatus(raw: string | undefined, success?: boolean): CaseStatus {
  if (!raw) return 'pending';
  const s = raw.toLowerCase();
  if (s === 'running') return 'running';
  if (s === 'failed') return 'failed';
  if (s === 'completed') {
    return success === false ? 'failed' : 'passed';
  }
  if (s === 'passed') return 'passed';
  if (s === 'pending') return 'pending';
  return 'pending';
}

/** TestAgentStep.success → CaseStatus */
export function mapStepStatus(success: boolean): CaseStatus {
  return success ? 'passed' : 'failed';
}

// ---------------------------------------------------------------------------
// 节点层级映射
// ---------------------------------------------------------------------------

const NODE_KIND_TO_LEVEL: Record<string, MindNodeLevel> = {
  normal_node: 'root',
  function_point_node: 'functionPoint',
  test_point_node: 'testPoint',
  precondition_node: 'precondition',
  operation_step_node: 'step',
  expected_result_node: 'expectation',
  remark_node: 'remark',
  table_node: 'table',
};

function getNodeKindKey(raw: string | RawNodeKindObj | undefined): string {
  if (typeof raw === 'string') return raw;
  if (raw && typeof raw === 'object' && raw.key) return raw.key;
  return 'normal_node';
}

function mapNodeLevel(raw: string | RawNodeKindObj | undefined): MindNodeLevel {
  return NODE_KIND_TO_LEVEL[getNodeKindKey(raw)] ?? 'remark';
}

// ---------------------------------------------------------------------------
// xmind 解构 + 递归节点映射
// ---------------------------------------------------------------------------

/**
 * 从后端 xmind 包装层解出根节点
 * 路径：xmind[0].content[0].data.data
 */
export function extractXmindRoot(xmind: RawXmindWrapper[] | undefined): RawXmindNode | undefined {
  const wrapper = xmind?.[0];
  const sheet = wrapper?.content?.[0];
  return sheet?.data?.data;
}

/**
 * 递归把后端 xmind 节点转为前端 MindNode
 *
 * 关于 success / assertion / description：
 *   - 详情接口返回的 xmind 节点本身可能带这些字段（已执行过的快照）
 *   - 运行期 TestAgentStep 推送也会带，最终在 store 用 stepResults 覆盖
 *   - 所以这里读到的是"baseline"，会被后续 step 事件覆盖（正确语义）
 */
export function mapXmindNode(raw: RawXmindNode): MindNode {
  const status: CaseStatus | undefined = typeof raw.success === 'boolean' ? (raw.success ? 'passed' : 'failed') : undefined;
  return {
    id: raw.id,
    label: raw.topic ?? '',
    level: mapNodeLevel(raw.node_kind_key),
    image: raw.image ?? undefined,
    status,
    description: raw.description || undefined,
    assertion: raw.assertion || undefined,
    children: raw.children?.length ? raw.children.map(mapXmindNode) : undefined,
  };
}

/** 后端 xmind（含包装层）→ 前端 MindNode 根节点；解析失败返回 undefined */
export function mapXmindToMindNode(xmind: RawXmindWrapper[] | undefined): MindNode | undefined {
  const root = extractXmindRoot(xmind);
  if (!root) return undefined;
  return mapXmindNode(root);
}

// ---------------------------------------------------------------------------
// 执行记录映射
// ---------------------------------------------------------------------------

/** 单条 TestAgentExecution → 前端 TestCase（不含 detail） */
export function mapExecutionToTestCase(raw: RawTestAgentExecution): TestCase {
  const deviceKey = pickDeviceKey(raw);
  const platform = pickPlatform(raw);
  return {
    id: raw.testagent_session_id,
    sessionId: raw.session_id,
    dbId: raw.id,
    name: raw.case_name ?? '(未命名用例)',
    status: mapStatus(raw.status),
    statistics: raw.statistics,
    deviceKey,
    platform,
    detail: raw.xmind ? mapXmindToMindNode(raw.xmind) : undefined,
  };
}

/**
 * 取设备分组 key —— 业务约定：相同 dev_info.serialno 即同一台设备
 * fallback：device_id → 'unknown'
 */
export function pickDeviceKey(raw: RawTestAgentExecution): string {
  return raw.dev_info?.serialno || raw.device_id || 'unknown';
}

export function pickPlatform(raw: RawTestAgentExecution): DevicePlatform {
  const raw1 = (raw.dev_info?.platform ?? raw.platform ?? '').toString().trim().toLowerCase();
  if (raw1 === 'android') return 'android';
  if (raw1 === 'ios') return 'ios';
  return 'unknown';
}

/**
 * 把扁平的 TestCase[] 按 deviceKey（= serialno）分组成 DeviceTestPlan[]
 * deviceName 直接取 deviceKey（即 serialno），不再做任何映射
 * platform 取同组首条 case（同一台设备 platform 必然一致）
 */
export function groupByDevice(cases: TestCase[]): DeviceTestPlan[] {
  const grouped = new Map<string, TestCase[]>();
  for (const c of cases) {
    const key = c.deviceKey ?? 'unknown';
    const arr = grouped.get(key) ?? [];
    arr.push(c);
    grouped.set(key, arr);
  }
  return Array.from(grouped.entries()).map(([key, list]) => ({
    deviceId: key,
    deviceName: key,
    platform: list[0]?.platform ?? 'unknown',
    testCases: list,
  }));
}

// ---------------------------------------------------------------------------
// TestAgentStep / TestAgentEnd 应用工具
// ---------------------------------------------------------------------------

/** TestAgentStep 推送 → StepResult */
export function buildStepResult(success: boolean, description?: string, assertion?: string): StepResult {
  return {
    status: mapStepStatus(success),
    description,
    assertion,
  };
}

/**
 * 把 stepResults 应用到 MindNode 树，返回新的 MindNode 树（不可变）
 *
 * 合并语义：step 是最新值，没带的字段保留 xmind 节点原值
 *  - status   ← 总是覆盖（step 必带 success）
 *  - description ← step 有值用 step；undefined 时保留节点原值
 *  - assertion   ← 同上
 *  - label / level / icon / image / children ← 始终保留（step 不携带这些）
 *
 * @param node  待更新的根节点
 * @param results  Record<xmindNodeId, StepResult>
 */
export function applyStepResultsToTree(node: MindNode, results: Record<string, StepResult>): MindNode {
  const result = results[node.id];
  const next: MindNode = result
    ? {
        ...node,
        status: result.status,
        description: result.description ?? node.description,
        assertion: result.assertion ?? node.assertion,
      }
    : { ...node };
  if (next.children?.length) {
    next.children = next.children.map((child) => applyStepResultsToTree(child, results));
  }
  return next;
}
