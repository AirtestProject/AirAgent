import { DigitalWorker } from '@domain/digital-worker';
import { EnabledSkill } from '../settings/agent-skills.service';
import { SkillOption, WorkerOption } from './im-input.types';

/**
 * 下拉数据源映射纯函数（004-halfscreen-selector-dropdown）。
 * 输入直接取自 Web 主页现成服务的返回：
 * - 技能：`AgentSkillsService.getEnabledSkills` → EnabledSkill[]
 * - 数字员工：`DigitalWorkerService.getSuggestWorkersWithSchema` → DigitalWorker[]
 * 与主页同源同请求、同 camelCase 化，**不做额外筛选**（仅剔除缺失主键项做防御），
 * 从根本上对齐主页结果集。纯函数便于 jasmine 轻量守护。
 */

/** EnabledSkill[] → SkillOption[]：字段映射，不过滤（对齐主页全量技能） */
export function mapEnabledSkills(raw: EnabledSkill[]): SkillOption[] {
  return (raw || [])
    .filter(item => !!item.skillId)
    .map(item => ({
      skillId: item.skillId,
      skillName: item.skillName || item.skillId,
      displayName: item.displayName || item.skillName || item.skillId,
    }));
}

/** DigitalWorker[] → WorkerOption[]：字段映射，不过滤（对齐主页 suggest 全量） */
export function mapSuggestWorkers(raw: DigitalWorker[]): WorkerOption[] {
  return (raw || [])
    .filter(item => !!item.name)
    .map(item => ({
      id: item.name,
      name: item.name,
      displayName: item.displayName || item.name,
      description: item.description,
      avatar: item.avatar,
      isOnline: item.isOnline !== false,
      inputSchema: item.agentDetail?.inputSchema,
      section: item.section,
    }));
}
