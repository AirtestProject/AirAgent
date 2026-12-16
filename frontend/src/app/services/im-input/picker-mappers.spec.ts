import { DigitalWorker } from '@domain/digital-worker';
import { EnabledSkill } from '../settings/agent-skills.service';
import { mapEnabledSkills, mapSuggestWorkers } from './picker-mappers';

/**
 * picker-mappers 纯函数单测（004-halfscreen-selector-dropdown T009/T015）。
 * 映射口径对齐 data-model.md：displayName 缺省回落、skillId/name 非空校验。
 * 数据源已复用主页服务（AgentSkillsService / DigitalWorkerService），
 * **不做额外筛选**，从根本上对齐主页结果集（保留默认挂载技能、保留离线员工）。
 */
const skills = (items: Partial<EnabledSkill>[]): EnabledSkill[] =>
  items as unknown as EnabledSkill[];
const workers = (items: Partial<DigitalWorker>[]): DigitalWorker[] =>
  items as unknown as DigitalWorker[];

describe('mapEnabledSkills', () => {
  it('EnabledSkill[] → SkillOption[]：字段映射与 displayName 回落', () => {
    const out = mapEnabledSkills(skills([
      { skillId: 'sk_1', skillName: 'code-review', displayName: '代码评审' },
      { skillId: 'sk_2', skillName: 'req-analyst' },
    ]));
    expect(out).toEqual([
      { skillId: 'sk_1', skillName: 'code-review', displayName: '代码评审' },
      { skillId: 'sk_2', skillName: 'req-analyst', displayName: 'req-analyst' },
    ]);
  });

  it('不过滤 defaultMount（对齐主页全量）：默认挂载技能保留', () => {
    const out = mapEnabledSkills(skills([
      { skillId: 'sk_manual', skillName: 'manual', defaultMount: false },
      { skillId: 'sk_mount', skillName: 'mount', defaultMount: true },
      { skillId: 'sk_unknown', skillName: 'unknown' },
    ]));
    expect(out.map(o => o.skillId)).toEqual(['sk_manual', 'sk_mount', 'sk_unknown']);
  });

  it('skillId 缺失项丢弃；空/缺省输入返回空数组', () => {
    expect(mapEnabledSkills(skills([{ skillName: 'no-id' }]))).toEqual([]);
    expect(mapEnabledSkills([])).toEqual([]);
  });
});

describe('mapSuggestWorkers', () => {
  it('DigitalWorker[] → WorkerOption[]：name 映射为 id/name，displayName 回落', () => {
    const out = mapSuggestWorkers(workers([
      { name: 'kbpilot', displayName: 'KBPilot-CICD', description: '运维专家', isOnline: true },
      { name: 'plain-worker', isOnline: true },
    ]));
    expect(out).toEqual([
      {
        id: 'kbpilot',
        name: 'kbpilot',
        displayName: 'KBPilot-CICD',
        description: '运维专家',
        avatar: undefined,
        isOnline: true,
        inputSchema: undefined,
        section: undefined,
      },
      {
        id: 'plain-worker',
        name: 'plain-worker',
        displayName: 'plain-worker',
        description: undefined,
        avatar: undefined,
        isOnline: true,
        inputSchema: undefined,
        section: undefined,
      },
    ]);
  });

  it('005 扩展字段透传：avatar/inputSchema/section（@ 菜单与 schema 表单）', () => {
    const schema = { type: 'object', properties: {} };
    const out = mapSuggestWorkers(workers([
      {
        name: 'schema-worker',
        displayName: '结构化员工',
        isOnline: true,
        avatar: 'https://x/a.png',
        agentDetail: { inputSchema: schema },
        section: 'prioritized',
      },
    ]));
    expect(out[0].avatar).toBe('https://x/a.png');
    expect(out[0].inputSchema).toEqual(schema);
    expect(out[0].section).toBe('prioritized');
  });

  it('不过滤离线项（对齐主页 suggest 全量）：离线项保留', () => {
    const out = mapSuggestWorkers(workers([
      { name: 'online', isOnline: true },
      { name: 'offline', isOnline: false },
      { name: 'unknown' },
    ]));
    expect(out.map(o => o.id)).toEqual(['online', 'offline', 'unknown']);
  });

  it('name 缺失项丢弃；空/缺省输入返回空数组', () => {
    expect(mapSuggestWorkers(workers([{ displayName: 'no-name', isOnline: true }]))).toEqual([]);
    expect(mapSuggestWorkers([])).toEqual([]);
  });
});
