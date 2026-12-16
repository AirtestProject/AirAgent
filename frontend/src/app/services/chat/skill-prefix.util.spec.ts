import {
  SkillPrefixSkill,
  parseMessagePrefix,
  stripCompletedPrefixTokens,
} from './skill-prefix.util';

/**
 * 共享编辑器 token 解析/重建轻量守护（005-embed-composer-parity T036）：
 * `/skill`、`@worker` 往返一致与触发上下文剥离口径（纯函数，无需 TestBed）。
 */

const SKILLS: SkillPrefixSkill[] = [
  { skillId: 'sk_1', skillName: 'requirement-analyst' },
  { skillId: 'sk_2', skillName: 'code-review' },
];
const WORKER_NAMES = ['KBPilot-CICD', '需求分析师'];

describe('parseMessagePrefix（/skill + @worker 联合解析）', () => {
  it('单技能 token → valid，body 为剩余文本', () => {
    const parsed = parseMessagePrefix('/requirement-analyst 帮我写用例', SKILLS, WORKER_NAMES);
    expect(parsed.tokens.length).toBe(1);
    expect(parsed.tokens[0]).toEqual(
      jasmine.objectContaining({ type: 'skill', name: 'requirement-analyst', valid: true }),
    );
    expect(parsed.body).toBe('帮我写用例');
  });

  it('单员工 token（含中文 displayName）→ valid', () => {
    const parsed = parseMessagePrefix('@需求分析师 帮我写用例', SKILLS, WORKER_NAMES);
    expect(parsed.tokens.length).toBe(1);
    expect(parsed.tokens[0]).toEqual(
      jasmine.objectContaining({ type: 'worker', name: '需求分析师', valid: true }),
    );
    expect(parsed.body).toBe('帮我写用例');
  });

  it('多 token 有序往返：skill + worker + 自由文本', () => {
    const text = '/requirement-analyst @KBPilot-CICD 帮我写用例';
    const parsed = parseMessagePrefix(text, SKILLS, WORKER_NAMES);
    expect(parsed.tokens.map(t => `${t.type}:${t.name}`)).toEqual([
      'skill:requirement-analyst',
      'worker:KBPilot-CICD',
    ]);
    expect(parsed.body).toBe('帮我写用例');
    // 往返一致：token raw 拼接 + body 还原原文
    expect(parsed.tokens.map(t => t.raw).join('') + parsed.body).toBe(text);
  });

  it('未知技能/员工 → valid=false（保留为纯文本，不误判）', () => {
    const parsed = parseMessagePrefix('/unknown @stranger 文本', SKILLS, WORKER_NAMES);
    expect(parsed.tokens.every(t => !t.valid)).toBeTrue();
  });

  it('无前缀文本 → 零 token，body 为全文', () => {
    const parsed = parseMessagePrefix('纯文本内容', SKILLS, WORKER_NAMES);
    expect(parsed.tokens.length).toBe(0);
    expect(parsed.body).toBe('纯文本内容');
  });
});

describe('stripCompletedPrefixTokens（触发上下文剥离）', () => {
  it('已完成 token（后跟空格）被剥离，剩余 /query 保留', () => {
    const out = stripCompletedPrefixTokens(
      '/requirement-analyst @KBPilot-CICD /cod',
      WORKER_NAMES,
    );
    expect(out).toBe('/cod');
  });

  it('末尾无空格的 token 视为正在输入，不剥离', () => {
    expect(stripCompletedPrefixTokens('/requirement-analyst', WORKER_NAMES)).toBe(
      '/requirement-analyst',
    );
    expect(stripCompletedPrefixTokens('@KBP', WORKER_NAMES)).toBe('@KBP');
  });

  it('已知员工名正好位于末尾 → 视为已完成，剥离为空', () => {
    expect(stripCompletedPrefixTokens('@KBPilot-CICD', WORKER_NAMES)).toBe('');
  });

  it('含空格 displayName 贪心匹配不误截（仅剥离前缀，body 后内容保留）', () => {
    const names = ['张三', '张三丰'];
    expect(stripCompletedPrefixTokens('@张三丰 你好', names)).toBe('你好');
    expect(stripCompletedPrefixTokens('@张三 你好', names)).toBe('你好');
  });
});
