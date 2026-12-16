import { serializeChips } from './chip-serializer';
import { ChipSelection } from './im-input.types';

/**
 * chip-serializer 纯函数单测（003-halfscreen-input-selector T011/T023）。
 * 格式对齐 web 主页：技能 `/skillName`、员工 `@displayName`，按序空格连接。
 */
describe('serializeChips', () => {
  const skill = (ref: string, label: string): ChipSelection => ({ kind: 'skill', ref, label });
  const worker = (ref: string, label: string): ChipSelection => ({ kind: 'worker', ref, label });

  it('单技能 → /skillName', () => {
    expect(serializeChips([skill('sk_1', 'requirement-analyst')])).toBe('/requirement-analyst');
  });

  it('单员工 → @displayName', () => {
    expect(serializeChips([worker('w_1', 'KBPilot-CICD')])).toBe('@KBPilot-CICD');
  });

  it('空集 → 空字符串', () => {
    expect(serializeChips([])).toBe('');
  });

  // ── T023（US2）：多 chip 有序拼接 ──────────────────────────────
  it('多 chip 按选择顺序空格拼接', () => {
    expect(
      serializeChips([
        skill('sk_1', 'requirement-analyst'),
        skill('sk_2', 'code-review'),
        worker('w_1', 'KBPilot-CICD'),
      ]),
    ).toBe('/requirement-analyst /code-review @KBPilot-CICD');
  });

  it('混合技能+员工顺序稳定（员工先选则在前）', () => {
    expect(
      serializeChips([
        worker('w_1', 'KBPilot-CICD'),
        skill('sk_1', 'requirement-analyst'),
      ]),
    ).toBe('@KBPilot-CICD /requirement-analyst');
  });
});
