import { ChipKind, ChipSelection } from './im-input.types';

/**
 * chip 序列化纯函数（003-halfscreen-input-selector T013/T026）。
 * 格式对齐 web 主页：技能 `/skillName`、数字员工 `@displayName`，
 * 按选择顺序空格分隔拼接；空集 → ''。
 * 客户端仅用于预览展示——发送时的权威组装在服务端（compose_default_message）。
 */

const KIND_PREFIX: Record<ChipKind, string> = {
  skill: '/',
  worker: '@',
};

export function serializeChips(selections: ChipSelection[]): string {
  return (selections || [])
    .map(sel => `${KIND_PREFIX[sel.kind]}${sel.label}`)
    .join(' ');
}
