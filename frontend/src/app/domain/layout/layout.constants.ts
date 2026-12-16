/**
 * 平台移动端断点（与 src/theme/breakpoints.less 保持一致）。
 * ≤ 640px 走手机端逻辑；370px 为不溢出下限，一般不用于 matchMedia。
 */
export const MOBILE_BREAKPOINT_PX = 640;
export const MOBILE_FLOOR_PX = 370;

export const MOBILE_MEDIA_QUERY = `(max-width: ${MOBILE_BREAKPOINT_PX}px)` as const;
