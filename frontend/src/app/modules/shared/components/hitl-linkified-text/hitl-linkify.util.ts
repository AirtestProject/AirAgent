/** HITL 描述/标题中的可点击链接片段 */
export type HitlLinkSegment =
  | { kind: 'text'; text: string }
  | { kind: 'link'; text: string; href: string };

/** 匹配 http(s) URL；尾部常见中英文标点在拆分时剥离 */
const URL_RE = /https?:\/\/[^\s<>"'`]+/gi;
const TRAILING_PUNCT_RE = /[.,;:!?)\]}>，。；：！？、)」』》]+$/;

/**
 * 将纯文本按 URL 拆成 text / link 片段。
 * 无 URL 时返回单一 text 片段；空串返回空数组。
 */
export function splitHitlLinkSegments(raw: string | null | undefined): HitlLinkSegment[] {
  if (raw == null || raw === '') return [];
  const text = String(raw);
  const segments: HitlLinkSegment[] = [];
  let lastIndex = 0;
  URL_RE.lastIndex = 0;

  let match: RegExpExecArray | null;
  while ((match = URL_RE.exec(text)) !== null) {
    let url = match[0];
    const punctMatch = url.match(TRAILING_PUNCT_RE);
    const trailing = punctMatch?.[0] ?? '';
    if (trailing) {
      url = url.slice(0, -trailing.length);
    }
    if (!url) {
      continue;
    }

    if (match.index > lastIndex) {
      segments.push({ kind: 'text', text: text.slice(lastIndex, match.index) });
    }
    segments.push({ kind: 'link', text: url, href: url });
    lastIndex = match.index + url.length;
    if (trailing) {
      segments.push({ kind: 'text', text: trailing });
      lastIndex = match.index + match[0].length;
    }
  }

  if (lastIndex < text.length) {
    segments.push({ kind: 'text', text: text.slice(lastIndex) });
  }

  return segments.length > 0 ? segments : [{ kind: 'text', text }];
}
