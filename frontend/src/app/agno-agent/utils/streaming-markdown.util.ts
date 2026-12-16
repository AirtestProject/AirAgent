/**
 * 模型常输出不符合 CommonMark 的 ATX 标题（如「##1.」「###标题」缺少 # 后空格），
 * marked 会整段当作正文。此处对流式内容进行全面规范化：
 * 1. 标题空格标准化
 * 2. 代码块围栏位置规范化（确保 ``` 单独成行）
 * 3. 块间空行规范化（在块级元素间强制添加空行）
 */

function normalizeNewlines(text: string): string {
  return text.replace(/\r\n/g, '\n');
}

function unwrapOuterQuotes(text: string): string | undefined {
  const trimmed = text.trim();
  if (trimmed.length < 2) {
    return undefined;
  }

  const first = trimmed[0];
  const last = trimmed[trimmed.length - 1];
  const isWrappedByAsciiQuotes = first === '"' && last === '"';
  const isWrappedByCnQuotes = first === '“' && last === '”';

  if (!isWrappedByAsciiQuotes && !isWrappedByCnQuotes) {
    return undefined;
  }

  return trimmed.slice(1, -1);
}

function hasMarkdownTableShape(text: string): boolean {
  const lines = text
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line.length > 0);

  if (lines.length < 3) {
    return false;
  }

  const delimiterPattern = /^\s*\|?(?:\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?\s*$/;
  const rowPattern = /^\s*\|?.+\|.+\|?\s*$/;

  for (let i = 1; i < lines.length - 1; i++) {
    if (!delimiterPattern.test(lines[i])) {
      continue;
    }
    if (!rowPattern.test(lines[i - 1])) {
      continue;
    }
    if (!rowPattern.test(lines[i + 1])) {
      continue;
    }
    return true;
  }

  return false;
}

function normalizeQuotedMarkdownTable(text: string): string {
  const unwrapped = unwrapOuterQuotes(text);
  if (!unwrapped) {
    return text;
  }

  // 只做一层安全反转义，避免误伤普通文本。
  const decoded = unwrapped
    .replace(/\\r\\n/g, '\n')
    .replace(/\\n/g, '\n')
    .replace(/\\"/g, '"');

  if (!hasMarkdownTableShape(decoded)) {
    return text;
  }

  return decoded;
}

function normalizeEmbeddedQuotedMarkdownTables(text: string): string {
  const lines = text.split('\n');
  const result: string[] = [];

  let i = 0;
  while (i < lines.length) {
    const current = lines[i];
    if (!/^\s*["“]\s*\|/.test(current)) {
      result.push(current);
      i += 1;
      continue;
    }

    const block: string[] = [current];
    let j = i + 1;
    while (j < lines.length) {
      block.push(lines[j]);
      if (/\|\s*["”]\s*$/.test(lines[j])) {
        break;
      }
      j += 1;
    }

    // 没找到闭合引号，保持原样。
    if (j >= lines.length || !/\|\s*["”]\s*$/.test(lines[j])) {
      result.push(...block);
      i = j;
      continue;
    }

    const normalizedBlock = [...block];
    normalizedBlock[0] = normalizedBlock[0].replace(/^(\s*)["“]\s*/, '$1');
    normalizedBlock[normalizedBlock.length - 1] = normalizedBlock[normalizedBlock.length - 1].replace(/\s*["”]\s*$/, '');

    const candidate = normalizedBlock.join('\n');
    if (hasMarkdownTableShape(candidate)) {
      result.push(...normalizedBlock);
    } else {
      result.push(...block);
    }

    i = j + 1;
  }

  return result.join('\n');
}

/**
 * 规范化代码块围栏：确保 ` 不会与其他内容混在一行
 */
function normalizeFencePositions(text: string): string {
  // 修复围栏与内容在同一行的情况（例如 ```js some code```）
  // 注意：```language 形式（纯语言标识符）是合法的开始围栏，不应拆行
  text = text.replace(/^(```+)([^\n`\s][^\n]*?)$/gm, (match, fence, content) => {
    // 纯语言标识符（字母、数字、下划线、连字符），保持不动
    if (/^[\w-]+$/.test(content.trim())) {
      return match;
    }
    // 有实际代码内容混在围栏后面时才换行
    if (!/^\s*$/.test(content)) {
      return `${fence}\n${content}`;
    }
    return match;
  });

  return text;
}

/**
 * 规范化块间空行：在块级元素间添加必要的空行
 * CommonMark 规范：块级元素间需要至少一行空行分隔
 */
function normalizeBlockSpacing(text: string): string {
  // 先处理行内的块级元素开始符号（如"。##"），在其前面插入换行
  // 只处理明确的标题开始
  text = text.replace(/([。，；：！？\w\d\)])(\n*#{1,6}\s+)/g, '$1\n$2');

  // 块级元素边界（标题、分割线、列表、代码块等）
  const blockPatterns = [
    /^#{1,6}\s/,          // ATX 标题
    /^-{3,}$/,             // 分割线 ---
    /^\*{3,}$/,            // 分割线 ***
    /^_{3,}$/,             // 分割线 ___
    /^\d+\.\s/,            // 有序列表
    /^[-*+]\s/,            // 无序列表
    /^```/,                // 代码块围栏
  ];

  const lines = text.split('\n');
  const result: string[] = [];

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const prevLine = i > 0 ? lines[i - 1] : '';
    const nextLine = i < lines.length - 1 ? lines[i + 1] : '';

    // 检查当前行是否为块级元素
    const isBlockLine = blockPatterns.some(pattern => pattern.test(line));
    const wasPrevBlock = blockPatterns.some(pattern => pattern.test(prevLine));

    // 如果当前是块级元素且前一行不是空行、不是块级元素开始，需要加空行
    if (isBlockLine && prevLine !== '' && !wasPrevBlock) {
      // 检查前一行是否已经有足够的空行
      if (result.length > 0 && result[result.length - 1] !== '') {
        result.push('');
      }
    }

    result.push(line);
  }

  return result.join('\n');
}

/**
 * @param text 原始 Markdown
 */
export function stabilizeStreamingMarkdown(text: string | null | undefined): string {
  if (text == null) {
    return '';
  }
  
  let s = normalizeNewlines(text);
  if (s === '') {
    return s;
  }

  // 0. 外层引号包裹且包含表格结构时，安全解包并恢复换行
  s = normalizeQuotedMarkdownTable(s);

  // 0.1 处理嵌入式引号包裹的表格（如："|...|\n|...|\n|...|"）
  s = normalizeEmbeddedQuotedMarkdownTables(s);

  // 1. 标题空格标准化（ATX 标题空格）
  s = s.replace(/^(\s{0,3})(#{1,6})([^\s#\n])/gm, '$1$2 $3');

  // 2. 代码块围栏位置规范化
  s = normalizeFencePositions(s);

  // 3. 块间空行规范化
  s = normalizeBlockSpacing(s);

  return s;
}
