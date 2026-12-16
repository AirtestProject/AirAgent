/** Full collapsible chrome applied after stream ends. */
const ENHANCED_FULL = '1';
/** Stream-in-progress: no wrapper; gray pre styles via CSS on running scope. */
const ENHANCED_STREAM = 'stream';

export interface EnhanceMarkdownCodeBlocksOptions {
  root: HTMLElement;
  preSelector: string;
  /** Multi-line code without outer pre (optional). */
  codeSelector?: string;
  /** When true, defer collapsible wrapper until stream ends. */
  isStreamCollapsedScope: (el: HTMLElement) => boolean;
}

export function enhanceMarkdownCodeBlocks(options: EnhanceMarkdownCodeBlocksOptions): void {
  const { root, preSelector, codeSelector, isStreamCollapsedScope } = options;

  if (!hasPendingCodeBlockEnhancement(root, preSelector, codeSelector)) {
    return;
  }

  const candidates: Array<{ el: HTMLElement; text: string; lineCount: number }> = [];

  root.querySelectorAll<HTMLElement>(preSelector).forEach((pre) => {
    candidates.push({
      el: pre,
      text: pre.textContent ?? '',
      lineCount: (pre.textContent ?? '').split('\n').length,
    });
  });

  if (codeSelector) {
    root.querySelectorAll<HTMLElement>(codeSelector).forEach((code) => {
      if (code.closest('pre')) return;
      const text = code.textContent ?? '';
      const lineCount = text.split('\n').length;
      if (lineCount <= 10) return;
      candidates.push({ el: code, text, lineCount });
    });
  }

  candidates.forEach(({ el, text, lineCount }) => {
    enhanceOneCodeBlock(el, text, lineCount, isStreamCollapsedScope);
  });
}

function hasPendingCodeBlockEnhancement(
  root: HTMLElement,
  preSelector: string,
  codeSelector?: string
): boolean {
  const selectors = [
    ...preSelector.split(',').map((s) => s.trim()),
    ...(codeSelector ? codeSelector.split(',').map((s) => s.trim()) : []),
  ];

  for (const selector of selectors) {
    if (root.querySelector(`${selector}:not([data-enhanced])`)) {
      return true;
    }
    const streamNodes = root.querySelectorAll<HTMLElement>(`${selector}[data-enhanced="stream"]`);
    for (const node of Array.from(streamNodes)) {
      const stillStreaming =
        node.closest('[data-workflow-running="1"]') != null ||
        node.closest('[data-preview-tab-running="1"]') != null;
      if (!stillStreaming) {
        return true;
      }
    }
  }
  return false;
}

function enhanceOneCodeBlock(
  el: HTMLElement,
  text: string,
  lineCount: number,
  isStreamCollapsedScope: (el: HTMLElement) => boolean
): void {
  const streamScope = isStreamCollapsedScope(el);
  const enhanced = el.dataset['enhanced'];

  if (enhanced === ENHANCED_FULL) {
    return;
  }

  if (enhanced === ENHANCED_STREAM) {
    if (streamScope) {
      return;
    }
    clearStreamMark(el);
  }

  if (lineCount <= 10) {
    el.dataset['enhanced'] = ENHANCED_FULL;
    return;
  }

  if (streamScope) {
    el.dataset['enhanced'] = ENHANCED_STREAM;
    return;
  }

  wrapCollapsibleCodeBlock(el, text);
  el.dataset['enhanced'] = ENHANCED_FULL;
}

function clearStreamMark(el: HTMLElement): void {
  delete el.dataset['enhanced'];
}

function wrapCollapsibleCodeBlock(el: HTMLElement, text: string): void {
  el.classList.add('md-code-pre');

  const wrapper = document.createElement('div');
  wrapper.className = 'md-code-block';
  el.parentNode?.insertBefore(wrapper, el);

  const header = document.createElement('div');
  header.className = 'md-code-header';
  const title = document.createElement('span');
  title.className = 'md-code-title';
  title.textContent = '代码块';
  header.appendChild(title);

  const actions = document.createElement('div');
  actions.className = 'md-code-actions';

  const body = document.createElement('div');
  body.className = 'md-code-body md-code-body--collapsed';
  body.appendChild(el);

  const toggleBtn = document.createElement('button');
  toggleBtn.type = 'button';
  toggleBtn.className = 'md-code-toggle';
  toggleBtn.textContent = '展开';
  toggleBtn.addEventListener('click', () => {
    const expanded = body.classList.toggle('md-code-body--expanded');
    body.classList.toggle('md-code-body--collapsed', !expanded);
    toggleBtn.textContent = expanded ? '收起' : '展开';
  });

  const copyBtn = document.createElement('button');
  copyBtn.type = 'button';
  copyBtn.className = 'md-code-copy';
  copyBtn.textContent = '复制';
  copyBtn.addEventListener('click', () => {
    void copyCodeBlockText(text, copyBtn);
  });

  actions.appendChild(toggleBtn);
  actions.appendChild(copyBtn);
  header.appendChild(actions);

  wrapper.appendChild(header);
  wrapper.appendChild(body);
}

async function copyCodeBlockText(raw: string, copyBtn: HTMLButtonElement): Promise<void> {
  const textToCopy = raw.trimEnd();
  try {
    if (navigator?.clipboard?.writeText) {
      await navigator.clipboard.writeText(textToCopy);
      copyBtn.textContent = '已复制';
      window.setTimeout(() => (copyBtn.textContent = '复制'), 900);
      return;
    }
  } catch {
    // fallback below
  }

  const textarea = document.createElement('textarea');
  textarea.value = textToCopy;
  textarea.style.position = 'fixed';
  textarea.style.left = '-9999px';
  textarea.style.top = '-9999px';
  document.body.appendChild(textarea);
  textarea.focus();
  textarea.select();
  try {
    document.execCommand('copy');
    copyBtn.textContent = '已复制';
    window.setTimeout(() => (copyBtn.textContent = '复制'), 900);
  } finally {
    document.body.removeChild(textarea);
  }
}
