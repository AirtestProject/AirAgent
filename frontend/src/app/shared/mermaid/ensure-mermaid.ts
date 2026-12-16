/**
 * ngx-markdown 的 mermaid 插件依赖全局 `mermaid`（见其 README：angular.json scripts 或 imports）。
 * 此处改为首次需要时动态 import，挂到 globalThis，并 patch run(suppressErrors)，
 * 避免流式半成品图导致未捕获 rejection（原 main.ts 全局 script 补丁）。
 */

type MermaidApi = {
  initialize: (config: unknown) => void;
  run: (opts?: Record<string, unknown>) => unknown;
};

let loadPromise: Promise<void> | null = null;

function patchSuppressErrors(api: MermaidApi): void {
  const originalRun = api.run.bind(api);
  api.run = (opts?: Record<string, unknown>) => originalRun({ suppressErrors: true, ...opts });
}

function getGlobalMermaid(): MermaidApi | undefined {
  const api = (globalThis as { mermaid?: MermaidApi }).mermaid;
  return api?.initialize && api?.run ? api : undefined;
}

/** 幂等：首次调用拉取 mermaid chunk 并挂全局；之后立即 resolve。 */
export function ensureMermaidLoaded(): Promise<void> {
  const existing = getGlobalMermaid();
  if (existing) {
    return Promise.resolve();
  }
  if (!loadPromise) {
    loadPromise = (async () => {
      const mod = await import('mermaid');
      const api = mod.default as MermaidApi;
      patchSuppressErrors(api);
      (globalThis as { mermaid?: MermaidApi }).mermaid = api;
    })();
  }
  return loadPromise;
}
