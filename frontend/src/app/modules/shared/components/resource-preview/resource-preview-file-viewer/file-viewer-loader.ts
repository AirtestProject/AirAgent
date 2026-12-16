import type { FileViewerOptions, FileViewerRendererPluginInput } from '@file-viewer/core';
import { FILE_VIEWER_ASSET_BASE } from '@domain/file-viewer';

type MountViewerFn = (
  container: HTMLElement,
  initialOptions?: {
    url?: string;
    file?: File | Blob;
    buffer?: ArrayBuffer;
    filename?: string;
    name?: string;
    size?: number;
    options?: FileViewerOptions;
    onEvent?: (event: { type: string; payload?: unknown }) => void;
    onStateChange?: (state: {
      loading: boolean;
      ready: boolean;
      error: unknown | null;
    }) => void;
  },
  coreOptions?: {
    onError?: (error: unknown) => void;
    fetchFile?: (input: {
      url: string;
      signal?: AbortSignal;
    }) => Promise<File | Blob | null | undefined>;
  }
) => { destroy: () => void; load: (opts: unknown) => Promise<void>; update: (opts?: unknown) => Promise<void> };

let mountViewerPromise: Promise<MountViewerFn> | null = null;
let renderersPromise: Promise<FileViewerRendererPluginInput> | null = null;

async function loadRenderers(): Promise<FileViewerRendererPluginInput> {
  if (!renderersPromise) {
    renderersPromise = (async () => {
      const [pdf, word, spreadsheet, pptx, archive, image, text] = await Promise.all([
        import('@file-viewer/renderer-pdf'),
        import('@file-viewer/renderer-word'),
        import('@file-viewer/renderer-spreadsheet'),
        import('@file-viewer/renderer-pptx'),
        import('@file-viewer/renderer-archive'),
        import('@file-viewer/renderer-image'),
        import('@file-viewer/renderer-text'),
      ]);
      return [
        pdf.pdfRenderer,
        word.wordRenderer,
        spreadsheet.spreadsheetRenderer,
        pptx.pptxRenderer,
        archive.archiveRenderer,
        image.imageRenderer,
        text.textRenderer,
      ];
    })();
  }
  return renderersPromise;
}

async function loadMountViewer(): Promise<MountViewerFn> {
  if (!mountViewerPromise) {
    mountViewerPromise = import('@file-viewer/web').then((m) => m.mountViewer as MountViewerFn);
  }
  return mountViewerPromise;
}

/** 构建指向本站静态资源的 File Viewer options。 */
export async function buildFileViewerOptions(): Promise<FileViewerOptions> {
  const renderers = await loadRenderers();
  // 用绝对地址，避免 Worker / WASM 相对路径解析失败
  const origin = typeof window !== 'undefined' ? window.location.origin : '';
  const base = `${origin}${FILE_VIEWER_ASSET_BASE}`;
  return {
    locale: 'zh-CN',
    theme: 'light',
    rendererMode: 'replace',
    builtinRenderers: 'none',
    autoRenderers: false,
    renderers,
    pdf: {
      assetBaseUrl: base,
      workerUrl: `${base}vendor/pdf/pdf.worker.mjs`,
      cMapUrl: `${base}vendor/pdf/cmaps/`,
      wasmUrl: `${base}vendor/pdf/wasm/`,
      standardFontDataUrl: `${base}vendor/pdf/standard_fonts/`,
      cjkFontFallbackPath: `${base}vendor/pdf/fonts/`,
    },
    archive: {
      workerUrl: `${base}vendor/libarchive/worker-bundle.js`,
      wasmUrl: `${base}vendor/libarchive/libarchive.wasm`,
      cache: true,
    },
    docx: {
      workerUrl: `${base}vendor/docx/docx.worker.js`,
      workerJsZipUrl: `${base}vendor/docx/jszip.min.js`,
    },
    presentation: {
      workerUrl: `${base}vendor/pptx/pptx.worker.js`,
    },
    spreadsheet: {
      workerUrl: `${base}vendor/xlsx/sheet.worker.js`,
    },
    text: {
      lineNumbers: true,
      wrapLongLines: true,
    },
  };
}

export async function getMountViewer(): Promise<MountViewerFn> {
  return loadMountViewer();
}
