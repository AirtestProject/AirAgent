import {
  AfterViewInit,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ElementRef,
  Input,
  OnChanges,
  OnDestroy,
  SimpleChanges,
  ViewChild,
} from '@angular/core';
import {
  FILE_VIEWER_SIZE_EXCEEDED_MESSAGE,
  isFileViewerSizeExceeded,
} from '@domain/file-viewer';
import { buildFileViewerOptions, getMountViewer } from './file-viewer-loader';

/** S3 预签名直链下载超时（13MB 级文件正常应数秒内完成） */
const FILE_FETCH_TIMEOUT_MS = 60_000;
/** 下载进度停滞判定：超过该时间无新字节则中止 */
const FILE_FETCH_STALL_MS = 15_000;

/**
 * File Viewer 包装：按需动态加载 PDF / Word / Excel / PPTX / 压缩包引擎。
 * 自行 fetch 文件为 buffer 再交给引擎，便于超时/跨域报错，避免重复挂载把请求掐死。
 */
@Component({
  selector: 'app-resource-preview-file-viewer',
  templateUrl: './resource-preview-file-viewer.component.html',
  styleUrls: ['./resource-preview-file-viewer.component.less'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ResourcePreviewFileViewerComponent implements OnChanges, AfterViewInit, OnDestroy {
  @Input() url: string | null = null;
  @Input() filename = '';
  /** 来自 s3-browser/file 等接口的字节大小；有值且超限时跳过下载 */
  @Input() size: number | null = null;

  @ViewChild('host', { static: true }) hostRef!: ElementRef<HTMLDivElement>;

  loading = true;
  loadingText = '正在加载预览…';
  error = '';

  private viewReady = false;
  private mountSeq = 0;
  private mountedKey = '';
  private fetchAbort: AbortController | null = null;
  private controller: { destroy: () => void; load: (opts: unknown) => Promise<void> } | null = null;

  constructor(private readonly cdr: ChangeDetectorRef) {}

  ngOnChanges(changes: SimpleChanges): void {
    if ((changes['url'] || changes['filename'] || changes['size']) && this.viewReady) {
      void this.remount();
    }
  }

  ngAfterViewInit(): void {
    this.viewReady = true;
    void this.remount();
  }

  ngOnDestroy(): void {
    this.mountSeq++;
    this.abortFetch();
    this.destroyController();
  }

  private abortFetch(): void {
    try {
      this.fetchAbort?.abort();
    } catch {
      // ignore
    }
    this.fetchAbort = null;
  }

  private destroyController(): void {
    try {
      this.controller?.destroy();
    } catch {
      // ignore
    }
    this.controller = null;
  }

  private sourceKey(url: string, filename: string, size: number | null | undefined): string {
    return `${url}\0${filename}\0${size ?? ''}`;
  }

  private setLoadingDone(): void {
    this.loading = false;
    this.cdr.markForCheck();
  }

  private setError(message: string): void {
    this.error = message || '文件预览失败';
    this.loading = false;
    this.cdr.markForCheck();
  }

  private formatFetchError(err: unknown): string {
    if (err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError') {
      return '下载超时或进度停滞，请检查网络后重试（预览应走 S3 签名链接，而非 file 元数据接口）';
    }
    const msg = err instanceof Error ? err.message : String(err || '');
    if (/failed to fetch|networkerror|load failed/i.test(msg)) {
      return '文件下载失败（可能是跨域 CORS 或网络异常），请检查 S3 桶 CORS 后重试';
    }
    return msg || '文件下载失败';
  }

  private async fetchBuffer(
    url: string,
    signal: AbortSignal,
    onProgress: (loaded: number, total: number | null) => void
  ): Promise<ArrayBuffer> {
    // 误用 /s3-browser/file 当下载地址时会极慢甚至挂死，直接拒绝
    if (/\/agent\/s3-browser\/file(\?|$)/i.test(url)) {
      throw new Error('预览地址无效：请使用签名下载链接，而不是 file 元数据接口');
    }

    let lastProgressAt = Date.now();
    const timeout = window.setTimeout(() => {
      try {
        this.fetchAbort?.abort();
      } catch {
        // ignore
      }
    }, FILE_FETCH_TIMEOUT_MS);

    const stallTimer = window.setInterval(() => {
      if (Date.now() - lastProgressAt < FILE_FETCH_STALL_MS) return;
      try {
        this.fetchAbort?.abort();
      } catch {
        // ignore
      }
    }, 1000);

    try {
      const response = await fetch(url, {
        method: 'GET',
        mode: 'cors',
        credentials: 'omit',
        cache: 'no-store',
        signal,
      });
      if (!response.ok) {
        throw new Error(`下载失败：HTTP ${response.status}`);
      }

      const totalHeader = response.headers.get('content-length');
      const headerTotal = totalHeader ? Number(totalHeader) : NaN;
      const knownSize =
        typeof this.size === 'number' && Number.isFinite(this.size) && this.size > 0
          ? this.size
          : null;
      const total =
        Number.isFinite(headerTotal) && headerTotal > 0 ? headerTotal : knownSize;

      const bumpProgress = (loaded: number) => {
        lastProgressAt = Date.now();
        onProgress(loaded, total);
      };

      if (!response.body || typeof response.body.getReader !== 'function') {
        const buffer = await response.arrayBuffer();
        bumpProgress(buffer.byteLength);
        return buffer;
      }

      const reader = response.body.getReader();
      const chunks: Uint8Array[] = [];
      let loaded = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value?.byteLength) {
          chunks.push(value);
          loaded += value.byteLength;
          bumpProgress(loaded);
        }
      }

      const merged = new Uint8Array(loaded);
      let offset = 0;
      for (const chunk of chunks) {
        merged.set(chunk, offset);
        offset += chunk.byteLength;
      }
      return merged.buffer.slice(merged.byteOffset, merged.byteOffset + merged.byteLength);
    } finally {
      window.clearTimeout(timeout);
      window.clearInterval(stallTimer);
    }
  }

  private async remount(): Promise<void> {
    const url = (this.url || '').trim();
    const filename = (this.filename || 'file').trim() || 'file';
    const size = this.size;
    const key = this.sourceKey(url, filename, size);

    // 同源同文件不重复挂载，避免把进行中的下载 abort 掉
    if (key && key === this.mountedKey && (this.controller || this.loading) && !this.error) {
      return;
    }

    const seq = ++this.mountSeq;
    this.mountedKey = key;
    this.loading = true;
    this.loadingText = '正在准备预览…';
    this.error = '';
    this.cdr.markForCheck();
    this.abortFetch();
    this.destroyController();

    const host = this.hostRef?.nativeElement;
    if (host) {
      host.replaceChildren();
    }

    if (isFileViewerSizeExceeded(size)) {
      this.mountedKey = '';
      this.setError(FILE_VIEWER_SIZE_EXCEEDED_MESSAGE);
      return;
    }

    if (!url) {
      this.mountedKey = '';
      this.setError('缺少文件地址，无法预览');
      return;
    }

    if (!host) {
      this.mountedKey = '';
      this.setError('预览容器未就绪');
      return;
    }

    const fetchAbort = new AbortController();
    this.fetchAbort = fetchAbort;

    try {
      // 引擎加载与文件下载并行，避免「先下引擎再下 S3」拉长体感
      const enginesPromise = Promise.all([getMountViewer(), buildFileViewerOptions()]);
      const bufferPromise = this.fetchBuffer(url, fetchAbort.signal, (loaded, total) => {
        if (seq !== this.mountSeq) return;
        if (total && total > 0) {
          const pct = Math.min(99, Math.round((loaded / total) * 100));
          this.loadingText = `正在下载文件… ${pct}%`;
        } else {
          const mb = (loaded / (1024 * 1024)).toFixed(1);
          this.loadingText = `正在下载文件… ${mb} MB`;
        }
        this.cdr.markForCheck();
      });

      const [[mountViewer, options], buffer] = await Promise.all([enginesPromise, bufferPromise]);
      if (seq !== this.mountSeq) return;

      // 拷贝一份给 File，避免 Worker 转移 ArrayBuffer 后 byteLength 变 0，
      // 进而触发 File Viewer 再按 url 二次下载。
      const stableBuffer = buffer.slice(0);
      const localFile = new File([stableBuffer], filename, {
        type: 'application/octet-stream',
      });

      this.loadingText = '正在解析文件…';
      this.cdr.markForCheck();

      this.controller = mountViewer(
        host,
        {
          // 优先用本地 File；不把预签名 url 交给默认 fetch 路径
          file: localFile,
          buffer: stableBuffer,
          filename,
          size: localFile.size,
          options,
          onEvent: (event) => {
            if (seq !== this.mountSeq) return;
            if (event.type === 'load-complete') {
              this.error = '';
              this.setLoadingDone();
            }
          },
          onStateChange: (state) => {
            if (seq !== this.mountSeq) return;
            if (state.error) {
              const err = state.error;
              if (err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError') {
                return;
              }
              this.mountedKey = '';
              this.setError(err instanceof Error ? err.message : String(err || '文件预览失败'));
              return;
            }
            if (state.ready && !state.loading) {
              this.error = '';
              this.setLoadingDone();
            }
          },
        },
        {
          // 任何内部「按 url 再下一次」都回落到已下载的本地文件
          fetchFile: async () => localFile,
          onError: (err) => {
            if (seq !== this.mountSeq) return;
            if (err && typeof err === 'object' && (err as { name?: string }).name === 'AbortError') {
              return;
            }
            this.mountedKey = '';
            this.setError(err instanceof Error ? err.message : String(err || '文件预览失败'));
          },
        }
      );
    } catch (e) {
      if (seq !== this.mountSeq) return;
      if (e && typeof e === 'object' && (e as { name?: string }).name === 'AbortError') {
        // 被更新的预览打断时不打扰
        if (this.fetchAbort?.signal.aborted && seq === this.mountSeq) {
          this.mountedKey = '';
          this.setError(this.formatFetchError(e));
        }
        return;
      }
      console.error('[FileViewer]', e);
      this.mountedKey = '';
      this.setError(this.formatFetchError(e));
    } finally {
      if (this.fetchAbort === fetchAbort) {
        this.fetchAbort = null;
      }
    }
  }
}
