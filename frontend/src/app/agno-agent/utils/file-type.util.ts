/**
 * 文件类型判断与视频帧提取工具
 *
 * 单点维护：所有文件类型判断和视频预览逻辑集中于此，
 * 消费方包括 AgentWsStreamService、AgentChatInputRefService 等。
 */

/** 视频文件扩展名白名单 */
const VIDEO_EXTENSIONS = ['.mp4', '.webm', '.wmv', '.flv', '.mov', '.qt', '.mpeg', '.mpg', '.3gp', '.3gpp'] as const;

/** 文本文件扩展名正则 */
const TEXT_FILE_REGEX = /\.(txt|log|md|json|xml|yml|yaml|csv|ini|cfg|conf|plain)$/i;

/**
 * 判断文件是否为视频类型
 * @param mimeType MIME type（如 'video/mp4'）
 * @param fileName 文件名（用于扩展名兜底判断）
 */
export function isVideoFile(mimeType: string, fileName: string): boolean {
  if (mimeType.startsWith('video/')) return true;
  const lowerName = fileName.toLowerCase();
  return VIDEO_EXTENSIONS.some((ext) => lowerName.endsWith(ext));
}

/**
 * 判断文件是否为纯文本类型
 * @param mimeType MIME type（如 'text/plain'）
 * @param fileName 文件名（用于扩展名兜底判断）
 */
export function isTxtFile(mimeType: string, fileName: string): boolean {
  if (mimeType.startsWith('text/')) return true;
  return TEXT_FILE_REGEX.test(fileName);
}

/**
 * 从视频文件提取第一帧作为预览图（data URL）
 *
 * 实现方式：创建临时 <video> + <canvas>，跳转到 0.1s 处截帧。
 * 超时 5s 返回 undefined，任何异常静默降级。
 *
 * @param file 视频 File 对象
 * @returns data URL (JPEG, quality 0.8) 或 undefined
 */
export function extractVideoFrame(file: File): Promise<string | undefined> {
  return new Promise((resolve) => {
    const video = document.createElement('video');
    const canvas = document.createElement('canvas');
    const ctx = canvas.getContext('2d');
    let objectUrl: string | null = null;
    let timeoutId: number | null = null;

    const cleanup = () => {
      if (objectUrl) {
        URL.revokeObjectURL(objectUrl);
        objectUrl = null;
      }
      if (timeoutId !== null) {
        clearTimeout(timeoutId);
      }
      video.src = '';
      video.load();
    };

    if (!ctx) {
      resolve(undefined);
      return;
    }

    video.preload = 'metadata';
    video.muted = true;
    video.playsInline = true;
    video.crossOrigin = 'anonymous';

    video.onloadedmetadata = () => {
      if (video.videoWidth > 0 && video.videoHeight > 0) {
        video.currentTime = 0.1;
      } else {
        cleanup();
        resolve(undefined);
      }
    };

    video.onseeked = () => {
      try {
        if (video.videoWidth > 0 && video.videoHeight > 0) {
          canvas.width = video.videoWidth;
          canvas.height = video.videoHeight;
          ctx.drawImage(video, 0, 0, canvas.width, canvas.height);
          const dataUrl = canvas.toDataURL('image/jpeg', 0.8);
          cleanup();
          resolve(dataUrl);
        } else {
          cleanup();
          resolve(undefined);
        }
      } catch (error) {
        cleanup();
        resolve(undefined);
      }
    };

    video.onerror = () => {
      cleanup();
      resolve(undefined);
    };

    timeoutId = window.setTimeout(() => {
      cleanup();
      resolve(undefined);
    }, 5000);

    try {
      objectUrl = URL.createObjectURL(file);
      video.src = objectUrl;
      video.load();
    } catch (error) {
      cleanup();
      resolve(undefined);
    }
  });
}
