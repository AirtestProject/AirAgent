/** HttpClientService.get 会将响应转为 camelCase */
export interface SessionAttachmentItem {
  sessionId?: string;
  runId?: string;
  url?: string;
  name?: string;
  fileType?: string;
  size?: number;
}
