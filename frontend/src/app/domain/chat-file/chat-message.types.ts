/** 聊天消息附件（预览 / 气泡 / 资源窗共用） */
export interface ChatMessageFile {
  name: string;
  size: number;
  type: string;
  url?: string;
  preview?: string;
  content?: string;
}
