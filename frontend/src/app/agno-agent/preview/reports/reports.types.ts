import { TaskTabsPreviewItem } from '../../../services/preview/resource-preview.service';

export interface WorkspaceFileEntry {
  filepath: string;
  source?: string;
  type?: string;
}

export type LogReportTaskBlock = {
  id: string;
  type: 'markdown' | 'reasoning' | 'toolCall' | 'workspaceFiles' | 'steer';
  content?: string;
  /** reasoning：该窗口仍在流式写入 */
  streaming?: boolean;
  /** reasoning：是否展开全文 */
  expanded?: boolean;
  toolCall?: NonNullable<TaskTabsPreviewItem['toolCalls']>[number];
  toolCallStrippedResult?: string;
  workspaceFiles?: WorkspaceFileEntry[];
  steer?: {
    messages: string[];
    startIndex: number;
    createdAt: number;
  };
};
