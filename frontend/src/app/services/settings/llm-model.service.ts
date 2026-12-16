import { Injectable } from '@angular/core';
import { Observable, of } from 'rxjs';
import { catchError, map } from 'rxjs/operators';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from 'src/environments/environment';

const LOBE_ICON_CDN = 'https://cdn.jsdelivr.net/npm/@lobehub/icons-static-webp@latest/light';

export interface LlmModel {
  id: string;
  name: string;
  iconUrl: string;
}

/**
 * 根据模型名称匹配 lobe-icons 图标 URL。
 * 匹配逻辑：对模型名称做关键字模糊匹配，优先匹配彩色版本。
 * 无法匹配时返回空字符串（UI 侧展示默认占位）。
 */
export function resolveModelIconUrl(name: string): string {
  const n = name.toLowerCase();

  // 关键字 → lobe-icons 图标 key 映射表（按优先级排序，越具体越靠前）
  const rules: [string | RegExp, string][] = [
    // OpenAI 系列
    [/gpt|o1|o3|o4|chatgpt|openai/, 'openai'],
    // Claude / Anthropic
    [/claude/, 'claude-color'],
    [/anthropic/, 'anthropic'],
    // Gemini / Google
    [/gemini/, 'gemini-color'],
    [/gemma/, 'gemma-color'],
    [/google/, 'google-color'],
    // DeepSeek
    [/deepseek/, 'deepseek-color'],
    // Qwen / 通义千问
    [/qwen|通义|千问/, 'qwen-color'],
    // Kimi / Moonshot
    [/kimi|moonshot/, 'kimi'],
    // GLM / ChatGLM / 智谱
    [/chatglm|glm/, 'chatglm-color'],
    [/zhipu|智谱/, 'zhipu-color'],
    // Doubao / 豆包 (ByteDance)
    [/doubao|豆包/, 'doubao-color'],
    [/bytedance|字节/, 'bytedance-color'],
    // Meta / LLaMA
    [/llama|meta/, 'meta-color'],
    // Mistral
    [/mistral|mixtral/, 'mistral-color'],
    // Grok / xAI
    [/grok|xai/, 'grok'],
    // Baidu / 文心
    [/ernie|wenxin|文心|百度/, 'baidu-color'],
    // Minimax
    [/minimax/, 'minimax-color'],
    // Hunyuan / 腾讯
    [/hunyuan|混元/, 'hunyuan-color'],
    // Spark / 星火 (iFlytek)
    [/spark|星火|科大讯飞|iflytek/, 'spark-color'],
    // Yi / 零一万物
    [/yi-|零一/, 'yi-color'],
    // Baichuan / 百川
    [/baichuan|百川/, 'baichuan-color'],
    // Perplexity
    [/perplexity/, 'perplexity-color'],
    // Cohere
    [/cohere|command/, 'cohere-color'],
    // Groq
    [/groq/, 'groq'],
    // Ollama
    [/ollama/, 'ollama'],
    // Azure / Microsoft
    [/azure/, 'azure-color'],
    [/microsoft/, 'microsoft-color'],
    // AWS Bedrock
    [/bedrock|aws/, 'bedrock-color'],
    // Hugging Face
    [/huggingface|hugging/, 'huggingface-color'],
    // Together AI
    [/together/, 'together-color'],
    // OpenRouter
    [/openrouter/, 'openrouter'],
    // Replicate
    [/replicate/, 'replicate'],
  ];

  for (const [pattern, key] of rules) {
    const matched = typeof pattern === 'string' ? n.includes(pattern) : pattern.test(n);
    if (matched) {
      return `${LOBE_ICON_CDN}/${key}.webp`;
    }
  }
  return '';
}

const llmListUrl = `${environment.serverHost}/api/llm-models`;

  
@Injectable({ providedIn: 'root' })
export class LlmModelService {
  constructor(private http: HttpClientService) {}

  /** 获取可用大模型列表，出错或为空时返回空数组 */
  getModels(): Observable<LlmModel[]> {
    return this.http.get(llmListUrl).pipe(
      map((res: { items?: unknown[] } | unknown[] | null | undefined) => this.parseModels(res)),
      catchError(() => of([]))
    );
  }

  private parseModels(res: { items?: unknown[] } | unknown[] | null | undefined): LlmModel[] {
    const items: unknown[] = Array.isArray(res) ? res : (res?.items ?? []);
    return items
      .map((item) => this.normalizeModel(item))
      .filter((m): m is LlmModel => !!m);
  }

  private normalizeModel(raw: unknown): LlmModel | null {
    if (!raw || typeof raw !== 'object') return null;
    const item = raw as Record<string, unknown>;
    const id = String(item['id'] ?? '').trim();
    const name = String(item['name'] ?? '').trim();
    if (!id || !name) return null;
    return { id, name, iconUrl: resolveModelIconUrl(name) };
  }
}
