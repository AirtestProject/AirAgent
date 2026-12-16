import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { HttpClientService } from '../core/httpClient.service';
import { environment } from '../../../environments/environment';

/** 单项 token 权重 */
export interface PricingWeight {
  weight: number | null;
}

/** 固定定价 */
export interface FixedPricing {
  type: 'fixed';
  inputTokens: PricingWeight;
  outputTokens: PricingWeight;
  cacheReadTokens: PricingWeight;
  cacheWriteTokens1h: PricingWeight;
  cacheWriteTokens5m: PricingWeight;
}

/** 阶梯定价 - 单层 */
export interface TieredPricingTier {
  upTo: number | null;
  inputTokens: PricingWeight;
  outputTokens: PricingWeight;
  cacheReadTokens: PricingWeight;
  cacheWriteTokens: PricingWeight;
}

/** 阶梯定价 */
export interface TieredPricing {
  type: 'tiered';
  policy: string;
  tiers: TieredPricingTier[];
}

export type Pricing = FixedPricing | TieredPricing;

/** ModelPricing 记录 */
export interface ModelPricing {
  id: number;
  modelName: string;
  pricing: Pricing;
  isActive: boolean;
  deleted: boolean;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

/** 列表查询参数 */
export interface ModelPricingQuery {
  modelName?: string;
  isActive?: boolean;
  limit?: number;
  offset?: number;
}

/** 分页响应 */
export interface ModelPricingListResponse {
  count: number;
  next: string | null;
  previous: string | null;
  results: ModelPricing[];
}

@Injectable({ providedIn: 'root' })
export class ModelPricingService {
  private readonly baseUrl = `${environment.serverHost}/api/model-pricing`;

  constructor(private http: HttpClientService) {}

  /** 获取列表（limit/offset 分页） */
  list(query?: ModelPricingQuery): Observable<ModelPricingListResponse> {
    const params: Record<string, string> = {};
    if (query?.modelName) params['modelName'] = query.modelName;
    if (query?.isActive !== undefined) params['isActive'] = String(query.isActive);
    if (query?.limit !== undefined) params['limit'] = String(query.limit);
    if (query?.offset !== undefined) params['offset'] = String(query.offset);
    return this.http.get(this.baseUrl, params);
  }

  /** 获取详情 */
  detail(id: number): Observable<ModelPricing> {
    return this.http.get(`${this.baseUrl}/${id}`);
  }

  /** 创建 */
  create(data: { modelName: string; pricing: Pricing; isActive?: boolean }): Observable<ModelPricing> {
    return this.http.post(this.baseUrl, data);
  }

  /** 更新 */
  update(id: number, data: Partial<{ modelName: string; pricing: Pricing; isActive: boolean }>): Observable<ModelPricing> {
    return this.http.patch(`${this.baseUrl}/${id}`, data);
  }

  /** 删除（软删） */
  remove(id: number): Observable<unknown> {
    return this.http.delete(`${this.baseUrl}/${id}`);
  }

  /** 从 LLM 接口同步价格 */
  syncFromLlm(modelName: string): Observable<unknown> {
    return this.http.get(`${this.baseUrl}/sync`, { modelName });
  }
}
