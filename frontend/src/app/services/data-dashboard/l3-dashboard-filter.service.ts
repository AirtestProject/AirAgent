import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../../environments/environment';
import { HttpClientService } from '../core/httpClient.service';

export interface FilterUser {
  email: string;
  name: string;
}

export interface FilterPipelineName {
  pipelineName: string;
}

export interface PipelineFilter {
  pipelineNames: FilterPipelineName[];
  relatedUsers: FilterUser[];
}

@Injectable({ providedIn: 'root' })
export class L3DashboardFilterService {
  constructor(private http: HttpClientService) {}

  getFilters(department?: string | null, groupName?: string | null): Observable<PipelineFilter> {
    const params: Record<string, string> = {};
    if (department) params['department'] = department;
    if (groupName) params['groupName'] = groupName;
    return this.http.get(`${environment.serverHost}/evaluate/l3/dashboard/filters`, params) as Observable<PipelineFilter>;
  }
}
