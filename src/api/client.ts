import type {
  AnalyticsParams,
  ApiErrorEnvelope,
  Campus,
  CampusAnalyticsItem,
  DataResponse,
  IncidentListParams,
  IncidentListResponse,
  IngestionRun,
  OffenseAnalyticsItem,
  OverviewResponse,
  QualityIssue,
  QualityIssueParams,
  QualitySummary,
  QuarantineParams,
  QuarantineRecord,
  QuarantineReviewUpdate,
  TrendAnalyticsItem,
} from '../types/api'
import type { IncidentRecord } from '../types/incident'

export type { QualitySummary } from '../types/api'

const API_BASE_URL = (import.meta.env.VITE_API_URL || 'http://localhost:8000').replace(/\/+$/, '')

export class ApiError extends Error {
  constructor(
    message: string,
    readonly code: string,
    readonly status: number | null,
    readonly details?: unknown,
  ) {
    super(message)
    this.name = 'ApiError'
  }
}

function buildUrl(path: string, params?: object) {
  const query = new URLSearchParams()
  Object.entries(params ?? {}).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== '') query.set(key, String(value))
  })
  const queryString = query.toString()
  return `${API_BASE_URL}${path}${queryString ? `?${queryString}` : ''}`
}

async function request<T>(path: string, init?: RequestInit, params?: object): Promise<T> {
  let response: Response
  try {
    response = await fetch(buildUrl(path, params), init)
  } catch (error) {
    if (error instanceof Error && error.name === 'AbortError') throw error
    throw new ApiError(
      'Unable to reach the API. Check that the service is running and try again.',
      'NETWORK_ERROR',
      null,
    )
  }

  const body: unknown = await response.json().catch(() => null)
  if (!response.ok) {
    const apiError = (body as ApiErrorEnvelope | null)?.error
    throw new ApiError(
      apiError?.message || `The request failed (${response.status}).`,
      apiError?.code || `HTTP_${response.status}`,
      response.status,
      apiError?.details ?? body,
    )
  }
  if (body === null) {
    throw new ApiError('The API returned an invalid response.', 'INVALID_RESPONSE', response.status)
  }
  return body as T
}

export function fetchOverview(): Promise<OverviewResponse> {
  return request('/api/v1/overview/')
}

export function fetchIncidents(params: IncidentListParams = {}): Promise<IncidentListResponse> {
  return request('/api/v1/incidents/', undefined, params)
}

export function fetchCampuses(): Promise<DataResponse<Campus>> {
  return request('/api/v1/campuses/')
}

export function fetchCampusAnalytics(params: AnalyticsParams = {}): Promise<CampusAnalyticsItem[]> {
  return request('/api/v1/analytics/campuses', undefined, params)
}

export function fetchOffenseAnalytics(
  params: AnalyticsParams & { limit?: number } = {},
): Promise<OffenseAnalyticsItem[]> {
  return request('/api/v1/analytics/offenses', undefined, params)
}

export function fetchTrendAnalytics(params: AnalyticsParams & { interval?: 'day' | 'month' } = {}): Promise<TrendAnalyticsItem[]> {
  return request('/api/v1/analytics/trends', undefined, params)
}

export function fetchQualitySummary(): Promise<QualitySummary> {
  return request('/api/quality/summary')
}

export function fetchQuarantinedRecords(params: QuarantineParams = {}): Promise<DataResponse<QuarantineRecord>> {
  return request('/api/quality/quarantine', undefined, params)
}

export function fetchQuarantinedRecord(quarantineId: number): Promise<QuarantineRecord> {
  return request(`/api/quality/quarantine/${quarantineId}`)
}

export function fetchQualityIssues(params: QualityIssueParams = {}): Promise<DataResponse<QualityIssue>> {
  return request('/api/quality/issues', undefined, params)
}

export function updateQuarantineReview(
  quarantineId: number,
  update: QuarantineReviewUpdate,
): Promise<QuarantineRecord> {
  return request(`/api/quality/quarantine/${quarantineId}`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(update),
  })
}

export function fetchIngestionRuns(limit = 20): Promise<DataResponse<IngestionRun>> {
  return request('/api/v1/ingestion/runs', undefined, { limit })
}

export function fetchIngestionRun(runId: number): Promise<IngestionRun> {
  return request(`/api/v1/ingestion/runs/${runId}`)
}

export type { IncidentRecord }
