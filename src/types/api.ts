import type { IncidentRecord } from './incident'

export interface ApiErrorEnvelope {
  error?: {
    code?: string
    message?: string
    details?: unknown
  }
}

export interface DataResponse<T> {
  total: number
  data: T[]
}

export interface PaginatedResponse<T> extends DataResponse<T> {
  limit: number
  offset: number
}

export interface IncidentListParams {
  campus_id?: number
  start_date?: string
  end_date?: string
  search?: string
  limit?: number
  offset?: number
}

export interface OverviewResponse {
  total_incidents: number
  incidents_last_30_days: number
  active_campuses: number
  campus_breakdown: CampusAnalyticsItem[]
  monthly_trend: Array<{ month: string; incident_count: number }>
  top_offenses: OffenseAnalyticsItem[]
}

export interface Campus {
  campus_id: number
  campus_name: string
  is_active: boolean
  incident_count: number
  created_at?: string | null
}

export interface CampusAnalyticsItem {
  campus_id: number
  campus_name: string
  incident_count: number
}

export interface OffenseAnalyticsItem {
  offense_code: string
  offense_description: string | null
  incident_count: number
}

export interface TrendAnalyticsItem {
  period: string
  incident_count: number
}

export interface AnalyticsParams {
  campus_id?: number
  start_date?: string
  end_date?: string
}

export interface DateRange {
  start_date: string
  end_date: string
}

export interface QualitySummary {
  latest_run_id: number | null
  latest_run_rejected: number
  statuses: {
    pending: number
    reviewed: number
    resolved: number
  }
  issue_categories: Array<{
    code: string
    label: string
    count: number
  }>
}

export type QuarantineStatus = 'pending' | 'reviewed' | 'resolved'

export interface QuarantineRecord {
  quarantine_id: number
  run_id: number
  source_record_key: string
  incident_number: string | null
  raw_source_payload: Record<string, unknown>
  normalized_payload: Record<string, unknown>
  issue_codes: unknown[]
  status: QuarantineStatus
  created_at: string
  reviewed_at: string | null
  review_notes: string | null
}

export interface QuarantineParams {
  status?: QuarantineStatus
  run_id?: number
  limit?: number
  offset?: number
}

export interface QuarantineReviewUpdate {
  status: QuarantineStatus
  review_notes?: string | null
}

export interface QualityIssue {
  issue_id: number
  run_id: number
  incident_id: number | null
  field_name: string | null
  issue_code: string
  severity: 'info' | 'warning' | 'error'
  details: string
  resolved_at: string | null
  created_at: string
}

export interface QualityIssueParams {
  severity?: QualityIssue['severity']
  resolved?: boolean
  run_id?: number
  limit?: number
  offset?: number
}

export interface IngestionRun {
  run_id: number
  started_at: string
  finished_at: string | null
  status: string
  source_url?: string | null
  lookback_days?: number | null
  fetched_count?: number
  inserted_count?: number
  updated_count?: number
  unchanged_count?: number
  skipped_count?: number
  page_count?: number
  records_fetched?: number
  records_inserted?: number
  records_updated?: number
  records_unchanged?: number
  records_skipped?: number
  pages_fetched?: number
  error_message?: string | null
}

export type IncidentListResponse = PaginatedResponse<IncidentRecord>