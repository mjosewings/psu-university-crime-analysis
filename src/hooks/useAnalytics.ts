import { useCallback } from 'react'
import {
  fetchCampusAnalytics,
  fetchOffenseAnalytics,
  fetchTrendAnalytics,
} from '../api/client'
import type { AnalyticsParams } from '../types/api'
import { useApiResource } from './useApiResource'

export function useCampusAnalytics(params: AnalyticsParams = {}) {
  const { campus_id, start_date, end_date } = params
  const request = useCallback(
    () => fetchCampusAnalytics({ campus_id, start_date, end_date }),
    [campus_id, start_date, end_date],
  )
  return useApiResource(request)
}

export function useOffenseAnalytics(params: AnalyticsParams & { limit?: number } = {}) {
  const { campus_id, start_date, end_date, limit } = params
  const request = useCallback(
    () => fetchOffenseAnalytics({ campus_id, start_date, end_date, limit }),
    [campus_id, start_date, end_date, limit],
  )
  return useApiResource(request)
}

export function useTrendAnalytics(params: AnalyticsParams & { interval?: 'day' | 'month' } = {}) {
  const { campus_id, start_date, end_date, interval } = params
  const request = useCallback(
    () => fetchTrendAnalytics({ campus_id, start_date, end_date, interval }),
    [campus_id, start_date, end_date, interval],
  )
  return useApiResource(request)
}