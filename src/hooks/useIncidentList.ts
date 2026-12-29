import { useCallback } from 'react'
import { fetchIncidents } from '../api/client'
import type { IncidentListParams } from '../types/api'
import { useApiResource } from './useApiResource'

export function useIncidentList(params: IncidentListParams = {}) {
  const { campus_id, start_date, end_date, search, limit, offset } = params
  const request = useCallback(
    () => fetchIncidents({ campus_id, start_date, end_date, search, limit, offset }),
    [campus_id, start_date, end_date, search, limit, offset],
  )
  return useApiResource(request)
}