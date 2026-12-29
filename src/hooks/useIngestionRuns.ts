import { useCallback } from 'react'
import { fetchIngestionRun, fetchIngestionRuns } from '../api/client'
import { useApiResource } from './useApiResource'

export function useIngestionRuns(limit = 20) {
  const request = useCallback(() => fetchIngestionRuns(limit), [limit])
  return useApiResource(request)
}

export function useIngestionRun(runId: number | null) {
  const request = useCallback(
    () => runId === null ? Promise.resolve(null) : fetchIngestionRun(runId),
    [runId],
  )
  return useApiResource(request)
}