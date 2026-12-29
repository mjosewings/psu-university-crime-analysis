import { useCallback } from 'react'
import {
  fetchQualityIssues,
  fetchQualitySummary,
  fetchQuarantinedRecord,
  fetchQuarantinedRecords,
  updateQuarantineReview,
} from '../api/client'
import type {
  QualityIssueParams,
  QuarantineParams,
  QuarantineReviewUpdate,
} from '../types/api'
import { useApiMutation, useApiResource } from './useApiResource'

export function useQualitySummary() {
  const request = useCallback(() => fetchQualitySummary(), [])
  return useApiResource(request)
}

export function useQuarantinedRecords(params: QuarantineParams = {}) {
  const { status, run_id, limit, offset } = params
  const request = useCallback(
    () => fetchQuarantinedRecords({ status, run_id, limit, offset }),
    [status, run_id, limit, offset],
  )
  return useApiResource(request)
}

export function useQuarantinedRecord(quarantineId: number | null) {
  const request = useCallback(
    () => quarantineId === null ? Promise.resolve(null) : fetchQuarantinedRecord(quarantineId),
    [quarantineId],
  )
  return useApiResource(request)
}

export function useQualityIssues(params: QualityIssueParams = {}) {
  const { severity, resolved, run_id, limit, offset } = params
  const request = useCallback(
    () => fetchQualityIssues({ severity, resolved, run_id, limit, offset }),
    [severity, resolved, run_id, limit, offset],
  )
  return useApiResource(request)
}

export function useUpdateQuarantineReview() {
  const mutation = useCallback(
    ({ quarantineId, update }: { quarantineId: number; update: QuarantineReviewUpdate }) =>
      updateQuarantineReview(quarantineId, update),
    [],
  )
  return useApiMutation(mutation)
}