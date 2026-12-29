import { useCallback } from 'react'
import { fetchOverview } from '../api/client'
import { useApiResource } from './useApiResource'

export function useOverview() {
  const request = useCallback(() => fetchOverview(), [])
  return useApiResource(request)
}