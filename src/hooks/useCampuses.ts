import { useCallback } from 'react'
import { fetchCampuses } from '../api/client'
import { useApiResource } from './useApiResource'

export function useCampuses() {
  const request = useCallback(() => fetchCampuses(), [])
  return useApiResource(request)
}