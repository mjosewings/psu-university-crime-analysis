import { useCallback, useEffect, useState } from 'react'
import { ApiError } from '../api/client'

export function toApiError(error: unknown): ApiError {
  if (error instanceof ApiError) return error
  if (error instanceof Error) return new ApiError(error.message, 'REQUEST_ERROR', null)
  return new ApiError('Something went wrong. Please try again.', 'REQUEST_ERROR', null)
}

export function useApiResource<T>(request: () => Promise<T>) {
  const [data, setData] = useState<T | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<ApiError | null>(null)
  const [refreshVersion, setRefreshVersion] = useState(0)

  useEffect(() => {
    let active = true
    setLoading(true)
    setError(null)

    request()
      .then((result) => {
        if (active) setData(result)
      })
      .catch((cause: unknown) => {
        if (active) setError(toApiError(cause))
      })
      .finally(() => {
        if (active) setLoading(false)
      })

    return () => {
      active = false
    }
  }, [request, refreshVersion])

  const refresh = useCallback(() => setRefreshVersion((version) => version + 1), [])
  return { data, loading, error, refresh }
}

export function useApiMutation<Args, Result>(mutation: (args: Args) => Promise<Result>) {
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<ApiError | null>(null)

  const mutate = useCallback(async (args: Args) => {
    setLoading(true)
    setError(null)
    try {
      return await mutation(args)
    } catch (cause) {
      const apiError = toApiError(cause)
      setError(apiError)
      throw apiError
    } finally {
      setLoading(false)
    }
  }, [mutation])

  return { mutate, loading, error }
}