import { useEffect, useMemo, useState } from 'react'
import { fetchIncidentData } from '../api/client'
import type { Incident, IncidentDataset } from '../types/incident'

const DAY_NAMES = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']
const TIME_BLOCKS = ['Night', 'Morning', 'Afternoon', 'Evening']

function timeBlockForHour(hour: number): number {
  if (hour < 6) return 0 // Night: 12a-6a
  if (hour < 12) return 1 // Morning: 6a-12p
  if (hour < 18) return 2 // Afternoon: 12p-6p
  return 3 // Evening: 6p-12a
}

function dayIndexMonFirst(jsDay: number): number {
  return (jsDay + 6) % 7 // JS getDay() is 0=Sun; shift so 0=Mon
}

export function useIncidents(campus: string, days = 30) {
  const [dataset, setDataset] = useState<IncidentDataset | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    setLoading(true)
    fetchIncidentData()
      .then((d) => {
        if (!cancelled) setDataset(d)
      })
      .catch((e) => {
        if (!cancelled) setError(e.message ?? 'Failed to load data')
      })
      .finally(() => {
        if (!cancelled) setLoading(false)
      })
    return () => {
      cancelled = true
    }
  }, [])

  const filtered: Incident[] = useMemo(() => {
    if (!dataset) return []
    const cutoff = Date.now() - days * 24 * 60 * 60 * 1000
    return dataset.incidents.filter((i) => {
      const inCampus = campus === 'All campuses' || i.campus === campus
      const inWindow = new Date(i.occurred_at).getTime() >= cutoff
      return inCampus && inWindow
    })
  }, [dataset, campus, days])

  const trend = useMemo(() => {
    const byDay = new Map<string, number>()
    for (let i = days - 1; i >= 0; i--) {
      const d = new Date()
      d.setDate(d.getDate() - i)
      byDay.set(d.toISOString().slice(0, 10), 0)
    }
    filtered.forEach((incident) => {
      const key = incident.occurred_at.slice(0, 10)
      if (byDay.has(key)) byDay.set(key, (byDay.get(key) ?? 0) + 1)
    })
    return Array.from(byDay.entries()).map(([date, count]) => ({ date, count }))
  }, [filtered, days])

  const byOffense = useMemo(() => {
    const counts = new Map<string, number>()
    filtered.forEach((i) => counts.set(i.offense, (counts.get(i.offense) ?? 0) + 1))
    return Array.from(counts.entries())
      .map(([offense, count]) => ({ offense, count }))
      .sort((a, b) => b.count - a.count)
  }, [filtered])

  const byCampus = useMemo(() => {
    if (!dataset) return []
    const counts = new Map<string, number>()
    dataset.campuses.forEach((c) => counts.set(c, 0))
    const cutoff = Date.now() - days * 24 * 60 * 60 * 1000
    dataset.incidents
      .filter((i) => new Date(i.occurred_at).getTime() >= cutoff)
      .forEach((i) => counts.set(i.campus, (counts.get(i.campus) ?? 0) + 1))
    return Array.from(counts.entries())
      .map(([name, count]) => ({ name, count }))
      .sort((a, b) => b.count - a.count)
  }, [dataset, days])

  const heatmap = useMemo(() => {
    const grid = DAY_NAMES.map(() => TIME_BLOCKS.map(() => 0))
    filtered.forEach((i) => {
      const d = new Date(i.occurred_at)
      const dayIdx = dayIndexMonFirst(d.getDay())
      const blockIdx = timeBlockForHour(d.getHours())
      grid[dayIdx][blockIdx] += 1
    })
    return grid
  }, [filtered])

  const recent = useMemo(
    () =>
      [...filtered]
        .sort((a, b) => new Date(b.occurred_at).getTime() - new Date(a.occurred_at).getTime())
        .slice(0, 6),
    [filtered],
  )

  const kpis = useMemo(() => {
    const total = filtered.length
    const avgPerDay = total / days
    const topOffense = byOffense[0]?.offense ?? '—'
    const firstHalf = trend.slice(0, Math.floor(trend.length / 2)).reduce((s, t) => s + t.count, 0)
    const secondHalf = trend.slice(Math.floor(trend.length / 2)).reduce((s, t) => s + t.count, 0)
    const delta = secondHalf - firstHalf
    return { total, avgPerDay, topOffense, delta }
  }, [filtered, days, byOffense, trend])

  return {
    loading,
    error,
    campuses: dataset?.campuses ?? [],
    filtered,
    trend,
    byOffense,
    byCampus,
    heatmap,
    recent,
    kpis,
    dayNames: DAY_NAMES,
    timeBlocks: TIME_BLOCKS,
  }
}
