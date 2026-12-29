import type { IncidentDataset } from '../types/incident'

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

// For now this reads the static JSON your scraper produces (public/data/incidents.json).
// When you stand up the FastAPI service, swap this for:
//   const res = await fetch(`${import.meta.env.VITE_API_URL}/incidents`)
export async function fetchIncidentData(): Promise<IncidentDataset> {
  const res = await fetch('/data/incidents.json')
  if (!res.ok) {
    throw new Error(`Failed to load incident data: ${res.status}`)
  }
  return res.json()
}

export async function fetchQualitySummary(): Promise<QualitySummary> {
  const apiUrl = (import.meta.env.VITE_API_URL ?? 'http://localhost:8000').replace(/\/$/, '')
  const res = await fetch(`${apiUrl}/api/quality/summary`)
  if (!res.ok) {
    throw new Error(`Failed to load quality summary: ${res.status}`)
  }
  return res.json()
}
