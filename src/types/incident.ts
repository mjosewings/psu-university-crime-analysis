export type Severity = 'low' | 'medium' | 'high'
export type Status = 'Closed' | 'Under investigation' | 'Referred'

export interface Incident {
  id: number
  campus: string
  location: string
  offense: string
  severity: Severity
  occurred_at: string
  reported_at: string
  status: Status
}

export interface IncidentDataset {
  generated_at: string
  campuses: string[]
  offense_types: string[]
  incidents: Incident[]
}
