export interface IncidentRecord {
  incident_id: number
  incident_number: string | null
  campus_id: number | null
  campus_name: string | null
  reported_at: string | null
  occurred_start: string | null
  occurred_end: string | null
  nature_of_incident: string | null
  location: string | null
  offenses: string[]
}
