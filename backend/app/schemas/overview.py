
from pydantic import BaseModel


class CampusIncidentSummary(BaseModel):
    campus_id: int
    campus_name: str
    incident_count: int


class MonthlyIncidentSummary(BaseModel):
    month: str
    incident_count: int


class OffenseSummary(BaseModel):
    offense_code: str
    offense_description: str | None = None
    incident_count: int


class OverviewResponse(BaseModel):
    total_incidents: int
    incidents_last_30_days: int
    active_campuses: int
    campus_breakdown: list[CampusIncidentSummary]
    monthly_trend: list[MonthlyIncidentSummary]
    top_offenses: list[OffenseSummary]
