
from datetime import datetime

from pydantic import BaseModel, ConfigDict


class IncidentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    incident_id: int
    incident_number: str | None = None
    campus_id: int | None = None
    campus_name: str | None = None
    reported_at: datetime | None = None
    occurred_start: datetime | None = None
    occurred_end: datetime | None = None
    nature_of_incident: str | None = None
    location: str | None = None
    offenses: list[str] = []


class IncidentListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    data: list[IncidentResponse]
