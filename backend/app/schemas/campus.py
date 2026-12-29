
from datetime import datetime

from pydantic import BaseModel


class CampusResponse(BaseModel):
    campus_id: int
    campus_name: str
    is_active: bool
    incident_count: int = 0


class CampusDetailResponse(CampusResponse):
    created_at: datetime | None = None
