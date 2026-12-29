from pydantic import BaseModel


class CampusAnalyticsItem(BaseModel):
    campus_id: int
    campus_name: str
    incident_count: int


class OffenseAnalyticsItem(BaseModel):
    offense_code: str
    offense_description: str | None = None
    incident_count: int


class TrendAnalyticsItem(BaseModel):
    period: str
    incident_count: int