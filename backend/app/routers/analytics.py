from datetime import date
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.schemas.analytics import (
    CampusAnalyticsItem,
    OffenseAnalyticsItem,
    TrendAnalyticsItem,
)


router = APIRouter()


def _filters(
        campus_id: int | None,
        start_date: date | None,
        end_date: date | None,
):
    filters = []
    params = {}

    if campus_id is not None:
        filters.append("i.campus_id = :campus_id")
        params["campus_id"] = campus_id

    if start_date is not None:
        filters.append(
            "COALESCE(i.reported_at, i.occurred_start) >= CAST(:start_date AS date)"
        )
        params["start_date"] = start_date

    if end_date is not None:
        filters.append(
            "COALESCE(i.reported_at, i.occurred_start) "
            "< CAST(:end_date AS date) + INTERVAL '1 day'"
        )
        params["end_date"] = end_date

    return filters, params


def _validate_date_range(
        start_date: date | None,
        end_date: date | None,
):
    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail="start_date cannot be after end_date",
        )


@router.get("/campuses", response_model=list[CampusAnalyticsItem])
def get_campus_analytics(
        campus_id: int | None = Query(default=None, ge=1),
        start_date: date | None = None,
        end_date: date | None = None,
        db: Session = Depends(get_db),
):
    _validate_date_range(start_date, end_date)
    filters, params = _filters(campus_id, start_date, end_date)
    where_clause = "WHERE " + " AND ".join(filters) if filters else ""

    rows = db.execute(text(f"""
        SELECT
            c.campus_id,
            c.campus_name,
            COUNT(i.incident_id)::INTEGER AS incident_count
        FROM campuses c
        JOIN incidents i ON i.campus_id = c.campus_id
        {where_clause}
        GROUP BY c.campus_id, c.campus_name
        ORDER BY incident_count DESC, c.campus_name ASC
    """), params).mappings().all()

    return [dict(row) for row in rows]


@router.get("/offenses", response_model=list[OffenseAnalyticsItem])
def get_offense_analytics(
        campus_id: int | None = Query(default=None, ge=1),
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = Query(default=10, ge=1, le=100),
        db: Session = Depends(get_db),
):
    _validate_date_range(start_date, end_date)
    filters, params = _filters(campus_id, start_date, end_date)
    where_clause = "WHERE " + " AND ".join(filters) if filters else ""
    params["limit"] = limit

    rows = db.execute(text(f"""
        SELECT
            ot.offense_code,
            ot.description AS offense_description,
            COUNT(DISTINCT i.incident_id)::INTEGER AS incident_count
        FROM incidents i
        JOIN incident_offenses io ON io.incident_id = i.incident_id
        JOIN offense_types ot ON ot.offense_id = io.offense_id
        {where_clause}
        GROUP BY ot.offense_id, ot.offense_code, ot.description
        ORDER BY incident_count DESC, ot.offense_code ASC
        LIMIT :limit
    """), params).mappings().all()

    return [dict(row) for row in rows]


@router.get("/trends", response_model=list[TrendAnalyticsItem])
def get_trend_analytics(
        campus_id: int | None = Query(default=None, ge=1),
        start_date: date | None = None,
        end_date: date | None = None,
        interval: Literal["day", "month"] = "month",
        db: Session = Depends(get_db),
):
    _validate_date_range(start_date, end_date)
    filters, params = _filters(campus_id, start_date, end_date)
    filters.append("COALESCE(i.reported_at, i.occurred_start) IS NOT NULL")
    where_clause = "WHERE " + " AND ".join(filters) if filters else ""
    params["interval"] = interval

    rows = db.execute(text(f"""
        SELECT
            CASE
                WHEN :interval = 'month' THEN TO_CHAR(
                    DATE_TRUNC(:interval, COALESCE(i.reported_at, i.occurred_start)),
                    'YYYY-MM'
                )
                ELSE TO_CHAR(
                    DATE_TRUNC(:interval, COALESCE(i.reported_at, i.occurred_start)),
                    'YYYY-MM-DD'
                )
            END AS period,
            COUNT(*)::INTEGER AS incident_count
        FROM incidents i
        {where_clause}
        GROUP BY DATE_TRUNC(
            :interval,
            COALESCE(i.reported_at, i.occurred_start)
        )
        ORDER BY DATE_TRUNC(
            :interval,
            COALESCE(i.reported_at, i.occurred_start)
        ) ASC
    """), params).mappings().all()

    return [dict(row) for row in rows]