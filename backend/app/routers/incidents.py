
from datetime import date

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.schemas.incident import IncidentListResponse


router = APIRouter()


@router.get("/", response_model=IncidentListResponse)
def get_incidents(
        campus_id: int | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        search: str | None = None,
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        db: Session = Depends(get_db),
):
    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail="start_date cannot be after end_date",
        )

    filters = []
    params = {
        "limit": limit,
        "offset": offset,
    }

    if campus_id is not None:
        filters.append("i.campus_id = :campus_id")
        params["campus_id"] = campus_id

    if start_date is not None:
        filters.append(
            "i.reported_at >= CAST(:start_date AS date)"
        )
        params["start_date"] = start_date

    if end_date is not None:
        filters.append(
            "i.reported_at < CAST(:end_date AS date) + INTERVAL '1 day'"
        )
        params["end_date"] = end_date

    if search:
        filters.append("""
            (
                i.incident_number ILIKE :search
                OR i.nature_of_incident ILIKE :search
                OR i.location ILIKE :search
                OR c.campus_name ILIKE :search
                OR EXISTS (
                    SELECT 1
                    FROM incident_offenses io
                    JOIN offense_types ot
                        ON ot.offense_id = io.offense_id
                    WHERE io.incident_id = i.incident_id
                    AND (
                        ot.offense_code ILIKE :search
                        OR ot.description ILIKE :search
                    )
                )
            )
        """)
        params["search"] = f"%{search}%"

    where_clause = (
        "WHERE " + " AND ".join(filters)
        if filters
        else ""
    )

    count_query = text(f"""
        SELECT COUNT(*)
        FROM incidents i
        LEFT JOIN campuses c
            ON c.campus_id = i.campus_id
        {where_clause}
    """)

    total = db.execute(
        count_query,
        params,
    ).scalar_one()

    incidents_query = text(f"""
        SELECT
            i.incident_id,
            i.incident_number,
            i.campus_id,
            c.campus_name,
            i.reported_at,
            i.occurred_start,
            i.occurred_end,
            i.nature_of_incident,
            i.location,
            COALESCE(
                ARRAY_AGG(DISTINCT ot.offense_code)
                FILTER (WHERE ot.offense_code IS NOT NULL),
                ARRAY[]::VARCHAR[]
            ) AS offenses

        FROM incidents i

        LEFT JOIN campuses c
            ON c.campus_id = i.campus_id

        LEFT JOIN incident_offenses io
            ON io.incident_id = i.incident_id

        LEFT JOIN offense_types ot
            ON ot.offense_id = io.offense_id

        {where_clause}

        GROUP BY
            i.incident_id,
            c.campus_name

        ORDER BY
            i.reported_at DESC NULLS LAST,
            i.incident_id DESC

        LIMIT :limit
        OFFSET :offset
    """)

    try:
        rows = db.execute(
            incidents_query,
            params,
        ).mappings().all()

        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "data": [dict(row) for row in rows],
        }

    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Unable to retrieve incidents.",
        ) from exc
