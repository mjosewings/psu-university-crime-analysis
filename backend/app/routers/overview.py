
from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.schemas.overview import OverviewResponse


router = APIRouter()


@router.get("/", response_model=OverviewResponse)
def get_overview(
        db: Session = Depends(get_db),
):
    totals_query = text("""
                        SELECT
                            COUNT(*)::INTEGER AS total_incidents,

                            COUNT(*) FILTER (
                WHERE reported_at >= NOW() - INTERVAL '30 days'
            )::INTEGER AS incidents_last_30_days

                        FROM incidents
                        """)

    totals = db.execute(
        totals_query
    ).mappings().one()

    campus_count = db.execute(
        text("""
             SELECT COUNT(*)::INTEGER
             FROM campuses
             WHERE is_active = TRUE
             """)
    ).scalar_one()

    campus_query = text("""
                        SELECT
                            c.campus_id,
                            c.campus_name,
                            COUNT(i.incident_id)::INTEGER AS incident_count

                        FROM campuses c

                                 LEFT JOIN incidents i
                                           ON i.campus_id = c.campus_id

                        WHERE c.is_active = TRUE

                        GROUP BY
                            c.campus_id,
                            c.campus_name

                        ORDER BY incident_count DESC, c.campus_name ASC
                        """)

    campus_rows = db.execute(
        campus_query
    ).mappings().all()

    monthly_query = text("""
                         SELECT
                             TO_CHAR(
                                     DATE_TRUNC(
                                             'month',
                                             COALESCE(reported_at, occurred_start)
                                     ),
                                     'YYYY-MM'
                             ) AS month,

            COUNT(*)::INTEGER AS incident_count

                         FROM incidents

                         WHERE COALESCE(reported_at, occurred_start)
                             >= DATE_TRUNC('month', NOW()) - INTERVAL '11 months'

                         GROUP BY DATE_TRUNC(
                             'month',
                             COALESCE(reported_at, occurred_start)
                             )

                         ORDER BY DATE_TRUNC(
                             'month',
                             COALESCE(reported_at, occurred_start)
                             )
                         """)

    monthly_rows = db.execute(
        monthly_query
    ).mappings().all()

    offenses_query = text("""
                          SELECT
                              ot.offense_code,
                              ot.description AS offense_description,
                              COUNT(DISTINCT io.incident_id)::INTEGER
                AS incident_count

                          FROM offense_types ot

                                   JOIN incident_offenses io
                                        ON io.offense_id = ot.offense_id

                          GROUP BY
                              ot.offense_id,
                              ot.offense_code,
                              ot.description

                          ORDER BY incident_count DESC, ot.offense_code ASC

                              LIMIT 10
                          """)

    offense_rows = db.execute(
        offenses_query
    ).mappings().all()

    return {
        "total_incidents": totals["total_incidents"],
        "incidents_last_30_days": totals["incidents_last_30_days"],
        "active_campuses": campus_count,
        "campus_breakdown": [
            dict(row) for row in campus_rows
        ],
        "monthly_trend": [
            dict(row) for row in monthly_rows
        ],
        "top_offenses": [
            dict(row) for row in offense_rows
        ],
    }
