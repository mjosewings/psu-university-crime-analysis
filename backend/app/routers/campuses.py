
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db.session import get_db


router = APIRouter()


@router.get("/")
def get_campuses(
        db: Session = Depends(get_db),
):
    query = text("""
                 SELECT
                     c.campus_id,
                     c.campus_name,
                     c.is_active,
                     COUNT(i.incident_id)::INTEGER AS incident_count

                 FROM campuses c

                          LEFT JOIN incidents i
                                    ON i.campus_id = c.campus_id

                 GROUP BY
                     c.campus_id,
                     c.campus_name,
                     c.is_active

                 ORDER BY c.campus_name ASC
                 """)

    rows = db.execute(query).mappings().all()

    return {
        "total": len(rows),
        "data": [dict(row) for row in rows],
    }


@router.get("/{campus_id}")
def get_campus(
        campus_id: int,
        db: Session = Depends(get_db),
):
    query = text("""
                 SELECT
                     c.campus_id,
                     c.campus_name,
                     c.is_active,
                     c.created_at,
                     COUNT(i.incident_id)::INTEGER AS incident_count

                 FROM campuses c

                          LEFT JOIN incidents i
                                    ON i.campus_id = c.campus_id

                 WHERE c.campus_id = :campus_id

                 GROUP BY
                     c.campus_id,
                     c.campus_name,
                     c.is_active,
                     c.created_at
                 """)

    campus = db.execute(
        query,
        {"campus_id": campus_id},
    ).mappings().first()

    if campus is None:
        raise HTTPException(
            status_code=404,
            detail="Campus not found.",
        )

    return dict(campus)
