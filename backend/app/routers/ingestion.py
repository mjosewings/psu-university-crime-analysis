
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db.session import get_db


router = APIRouter()


@router.get("/runs")
def get_ingestion_runs(
        limit: int = Query(default=20, ge=1, le=100),
        db: Session = Depends(get_db),
):
    total = db.execute(
        text("SELECT COUNT(*) FROM ingestion_runs")
    ).scalar_one()
    rows = db.execute(
        text("""
             SELECT
                 run_id,
                 started_at,
                 finished_at,
                 status,
                 source_url,
                 lookback_days,
                 records_fetched AS fetched_count,
                 records_inserted AS inserted_count,
                 records_updated AS updated_count,
                 records_unchanged AS unchanged_count,
                 records_skipped AS skipped_count,
                 pages_fetched AS page_count,
                 error_message
             FROM ingestion_runs
             ORDER BY started_at DESC
                 LIMIT :limit
             """),
        {"limit": limit},
    ).mappings().all()

    return {
        "total": total,
        "data": [dict(row) for row in rows],
    }


@router.get("/runs/{run_id}")
def get_ingestion_run(
        run_id: int,
        db: Session = Depends(get_db),
):
    run = db.execute(
        text("""
             SELECT *
             FROM ingestion_runs
             WHERE run_id = :run_id
             """),
        {"run_id": run_id},
    ).mappings().first()

    if run is None:
        raise HTTPException(
            status_code=404,
            detail="Ingestion run not found.",
        )

    return dict(run)


@router.get("/quality-issues")
def get_quality_issues(
        severity: str | None = None,
        resolved: bool = False,
        limit: int = Query(default=50, ge=1, le=200),
        db: Session = Depends(get_db),
):
    if severity and severity not in {
        "info",
        "warning",
        "error",
    }:
        raise HTTPException(
            status_code=400,
            detail="Invalid severity.",
        )

    query = """
            SELECT
                q.issue_id,
                q.run_id,
                q.incident_id,
                q.field_name,
                q.issue_code,
                q.severity,
                q.details,
                q.resolved_at,
                q.created_at
            FROM data_quality_issues q
            WHERE 1 = 1 \
            """
    count_query = """
        SELECT COUNT(*)
        FROM data_quality_issues q
        WHERE 1 = 1
    """

    params = {"limit": limit}
    count_params = {}

    if severity:
        count_query += " AND q.severity = :severity"
        query += " AND q.severity = :severity"
        params["severity"] = severity
        count_params["severity"] = severity

    if resolved:
        count_query += " AND q.resolved_at IS NOT NULL"
        query += " AND q.resolved_at IS NOT NULL"
    else:
        count_query += " AND q.resolved_at IS NULL"
        query += " AND q.resolved_at IS NULL"

    query += """
        ORDER BY q.created_at DESC
        LIMIT :limit
    """

    rows = db.execute(
        text(query),
        params,
    ).mappings().all()
    total = db.execute(text(count_query), count_params).scalar_one()

    return {
        "total": total,
        "data": [dict(row) for row in rows],
    }
