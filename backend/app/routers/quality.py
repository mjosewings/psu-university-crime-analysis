import json
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db.session import get_db


router = APIRouter()

ISSUE_LABELS = {
    "INVALID_OCCURRENCE_RANGE": "Invalid occurrence ranges",
    "MISSING_OCCURRENCE_DATE": "Missing occurrence start dates",
    "INVALID_OCCURRENCE_DATE": "Invalid occurrence dates",
    "INVALID_OCCURRENCE_END": "Invalid occurrence end dates",
    "MISSING_INCIDENT_DESCRIPTION": "Missing incident descriptions",
    "MISSING_LOCATION": "Missing locations",
}


def _decode_json_fields(record: dict) -> dict:
    for field in (
        "raw_source_payload",
        "normalized_payload",
        "issue_codes",
    ):
        value = record.get(field)
        if isinstance(value, str):
            try:
                record[field] = json.loads(value)
            except json.JSONDecodeError:
                pass

    return record


class QuarantineReviewUpdate(BaseModel):
    status: Literal["pending", "reviewed", "resolved"]
    review_notes: str | None = None


@router.get("/summary")
def get_quality_summary(
        db: Session = Depends(get_db),
):
    statuses = {"pending": 0, "reviewed": 0, "resolved": 0}
    status_rows = db.execute(
        text("""
             SELECT status, COUNT(*) AS record_count
             FROM incident_quarantine
             GROUP BY status
             """)
    ).all()
    statuses.update({row.status: row.record_count for row in status_rows})

    latest_run_id = db.execute(
        text("""
             SELECT run_id
             FROM incident_quarantine
             ORDER BY created_at DESC, quarantine_id DESC
             LIMIT 1
             """)
    ).scalar_one_or_none()

    categories = []
    rejected_count = 0
    if latest_run_id is not None:
        rejected_count = db.execute(
            text("""
                 SELECT COUNT(*)
                 FROM incident_quarantine
                 WHERE run_id = :run_id
                 """),
            {"run_id": latest_run_id},
        ).scalar_one()
        issue_rows = db.execute(
            text("""
                 SELECT issue_code, COUNT(*) AS occurrence_count
                 FROM data_quality_issues
                 WHERE run_id = :run_id
                 GROUP BY issue_code
                 ORDER BY occurrence_count DESC, issue_code
                 LIMIT 5
                 """),
            {"run_id": latest_run_id},
        ).all()
        categories = [
            {
                "code": row.issue_code,
                "label": ISSUE_LABELS.get(
                    row.issue_code,
                    row.issue_code.replace("_", " ").title(),
                ),
                "count": row.occurrence_count,
            }
            for row in issue_rows
        ]

    return {
        "latest_run_id": latest_run_id,
        "latest_run_rejected": rejected_count,
        "statuses": statuses,
        "issue_categories": categories,
    }


@router.get("/quarantine")
def list_quarantined_records(
        status: str | None = None,
        run_id: int | None = Query(default=None, ge=1),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        db: Session = Depends(get_db),
):
    if status and status not in {"pending", "reviewed", "resolved"}:
        raise HTTPException(status_code=400, detail="Invalid quarantine status.")

    count_query = "SELECT COUNT(*) FROM incident_quarantine WHERE 1 = 1"
    query = "SELECT * FROM incident_quarantine WHERE 1 = 1"
    params: dict[str, object] = {"limit": limit, "offset": offset}
    count_params: dict[str, object] = {}

    if status:
        count_query += " AND status = :status"
        query += " AND status = :status"
        params["status"] = status
        count_params["status"] = status

    if run_id is not None:
        count_query += " AND run_id = :run_id"
        query += " AND run_id = :run_id"
        params["run_id"] = run_id
        count_params["run_id"] = run_id

    query += " ORDER BY created_at DESC, quarantine_id DESC LIMIT :limit OFFSET :offset"
    total = db.execute(text(count_query), count_params).scalar_one()
    rows = db.execute(text(query), params).mappings().all()
    return {
        "total": total,
        "data": [_decode_json_fields(dict(row)) for row in rows],
    }


@router.get("/quarantine/{quarantine_id}")
def get_quarantined_record(
        quarantine_id: int,
        db: Session = Depends(get_db),
):
    row = db.execute(
        text("""
             SELECT *
             FROM incident_quarantine
             WHERE quarantine_id = :quarantine_id
             """),
        {"quarantine_id": quarantine_id},
    ).mappings().first()

    if row is None:
        raise HTTPException(status_code=404, detail="Quarantined record not found.")

    return _decode_json_fields(dict(row))


@router.get("/issues")
def list_quality_issues(
        severity: str | None = None,
        resolved: bool | None = None,
        run_id: int | None = Query(default=None, ge=1),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        db: Session = Depends(get_db),
):
    if severity and severity not in {"info", "warning", "error"}:
        raise HTTPException(status_code=400, detail="Invalid issue severity.")

    count_query = "SELECT COUNT(*) FROM data_quality_issues WHERE 1 = 1"
    query = "SELECT * FROM data_quality_issues WHERE 1 = 1"
    params: dict[str, object] = {"limit": limit, "offset": offset}
    count_params: dict[str, object] = {}

    if severity:
        count_query += " AND severity = :severity"
        query += " AND severity = :severity"
        params["severity"] = severity
        count_params["severity"] = severity

    if resolved is not None:
        count_query += " AND resolved_at IS " + ("NOT " if resolved else "") + "NULL"
        query += " AND resolved_at IS " + ("NOT " if resolved else "") + "NULL"

    if run_id is not None:
        count_query += " AND run_id = :run_id"
        query += " AND run_id = :run_id"
        params["run_id"] = run_id
        count_params["run_id"] = run_id

    query += " ORDER BY created_at DESC, issue_id DESC LIMIT :limit OFFSET :offset"
    total = db.execute(text(count_query), count_params).scalar_one()
    rows = db.execute(text(query), params).mappings().all()
    return {"total": total, "data": [dict(row) for row in rows]}


@router.patch("/quarantine/{quarantine_id}")
def update_quarantine_review(
        quarantine_id: int,
        update: QuarantineReviewUpdate,
        db: Session = Depends(get_db),
):
    result = db.execute(
        text("""
             UPDATE incident_quarantine
             SET status = :status,
                 reviewed_at = :reviewed_at,
                 review_notes = CASE
                     WHEN :update_review_notes THEN :review_notes
                     ELSE review_notes
                 END
             WHERE quarantine_id = :quarantine_id
             RETURNING *
             """),
        {
            "quarantine_id": quarantine_id,
            "status": update.status,
            "reviewed_at": (
                None if update.status == "pending" else datetime.now(timezone.utc)
            ),
            "review_notes": update.review_notes,
            "update_review_notes": (
                "review_notes" in update.model_fields_set
            ),
        },
    ).mappings().first()

    if result is None:
        db.rollback()
        raise HTTPException(status_code=404, detail="Quarantined record not found.")

    db.commit()
    return _decode_json_fields(dict(result))