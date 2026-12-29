
import hashlib
import json

from datetime import datetime, timezone
from typing import Any, Callable

from sqlalchemy import JSON, bindparam, text
from sqlalchemy.orm import Session

from app.services.collector import CollectionResult, collect_incidents
from app.services.normalization import (
    create_source_record_key,
    normalize_incident,
)
from app.services.quality import (
    has_blocking_issues as quality_has_blocking_issues,
    validate_incident as quality_validate_incident,
)


def validate_incident(
        incident: dict[str, Any],
) -> list[dict[str, str]]:
    return quality_validate_incident(incident)


def has_blocking_issues(
        issues: list[dict[str, str]],
) -> bool:
    return quality_has_blocking_issues(issues)


def build_incident_payload(
        incident: dict[str, Any],
) -> dict[str, Any]:
    return {
        "source_payload": incident.get("source_payload"),
        "incident_number": incident.get("incident_number"),
        "source_record_key": incident.get("source_record_key"),
        "source_campus_code": incident.get("source_campus_code"),
        "campus_id": incident.get("campus_id"),
        "reported_at": incident.get("reported_at"),
        "occurred_start": incident.get("occurred_start"),
        "occurred_end": incident.get("occurred_end"),
        "occurred_raw": incident.get("occurred_raw"),
        "nature_of_incident": incident.get("nature_of_incident"),
        "location": incident.get("location"),
        "offenses": incident.get("offenses", []),
    }


def _json_ready(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()

    if isinstance(value, dict):
        return {
            str(key): _json_ready(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [_json_ready(item) for item in value]

    return value


def _payload_hash(payload: dict[str, Any]) -> str:
    serialized = json.dumps(
        _json_ready(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _database_timestamp(value: datetime | None) -> datetime | None:
    if value is None or value.utcoffset() is None:
        return value

    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _load_json(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value

    return value


def _insert_quarantined_record(
        db: Session,
        run_id: int,
        raw_record: dict[str, Any],
        normalized: dict[str, Any] | None,
        issues: list[dict[str, str]],
        created_at: datetime,
) -> None:
    normalized = normalized or {}
    source_key = normalized.get("source_record_key")

    if not isinstance(source_key, str) or not source_key.strip():
        source_key = create_source_record_key(
            raw_record.get("incident_number"),
            raw_record,
        )

    incident_number = normalized.get("incident_number")
    if incident_number is None:
        incident_number = raw_record.get("incident_number")

    issue_codes = list(dict.fromkeys(
        issue.get("issue_code", "UNKNOWN_QUALITY_ISSUE")
        for issue in issues
    ))

    db.execute(
        text("""
             INSERT INTO incident_quarantine (
                 run_id,
                 source_record_key,
                 incident_number,
                 raw_source_payload,
                 normalized_payload,
                 issue_codes,
                 status,
                 created_at
             )
             VALUES (
                 :run_id,
                 :source_record_key,
                 :incident_number,
                 :raw_source_payload,
                 :normalized_payload,
                 :issue_codes,
                 'pending',
                 :created_at
             )
             ON CONFLICT (run_id, source_record_key) DO NOTHING
             """).bindparams(
            bindparam("raw_source_payload", type_=JSON),
            bindparam("normalized_payload", type_=JSON),
            bindparam("issue_codes", type_=JSON),
        ),
        {
            "run_id": run_id,
            "source_record_key": source_key,
            "incident_number": incident_number,
            "raw_source_payload": _json_ready(raw_record),
            "normalized_payload": _json_ready(normalized),
            "issue_codes": issue_codes,
            "created_at": created_at,
        },
    )


def _find_existing_incident(
        db: Session,
        source_record_key: str | None,
        incident_number: str | None,
) -> Any:
    if source_record_key:
        existing = db.execute(
            text("""
                 SELECT *
                 FROM incidents
                 WHERE source_record_key = :source_record_key
                 """),
            {"source_record_key": source_record_key},
        ).mappings().one_or_none()

        if existing:
            return existing

    if incident_number:
        return db.execute(
            text("""
                 SELECT *
                 FROM incidents
                 WHERE incident_number = :incident_number
                 ORDER BY incident_id
                 LIMIT 1
                 """),
            {"incident_number": incident_number},
        ).mappings().first()

    return None


def _incident_offenses(
        db: Session,
        incident_id: int,
) -> list[str]:
    return db.execute(
        text("""
             SELECT ot.offense_code
             FROM incident_offenses io
             JOIN offense_types ot ON ot.offense_id = io.offense_id
             WHERE io.incident_id = :incident_id
             ORDER BY ot.offense_code
             """),
        {"incident_id": incident_id},
    ).scalars().all()


def _sync_offenses(
        db: Session,
        incident_id: int,
        offenses: list[str],
) -> tuple[list[str], bool]:
    existing = _incident_offenses(db, incident_id)

    if not offenses:
        return existing, False

    desired = list(dict.fromkeys(offenses))

    if set(existing) == set(desired):
        return existing, False

    db.execute(
        text("DELETE FROM incident_offenses WHERE incident_id = :incident_id"),
        {"incident_id": incident_id},
    )

    for offense_code in desired:
        db.execute(
            text("""
                 INSERT INTO offense_types (offense_code)
                 VALUES (:offense_code)
                 ON CONFLICT (offense_code) DO NOTHING
                 """),
            {"offense_code": offense_code},
        )
        offense_id = db.execute(
            text("""
                 SELECT offense_id
                 FROM offense_types
                 WHERE offense_code = :offense_code
                 """),
            {"offense_code": offense_code},
        ).scalar_one()
        db.execute(
            text("""
                 INSERT INTO incident_offenses (incident_id, offense_id)
                 VALUES (:incident_id, :offense_id)
                 ON CONFLICT (incident_id, offense_id) DO NOTHING
                 """),
            {
                "incident_id": incident_id,
                "offense_id": offense_id,
            },
        )

    return existing, True


def _insert_quality_issue(
        db: Session,
        run_id: int,
        incident_id: int | None,
        issue: dict[str, str],
        created_at: datetime,
) -> None:
    db.execute(
        text("""
             INSERT INTO data_quality_issues (
                 run_id,
                 incident_id,
                 field_name,
                 issue_code,
                 severity,
                 details,
                 created_at
             )
             VALUES (
                 :run_id,
                 :incident_id,
                 :field_name,
                 :issue_code,
                 :severity,
                 :details,
                 :created_at
             )
             """),
        {
            "run_id": run_id,
            "incident_id": incident_id,
            "field_name": issue.get("field_name"),
            "issue_code": issue.get("issue_code", "UNKNOWN_QUALITY_ISSUE"),
            "severity": issue.get("severity", "error"),
            "details": issue.get("details", "No issue details provided."),
            "created_at": created_at,
        },
    )


def _insert_assignment_audit(
        db: Session,
        incident_id: int,
        run_id: int,
        previous_campus_id: int | None,
        new_campus_id: int | None,
        incident: dict[str, Any],
        created_at: datetime,
) -> None:
    db.execute(
        text("""
             INSERT INTO campus_assignment_audit (
                 incident_id,
                 run_id,
                 previous_campus_id,
                 new_campus_id,
                 assignment_method,
                 rationale,
                 created_at
             )
             VALUES (
                 :incident_id,
                 :run_id,
                 :previous_campus_id,
                 :new_campus_id,
                 :assignment_method,
                 :rationale,
                 :created_at
             )
             """),
        {
            "incident_id": incident_id,
            "run_id": run_id,
            "previous_campus_id": previous_campus_id,
            "new_campus_id": new_campus_id,
            "assignment_method": incident.get("assignment_method") or "unresolved",
            "rationale": incident.get("assignment_rationale"),
            "created_at": created_at,
        },
    )


def _existing_payload(
        incident: Any,
        offenses: list[str],
) -> dict[str, Any]:
    return {
        "source_payload": _load_json(incident["source_payload"]),
        "incident_number": incident["incident_number"],
        "source_record_key": incident["source_record_key"],
        "source_campus_code": incident["source_campus_code"],
        "campus_id": incident["campus_id"],
        "reported_at": incident["reported_at"],
        "occurred_start": incident["occurred_start"],
        "occurred_end": incident["occurred_end"],
        "occurred_raw": incident["occurred_raw"],
        "nature_of_incident": incident["nature_of_incident"],
        "location": incident["location"],
        "offenses": offenses,
    }


def _upsert_incident(
        db: Session,
        run_id: int,
        incident: dict[str, Any],
) -> tuple[str, int]:
    payload = build_incident_payload(incident)
    payload["reported_at"] = _database_timestamp(payload["reported_at"])
    payload["occurred_start"] = _database_timestamp(payload["occurred_start"])
    payload["occurred_end"] = _database_timestamp(payload["occurred_end"])
    offenses = payload["offenses"] if isinstance(payload["offenses"], list) else []
    payload_hash = _payload_hash(payload)
    now = datetime.now(timezone.utc)
    source_record_key = payload["source_record_key"]
    existing = _find_existing_incident(
        db,
        source_record_key,
        payload["incident_number"],
    )

    if existing is None:
        result = db.execute(
            text("""
                 INSERT INTO incidents (
                     incident_number,
                     source_record_key,
                     source_campus_code,
                     campus_id,
                     reported_at,
                     occurred_start,
                     occurred_end,
                     occurred_raw,
                     nature_of_incident,
                     location,
                     source_payload,
                     payload_hash,
                     first_seen_at,
                     last_seen_at,
                     first_seen_run_id,
                     last_seen_run_id,
                     created_at,
                     updated_at
                 )
                 VALUES (
                     :incident_number,
                     :source_record_key,
                     :source_campus_code,
                     :campus_id,
                     :reported_at,
                     :occurred_start,
                     :occurred_end,
                     :occurred_raw,
                     :nature_of_incident,
                     :location,
                     :source_payload,
                     :payload_hash,
                     :first_seen_at,
                     :last_seen_at,
                     :first_seen_run_id,
                     :last_seen_run_id,
                     :created_at,
                     :updated_at
                 )
                 RETURNING incident_id
                 """).bindparams(bindparam("source_payload", type_=JSON)),
            {
                **payload,
                "source_payload": _json_ready(payload["source_payload"]),
                "payload_hash": payload_hash,
                "first_seen_at": now,
                "last_seen_at": now,
                "first_seen_run_id": run_id,
                "last_seen_run_id": run_id,
                "created_at": now,
                "updated_at": now,
            },
        )
        incident_id = result.scalar_one()
        _sync_offenses(db, incident_id, offenses)

        if payload["campus_id"] is not None:
            _insert_assignment_audit(
                db,
                incident_id,
                run_id,
                None,
                payload["campus_id"],
                incident,
                now,
            )

        return "records_inserted", incident_id

    incident_id = existing["incident_id"]
    previous_offenses = _incident_offenses(db, incident_id)
    previous_payload = _existing_payload(existing, previous_offenses)
    _, offenses_changed = _sync_offenses(db, incident_id, offenses)

    if existing["payload_hash"] == payload_hash and not offenses_changed:
        db.execute(
            text("""
                 UPDATE incidents
                 SET last_seen_at = :last_seen_at,
                     last_seen_run_id = :last_seen_run_id
                 WHERE incident_id = :incident_id
                 """),
            {
                "last_seen_at": now,
                "last_seen_run_id": run_id,
                "incident_id": incident_id,
            },
        )
        return "records_unchanged", incident_id

    db.execute(
        text("""
             UPDATE incidents
             SET incident_number = :incident_number,
                 source_record_key = :source_record_key,
                 source_campus_code = :source_campus_code,
                 campus_id = :campus_id,
                 reported_at = :reported_at,
                 occurred_start = :occurred_start,
                 occurred_end = :occurred_end,
                 occurred_raw = :occurred_raw,
                 nature_of_incident = :nature_of_incident,
                 location = :location,
                 source_payload = :source_payload,
                 payload_hash = :payload_hash,
                 last_seen_at = :last_seen_at,
                 last_seen_run_id = :last_seen_run_id,
                 updated_at = :updated_at
             WHERE incident_id = :incident_id
             """).bindparams(bindparam("source_payload", type_=JSON)),
        {
            **payload,
            "source_payload": _json_ready(payload["source_payload"]),
            "payload_hash": payload_hash,
            "last_seen_at": now,
            "last_seen_run_id": run_id,
            "updated_at": now,
            "incident_id": incident_id,
        },
    )

    new_payload = dict(payload)
    new_payload["offenses"] = offenses
    db.execute(
        text("""
             INSERT INTO incident_change_log (
                 incident_id,
                 run_id,
                 previous_payload,
                 new_payload,
                 changed_at
             )
             VALUES (
                 :incident_id,
                 :run_id,
                 :previous_payload,
                 :new_payload,
                 :changed_at
             )
             """).bindparams(
            bindparam("previous_payload", type_=JSON),
            bindparam("new_payload", type_=JSON),
        ),
        {
            "incident_id": incident_id,
            "run_id": run_id,
            "previous_payload": _json_ready(previous_payload),
            "new_payload": _json_ready(new_payload),
            "changed_at": now,
        },
    )

    if existing["campus_id"] != payload["campus_id"]:
        _insert_assignment_audit(
            db,
            incident_id,
            run_id,
            existing["campus_id"],
            payload["campus_id"],
            incident,
            now,
        )

    return "records_updated", incident_id


def run_ingestion(
        db: Session,
        source_url: str,
        days_back: int = 30,
        specific_campus: str | None = None,
        collect_fn: Callable[..., CollectionResult] = collect_incidents,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc)
    run_id = db.execute(
        text("""
             INSERT INTO ingestion_runs (
                 started_at,
                 status,
                 source_url,
                 lookback_days,
                 records_fetched,
                 records_inserted,
                 records_updated,
                 records_unchanged,
                 records_skipped,
                 pages_fetched,
                 metadata
             )
             VALUES (
                 :started_at,
                 'running',
                 :source_url,
                 :lookback_days,
                 0,
                 0,
                 0,
                 0,
                 0,
                 0,
                 :metadata
             )
             RETURNING run_id
             """).bindparams(bindparam("metadata", type_=JSON)),
        {
            "started_at": started_at,
            "source_url": source_url,
            "lookback_days": days_back,
            "metadata": {},
        },
    ).scalar_one()
    db.commit()

    counters = {
        "records_fetched": 0,
        "records_inserted": 0,
        "records_updated": 0,
        "records_unchanged": 0,
        "records_skipped": 0,
        "pages_fetched": 0,
    }
    errors: list[str] = []
    status = "failed"

    try:
        collection = collect_fn(
            days_back=days_back,
            specific_campus=specific_campus,
        )
        counters["records_fetched"] = len(collection.records)
        counters["pages_fetched"] = collection.pages_fetched
        errors.extend(collection.errors)
        seen_keys: set[str] = set()

        for raw_record in collection.records:
            issues: list[dict[str, str]] = []
            normalized: dict[str, Any] | None = None
            incident_id = None
            source_key = None

            try:
                normalized = normalize_incident(db, raw_record)
                issues = validate_incident(normalized)
                source_key = normalized.get("source_record_key")
                incident_number = normalized.get("incident_number")
                existing = _find_existing_incident(
                    db,
                    source_key if isinstance(source_key, str) else None,
                    incident_number,
                )
                incident_id = existing["incident_id"] if existing else None

                if isinstance(source_key, str) and source_key in seen_keys:
                    issues.append({
                        "field_name": "source_record_key",
                        "issue_code": "DUPLICATE_SOURCE_RECORD",
                        "severity": "warning",
                        "details": "The source returned this incident more than once in the same run.",
                    })
                    with db.begin_nested():
                        for issue in issues:
                            _insert_quality_issue(
                                db,
                                run_id,
                                incident_id,
                                issue,
                                datetime.now(timezone.utc),
                            )
                    counters["records_skipped"] += 1
                    errors.append(f"{source_key}: duplicate source record skipped")
                    db.commit()
                    continue

                if isinstance(source_key, str):
                    seen_keys.add(source_key)

                if has_blocking_issues(issues):
                    with db.begin_nested():
                        for issue in issues:
                            _insert_quality_issue(
                                db,
                                run_id,
                                incident_id,
                                issue,
                                datetime.now(timezone.utc),
                            )
                        _insert_quarantined_record(
                            db,
                            run_id,
                            raw_record,
                            normalized,
                            issues,
                            datetime.now(timezone.utc),
                        )
                    counters["records_skipped"] += 1
                    errors.append(f"{source_key or 'unknown record'}: blocked by validation")
                    db.commit()
                    continue

                with db.begin_nested():
                    result_name, incident_id = _upsert_incident(
                        db,
                        run_id,
                        normalized,
                    )
                    for issue in issues:
                        _insert_quality_issue(
                            db,
                            run_id,
                            incident_id,
                            issue,
                            datetime.now(timezone.utc),
                        )

                counters[result_name] += 1
                db.commit()
            except Exception as exc:
                db.rollback()
                counters["records_skipped"] += 1
                source_key = source_key or create_source_record_key(
                    raw_record.get("incident_number"),
                    raw_record,
                )
                message = f"{source_key}: {exc}"
                errors.append(message)
                failure_issue = {
                    "field_name": None,
                    "issue_code": "INGESTION_RECORD_FAILED",
                    "severity": "error",
                    "details": message[:1000],
                }
                with db.begin_nested():
                    _insert_quality_issue(
                        db,
                        run_id,
                        incident_id,
                        failure_issue,
                        datetime.now(timezone.utc),
                    )
                    _insert_quarantined_record(
                        db,
                        run_id,
                        raw_record,
                        normalized,
                        [*issues, failure_issue],
                        datetime.now(timezone.utc),
                    )
                db.commit()

        status = (
            "completed"
            if collection.complete and not errors and counters["records_skipped"] == 0
            else "partial"
        )
    except Exception as exc:
        db.rollback()
        errors.append(str(exc))
        status = "failed"

    error_message = "; ".join(errors)[:4000] or None
    finished_at = datetime.now(timezone.utc)
    db.execute(
        text("""
             UPDATE ingestion_runs
             SET finished_at = :finished_at,
                 status = :status,
                 records_fetched = :records_fetched,
                 records_inserted = :records_inserted,
                 records_updated = :records_updated,
                 records_unchanged = :records_unchanged,
                 records_skipped = :records_skipped,
                 pages_fetched = :pages_fetched,
                 error_message = :error_message
             WHERE run_id = :run_id
             """),
        {
            **counters,
            "finished_at": finished_at,
            "status": status,
            "error_message": error_message,
            "run_id": run_id,
        },
    )
    db.commit()

    return {
        "run_id": run_id,
        "status": status,
        **counters,
        "error_message": error_message,
    }