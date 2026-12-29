
import hashlib
import json
import re

from datetime import datetime
from typing import Any

from dateutil import parser
from sqlalchemy import text
from sqlalchemy.orm import Session


def parse_datetime(value: str | None) -> datetime | None:
    """Convert source date strings into Python datetime objects."""

    if not isinstance(value, str) or not value.strip():
        return None

    try:
        return parser.parse(value.strip())
    except (ValueError, OverflowError, TypeError):
        return None


def parse_occurrence_range(
        value: str | None,
) -> tuple[datetime | None, datetime | None]:
    """Parse an occurrence date or date range."""

    if not isinstance(value, str) or not value.strip():
        return None, None

    parts = re.split(
        r"\s+to\s+",
        value.strip(),
        maxsplit=1,
        flags=re.IGNORECASE,
    )

    start = parse_datetime(parts[0])
    end = parse_datetime(parts[1]) if len(parts) > 1 else None

    return start, end


def normalize_offenses(value: str | None) -> list[str]:
    """Convert multiline offense text into individual offense codes."""

    if not isinstance(value, str) or not value:
        return []

    return list(dict.fromkeys(
        item.strip()
        for item in value.splitlines()
        if item.strip() and len(item.strip()) <= 200
    ))


def _clean_source_text(value: Any) -> str | None:
    return value.strip() or None if isinstance(value, str) else None


def extract_campus_code(
        incident_number: str | None,
        db: Session,
) -> str | None:
    """
    Extract a recognized campus code from an incident number.

    Supports two-, three-, and four-letter campus codes.
    Checks the database rather than relying on a hardcoded mapping.
    """

    if not incident_number:
        return None

    normalized = incident_number.strip().upper()

    match = re.match(
        r"^(?:\d{2})?([A-Z]{2,4})(?=\d|-|$)",
        normalized,
    )

    if not match:
        return None

    extracted = match.group(1)

    # Check longest candidate first, supporting PSHI.
    for length in range(len(extracted), 1, -1):
        candidate = extracted[:length]

        exists = db.execute(
            text("""
                 SELECT 1
                 FROM campus_codes
                 WHERE source_code = :source_code
                 """),
            {"source_code": candidate},
        ).scalar_one_or_none()

        if exists:
            return candidate

    return None


def resolve_campus(
        db: Session,
        incident_number: str | None = None,
        source_campus_code: str | None = None,
        scraper_campus_name: str | None = None,
) -> dict[str, Any]:
    """
    Resolve a campus using database-backed source mappings.

    Priority:
        1. Recognized code extracted from incident number.
        2. Recognized scraper-provided campus code.
        3. Exact scraper-provided campus name.

    Returns campus_id, campus_name, assignment_method,
    and assignment_rationale.
    """

    incident_code = extract_campus_code(
        incident_number,
        db,
    )

    scraper_code = (
        source_campus_code.strip().upper()
        if source_campus_code
        else None
    )

    # Priority 1: Incident number campus code.
    if incident_code:
        campus = db.execute(
            text("""
                 SELECT
                     c.campus_id,
                     c.campus_name
                 FROM campus_codes cc
                          JOIN campuses c
                               ON c.campus_id = cc.campus_id
                 WHERE cc.source_code = :source_code
                 """),
            {"source_code": incident_code},
        ).mappings().one_or_none()

        if campus:
            rationale = (
                f"Campus resolved from incident number "
                f"using source code {incident_code}."
            )

            if scraper_code and scraper_code != incident_code:
                rationale += (
                    f" Scraper-provided code was {scraper_code}; "
                    "incident-number code took priority."
                )

            return {
                "campus_id": campus["campus_id"],
                "campus_name": campus["campus_name"],
                "assignment_method": "incident_number_code",
                "assignment_rationale": rationale,
            }

    # Priority 2: Scraper-provided campus code.
    if scraper_code:
        campus = db.execute(
            text("""
                 SELECT
                     c.campus_id,
                     c.campus_name
                 FROM campus_codes cc
                          JOIN campuses c
                               ON c.campus_id = cc.campus_id
                 WHERE cc.source_code = :source_code
                 """),
            {"source_code": scraper_code},
        ).mappings().one_or_none()

        if campus:
            return {
                "campus_id": campus["campus_id"],
                "campus_name": campus["campus_name"],
                "assignment_method": "scraper_campus_code",
                "assignment_rationale": (
                    f"Campus resolved using scraper-provided "
                    f"campus code {scraper_code}."
                ),
            }

    # Priority 3: Exact scraper campus name.
    if scraper_campus_name:
        campus = db.execute(
            text("""
                 SELECT
                     campus_id,
                     campus_name
                 FROM campuses
                 WHERE LOWER(TRIM(campus_name)) =
                       LOWER(TRIM(:campus_name))
                 """),
            {"campus_name": scraper_campus_name},
        ).mappings().one_or_none()

        if campus:
            return {
                "campus_id": campus["campus_id"],
                "campus_name": campus["campus_name"],
                "assignment_method": "scraper_campus_name",
                "assignment_rationale": (
                    f"Campus resolved using scraper-provided "
                    f"campus name '{scraper_campus_name}'."
                ),
            }

    return {
        "campus_id": None,
        "campus_name": None,
        "assignment_method": "unresolved",
        "assignment_rationale": (
            "Unable to resolve campus from incident number, "
            "scraper campus code, or scraper campus name."
        ),
    }


def resolve_campus_id(
        db: Session,
        campus_code: str | None,
        campus_name: str | None,
) -> int | None:
    """
    Backward-compatible campus resolver.

    Existing callers can continue using this function.
    """

    result = resolve_campus(
        db=db,
        source_campus_code=campus_code,
        scraper_campus_name=campus_name,
    )

    return result["campus_id"]


def create_source_record_key(
        incident_number: str | None,
        record: dict[str, Any],
) -> str:
    """
    Prefer the incident number as the stable identity.

    Records without incident numbers receive a deterministic
    fallback key based on their available source attributes.
    """

    if incident_number:
        normalized_number = incident_number.strip().upper()
        if normalized_number:
            return f"psu:{normalized_number}"

    identity = {
        "campus": record.get("campus"),
        "reported": record.get("reported_datetime"),
        "occurred": record.get("occurred_datetime"),
        "nature": record.get("nature_of_incident"),
        "location": record.get("location"),
    }

    serialized = json.dumps(
        identity,
        sort_keys=True,
        ensure_ascii=False,
    )

    digest = hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()

    return f"psu:provisional:{digest}"



def normalize_incident(
        db: Session,
        record: dict[str, Any],
) -> dict[str, Any]:
    """
    Normalize one scraped incident into the database structure.

    Preserves the original source payload and exposes campus
    assignment information for ingestion and audit tracking.
    """

    # --------------------------------------------------
    # 1. Extract and clean source fields
    # --------------------------------------------------

    incident_number = _clean_source_text(record.get("incident_number"))
    if incident_number:
        incident_number = incident_number.upper()
    scraper_campus_code = _clean_source_text(
        record.get("campus_code")
    )
    scraper_campus_code = (
        scraper_campus_code.upper() if scraper_campus_code else None
    )
    campus_name = _clean_source_text(record.get("campus"))
    nature_of_incident = _clean_source_text(
        record.get("nature_of_incident")
    )
    location = _clean_source_text(record.get("location"))

    reported_raw = record.get("reported_datetime")
    occurred_raw = record.get("occurred_datetime")

    # --------------------------------------------------
    # 2. Normalize dates
    # --------------------------------------------------

    reported_at = parse_datetime(reported_raw)

    occurred_start, occurred_end = parse_occurrence_range(
        occurred_raw
    )

    # --------------------------------------------------
    # 3. Normalize offenses
    # --------------------------------------------------

    offenses = normalize_offenses(
        record.get("offenses")
    )

    # --------------------------------------------------
    # 4. Resolve campus
    # --------------------------------------------------

    campus_resolution = resolve_campus(
        db=db,
        incident_number=incident_number,
        source_campus_code=scraper_campus_code,
        scraper_campus_name=campus_name,
    )

    extracted_code = extract_campus_code(
        incident_number,
        db,
    )

    # --------------------------------------------------
    # 5. Generate source record identity
    # --------------------------------------------------

    source_record_key = create_source_record_key(
        incident_number,
        record,
    )

    # --------------------------------------------------
    # 6. Preserve original source payload
    # --------------------------------------------------

    source_payload = {
        "source": "Penn State Daily Crime Log",
        "source_record": dict(record),
        "campus": campus_name,
        "incident_number": incident_number,
        "campus_code": scraper_campus_code,
        "reported_datetime": reported_raw,
        "occurred_datetime": occurred_raw,
        "nature_of_incident": record.get(
            "nature_of_incident"
        ),
        "offenses": record.get("offenses"),
        "location": record.get("location"),
        "campus_resolution": {
            "campus_id": campus_resolution["campus_id"],
            "campus_name": campus_resolution["campus_name"],
            "assignment_method": (
                campus_resolution["assignment_method"]
            ),
            "assignment_rationale": (
                campus_resolution["assignment_rationale"]
            ),
        },
    }

    # --------------------------------------------------
    # 7. Return normalized incident
    # --------------------------------------------------

    return {
        "incident_number": incident_number,
        "source_record_key": source_record_key,
        "source_campus_code": (
                extracted_code or scraper_campus_code
        ),
        "campus_id": campus_resolution["campus_id"],
        "campus_name": campus_resolution["campus_name"],
        "assignment_method": (
            campus_resolution["assignment_method"]
        ),
        "assignment_rationale": (
            campus_resolution["assignment_rationale"]
        ),
        "reported_at": reported_at,
        "occurred_start": occurred_start,
        "occurred_end": occurred_end,
        "occurred_raw": occurred_raw,
        "nature_of_incident": nature_of_incident,
        "location": location,
        "offenses": offenses,
        "source_payload": source_payload,
    }

