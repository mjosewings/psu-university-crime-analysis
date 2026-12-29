from datetime import datetime, timezone
from typing import Any


def _raw_source_value(
        incident: dict[str, Any],
        field: str,
) -> Any:
    source_payload = incident.get("source_payload")

    if not isinstance(source_payload, dict):
        return None

    source_record = source_payload.get("source_record")

    if isinstance(source_record, dict) and field in source_record:
        return source_record[field]

    return source_payload.get(field)


def _has_raw_value(value: Any) -> bool:
    return value is not None and (
        not isinstance(value, str) or bool(value.strip())
    )


def validate_incident(
        incident: dict[str, Any],
) -> list[dict[str, str]]:
    """
    Validate a normalized incident before database ingestion.

    Expected normalized fields:
        incident_number
        source_record_key
        reported_at
        occurred_start
        occurred_end
        nature_of_incident
        location
        source_campus_code
        campus_id
    """

    issues: list[dict[str, str]] = []

    def add_issue(
            field: str,
            code: str,
            severity: str,
            details: str,
    ) -> None:
        issues.append({
            "field_name": field,
            "issue_code": code,
            "severity": severity,
            "details": details,
        })

    # Stable record identity
    if not incident.get("source_record_key"):
        add_issue(
            "source_record_key",
            "MISSING_SOURCE_KEY",
            "error",
            "The incident does not have a stable source record key.",
        )

    # Incident number
    if not incident.get("incident_number"):
        add_issue(
            "incident_number",
            "MISSING_INCIDENT_NUMBER",
            "warning",
            "The source record does not contain an incident number.",
        )

    # Reported date
    reported_at = incident.get("reported_at")

    if reported_at is None:
        raw_reported_at = _raw_source_value(
            incident,
            "reported_datetime",
        )

        if _has_raw_value(raw_reported_at):
            add_issue(
                "reported_at",
                "INVALID_REPORTED_DATE",
                "error",
                "The reported date could not be parsed.",
            )
        else:
            add_issue(
                "reported_at",
                "MISSING_REPORTED_DATE",
                "warning",
                "The reported date is missing or could not be parsed.",
            )

    # Occurrence date
    start = incident.get("occurred_start")
    end = incident.get("occurred_end")

    if start is None:
        raw_occurred = _raw_source_value(incident, "occurred_datetime")

        if _has_raw_value(raw_occurred):
            add_issue(
                "occurred_start",
                "INVALID_OCCURRENCE_DATE",
                "error",
                "The occurrence start date could not be parsed.",
            )
        else:
            add_issue(
                "occurred_start",
                "MISSING_OCCURRENCE_DATE",
                "warning",
                "The occurrence start date is unavailable.",
            )
    elif not isinstance(start, datetime):
        add_issue(
            "occurred_start",
            "INVALID_OCCURRENCE_DATE",
            "error",
            "The occurrence start must be a datetime value.",
        )

    if end is not None and not isinstance(end, datetime):
        add_issue(
            "occurred_end",
            "INVALID_OCCURRENCE_END",
            "error",
            "The occurrence end must be a datetime value.",
        )

    raw_occurred = _raw_source_value(incident, "occurred_datetime")

    if (
            isinstance(raw_occurred, str)
            and " to " in raw_occurred.lower()
            and end is None
    ):
        add_issue(
            "occurred_end",
            "INVALID_OCCURRENCE_END",
            "error",
            "The occurrence end date in the source range could not be parsed.",
        )

    # Occurrence date consistency
    if isinstance(start, datetime) and isinstance(end, datetime):
        if (start.utcoffset() is None) != (end.utcoffset() is None):
            add_issue(
                "occurred_end",
                "INCONSISTENT_OCCURRENCE_TIMEZONES",
                "error",
                "Occurrence start and end have inconsistent timezone information.",
            )
        elif end < start:
            add_issue(
                "occurred_end",
                "INVALID_OCCURRENCE_RANGE",
                "error",
                "The occurrence end date precedes the start date.",
            )

    # Location
    location = incident.get("location")

    if not isinstance(location, str) or not location.strip():
        add_issue(
            "location",
            "MISSING_LOCATION",
            "warning",
            "The incident does not contain a usable location.",
        )

    # Campus classification
    if not incident.get("campus_id"):
        add_issue(
            "campus_id",
            "UNRESOLVED_CAMPUS",
            "warning",
            "The incident has not received a validated campus assignment.",
        )

    # Incident description
    nature = incident.get("nature_of_incident")

    if not isinstance(nature, str) or not nature.strip():
        add_issue(
            "nature_of_incident",
            "MISSING_INCIDENT_DESCRIPTION",
            "warning",
            "The incident description is missing.",
        )

    # Reported dates in the future
    if reported_at is not None:
        if not isinstance(reported_at, datetime):
            add_issue(
                "reported_at",
                "INVALID_REPORTED_DATE_TYPE",
                "error",
                "The reported date must be a datetime value.",
            )
        else:
            now = datetime.now(timezone.utc)

            if reported_at.utcoffset() is None:
                now = now.replace(tzinfo=None)
            else:
                reported_at = reported_at.astimezone(timezone.utc)

            if reported_at > now:
                add_issue(
                    "reported_at",
                    "FUTURE_REPORTED_DATE",
                    "warning",
                    "The reported date is later than the current time.",
                )

    return issues


def has_blocking_issues(
        issues: list[dict[str, str]],
) -> bool:
    return any(
        issue.get("severity") == "error"
        for issue in issues
    )
