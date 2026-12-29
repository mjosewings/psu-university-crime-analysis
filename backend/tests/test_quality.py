from datetime import datetime, timedelta, timezone

from app.services.quality import (
    validate_incident,
    has_blocking_issues,
)


def make_incident():
    return {
        "incident_number": "24UP12345",
        "source_record_key": "incident:24UP12345",
        "reported_at": datetime.now(timezone.utc),
        "occurred_start": datetime.now(timezone.utc),
        "occurred_end": None,
        "nature_of_incident": "Theft",
        "location": "University Park",
        "campus_id": 1,
    }


def test_valid_incident():
    issues = validate_incident(make_incident())
    assert not issues


def test_missing_source_key():
    incident = make_incident()
    incident["source_record_key"] = None

    issues = validate_incident(incident)

    assert has_blocking_issues(issues)


def test_missing_incident_number():
    incident = make_incident()
    incident["incident_number"] = None

    issues = validate_incident(incident)

    assert not has_blocking_issues(issues)
    assert any(
        issue["issue_code"] == "MISSING_INCIDENT_NUMBER"
        for issue in issues
    )


def test_invalid_occurrence_range():
    incident = make_incident()
    incident["occurred_start"] = datetime.now(timezone.utc)
    incident["occurred_end"] = (
            incident["occurred_start"] - timedelta(days=1)
    )

    issues = validate_incident(incident)

    assert has_blocking_issues(issues)


def test_unresolved_campus():
    incident = make_incident()
    incident["campus_id"] = None

    issues = validate_incident(incident)

    assert not has_blocking_issues(issues)
    assert any(
        issue["issue_code"] == "UNRESOLVED_CAMPUS"
        for issue in issues
    )


def test_invalid_reported_date_type():
    incident = make_incident()
    incident["reported_at"] = "not-a-date"

    issues = validate_incident(incident)

    assert has_blocking_issues(issues)


if __name__ == "__main__":
    test_valid_incident()
    test_missing_source_key()
    test_missing_incident_number()
    test_invalid_occurrence_range()
    test_unresolved_campus()
    test_invalid_reported_date_type()

    print("All quality validation tests passed!")
