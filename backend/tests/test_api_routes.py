import os
from datetime import datetime

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import text

from app.db.session import engine, get_db
from app.main import app


class FakeResult:
    def __init__(self, rows=None, value=None):
        self.rows = rows or []
        self.value = value

    def mappings(self):
        return self

    def one(self):
        return self.rows[0]

    def all(self):
        return self.rows

    def scalar_one(self):
        return self.value


class OverviewDatabase:
    def execute(self, query, params=None):
        sql = str(query)

        if "AS total_incidents" in sql:
            return FakeResult([{
                "total_incidents": 42,
                "incidents_last_30_days": 5,
            }])
        if "FROM campuses" in sql and "COUNT(*)" in sql:
            return FakeResult(value=23)
        if "FROM campuses c" in sql:
            return FakeResult([{
                "campus_id": 1,
                "campus_name": "University Park",
                "incident_count": 30,
            }])
        if "TO_CHAR(" in sql:
            return FakeResult([{
                "month": "2026-12",
                "incident_count": 8,
            }])
        if "FROM offense_types ot" in sql:
            return FakeResult([{
                "offense_code": "THEFT",
                "offense_description": "Theft",
                "incident_count": 12,
            }])

        raise AssertionError(f"Unexpected overview query: {sql}")


class IncidentDatabase:
    def __init__(self):
        self.calls = []

    def execute(self, query, params=None):
        sql = str(query)
        params = params or {}
        self.calls.append((sql, params))

        if "SELECT COUNT(*)" in sql:
            return FakeResult(value=2)

        return FakeResult([{
            "incident_id": 101,
            "incident_number": "26UP00101",
            "campus_id": 1,
            "campus_name": "University Park",
            "reported_at": datetime(2026, 12, 20, 10, 0),
            "occurred_start": datetime(2026, 12, 19, 9, 0),
            "occurred_end": None,
            "nature_of_incident": "Theft",
            "location": "Campus building",
            "offenses": ["THEFT"],
        }])


def test_overview_endpoint_returns_aggregate_statistics():
    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_db] = lambda: OverviewDatabase()

    try:
        with TestClient(app) as client:
            response = client.get("/api/v1/overview/")

        assert response.status_code == 200
        assert response.json() == {
            "total_incidents": 42,
            "incidents_last_30_days": 5,
            "active_campuses": 23,
            "campus_breakdown": [{
                "campus_id": 1,
                "campus_name": "University Park",
                "incident_count": 30,
            }],
            "monthly_trend": [{"month": "2026-12", "incident_count": 8}],
            "top_offenses": [{
                "offense_code": "THEFT",
                "offense_description": "Theft",
                "incident_count": 12,
            }],
        }
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_incident_endpoint_applies_filters_and_pagination():
    database = IncidentDatabase()
    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_db] = lambda: database

    try:
        with TestClient(app) as client:
            response = client.get(
                "/api/v1/incidents/",
                params={
                    "campus_id": 1,
                    "start_date": "2026-12-01",
                    "end_date": "2026-12-29",
                    "limit": 10,
                    "offset": 20,
                },
            )

        assert response.status_code == 200
        payload = response.json()
        assert payload["total"] == 2
        assert payload["limit"] == 10
        assert payload["offset"] == 20
        assert payload["data"][0]["incident_number"] == "26UP00101"
        assert len(database.calls) == 2
        for sql, params in database.calls:
            assert "i.campus_id = :campus_id" in sql
            assert "i.reported_at >= CAST(:start_date AS date)" in sql
            assert "i.reported_at < CAST(:end_date AS date) + INTERVAL '1 day'" in sql
            assert params["campus_id"] == 1
            assert params["start_date"].isoformat() == "2026-12-01"
            assert params["end_date"].isoformat() == "2026-12-29"
            assert params["limit"] == 10
            assert params["offset"] == 20
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_incident_api_errors_share_the_standard_error_envelope():
    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_db] = lambda: IncidentDatabase()

    try:
        with TestClient(app) as client:
            invalid_range = client.get(
                "/api/v1/incidents/",
                params={"start_date": "2026-12-29", "end_date": "2026-12-01"},
            )
            invalid_query = client.get(
                "/api/v1/incidents/",
                params={"limit": 0},
            )
            not_found = client.get("/route-that-does-not-exist")

        assert invalid_range.status_code == 400
        assert invalid_range.json() == {
            "error": {
                "code": "HTTP_400",
                "message": "start_date cannot be after end_date",
                "details": None,
            },
        }
        assert invalid_query.status_code == 422
        assert invalid_query.json()["error"]["code"] == "VALIDATION_ERROR"
        assert invalid_query.json()["error"]["message"] == "Request validation failed."
        assert invalid_query.json()["error"]["details"]
        assert not_found.status_code == 404
        assert not_found.json()["error"] == {
            "code": "HTTP_404",
            "message": "Not Found",
            "details": None,
        }
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_unexpected_api_errors_use_a_safe_standard_envelope():
    class BrokenDatabase:
        def execute(self, query, params=None):
            raise RuntimeError("database connection details")

    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_db] = lambda: BrokenDatabase()

    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.get("/api/v1/overview/")

        assert response.status_code == 500
        assert response.json() == {
            "error": {
                "code": "INTERNAL_SERVER_ERROR",
                "message": "An unexpected error occurred.",
                "details": None,
            },
        }
        assert "database connection details" not in response.text
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_analytics_endpoints_return_filtered_aggregates():
    class AnalyticsDatabase:
        def __init__(self):
            self.calls = []

        def execute(self, query, params=None):
            sql = str(query)
            params = params or {}
            self.calls.append((sql, params))

            if "FROM campuses c" in sql:
                return FakeResult([{
                    "campus_id": 1,
                    "campus_name": "University Park",
                    "incident_count": 4,
                }])
            if "JOIN offense_types ot" in sql:
                return FakeResult([{
                    "offense_code": "THEFT",
                    "offense_description": "Theft",
                    "incident_count": 3,
                }])
            if "DATE_TRUNC" in sql:
                return FakeResult([{
                    "period": "2026-12-01",
                    "incident_count": 2,
                }])

            raise AssertionError(f"Unexpected analytics query: {sql}")

    database = AnalyticsDatabase()
    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_db] = lambda: database

    try:
        with TestClient(app) as client:
            campuses = client.get(
                "/api/v1/analytics/campuses",
                params={
                    "campus_id": 1,
                    "start_date": "2026-12-01",
                    "end_date": "2026-12-29",
                },
            )
            offenses = client.get(
                "/api/v1/analytics/offenses",
                params={
                    "campus_id": 1,
                    "start_date": "2026-12-01",
                    "end_date": "2026-12-29",
                },
            )
            trends = client.get(
                "/api/v1/analytics/trends",
                params={
                    "campus_id": 1,
                    "start_date": "2026-12-01",
                    "end_date": "2026-12-29",
                    "interval": "day",
                },
            )

        assert campuses.status_code == 200
        assert campuses.json() == [{
            "campus_id": 1,
            "campus_name": "University Park",
            "incident_count": 4,
        }]
        assert offenses.status_code == 200
        assert offenses.json() == [{
            "offense_code": "THEFT",
            "offense_description": "Theft",
            "incident_count": 3,
        }]
        assert trends.status_code == 200
        assert trends.json() == [{
            "period": "2026-12-01",
            "incident_count": 2,
        }]

        assert len(database.calls) == 3
        for sql, params in database.calls:
            assert "campus_id" in sql
            assert params["campus_id"] == 1
            assert params["start_date"].isoformat() == "2026-12-01"
            assert params["end_date"].isoformat() == "2026-12-29"
            assert "COALESCE(i.reported_at, i.occurred_start)" in sql
        assert database.calls[2][1]["interval"] == "day"
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_analytics_endpoints_reject_reversed_date_ranges():
    previous_overrides = app.dependency_overrides.copy()

    try:
        with TestClient(app) as client:
            response = client.get(
                "/api/v1/analytics/trends",
                params={
                    "start_date": "2026-12-29",
                    "end_date": "2026-12-01",
                },
            )

        assert response.status_code == 400
        assert response.json()["error"]["message"] == (
            "start_date cannot be after end_date"
        )
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_DATABASE_TESTS") != "1",
    reason="Set RUN_LIVE_DATABASE_TESTS=1 to verify aggregates against PostgreSQL.",
)
def test_live_aggregate_endpoints_match_postgresql_queries():
    with TestClient(app) as client:
        overview_response = client.get("/api/v1/overview/")
        campus_response = client.get("/api/v1/analytics/campuses")
        offense_response = client.get("/api/v1/analytics/offenses")
        trend_response = client.get(
            "/api/v1/analytics/trends",
            params={"interval": "month"},
        )

    for response in (
            overview_response,
            campus_response,
            offense_response,
            trend_response,
    ):
        assert response.status_code == 200, response.text

    with engine.connect() as connection:
        totals = connection.execute(text("""
            SELECT
                COUNT(*)::INTEGER AS total_incidents,
                COUNT(*) FILTER (
                    WHERE reported_at >= NOW() - CAST(:window AS INTERVAL)
                )::INTEGER AS incidents_last_30_days
            FROM incidents
        """), {"window": "30 days"}).mappings().one()
        active_campuses = connection.execute(text("""
            SELECT COUNT(*)::INTEGER
            FROM campuses
            WHERE is_active = TRUE
        """)).scalar_one()
        overview_campuses = connection.execute(text("""
            SELECT
                c.campus_id,
                c.campus_name,
                COUNT(i.incident_id)::INTEGER AS incident_count
            FROM campuses c
            LEFT JOIN incidents i ON i.campus_id = c.campus_id
            WHERE c.is_active = TRUE
            GROUP BY c.campus_id, c.campus_name
            ORDER BY incident_count DESC, c.campus_name ASC
        """)).mappings().all()
        monthly = connection.execute(text("""
            SELECT
                TO_CHAR(
                    DATE_TRUNC('month', COALESCE(reported_at, occurred_start)),
                    'YYYY-MM'
                ) AS month,
                COUNT(*)::INTEGER AS incident_count
            FROM incidents
            WHERE COALESCE(reported_at, occurred_start)
                >= DATE_TRUNC('month', NOW()) - INTERVAL '11 months'
            GROUP BY DATE_TRUNC('month', COALESCE(reported_at, occurred_start))
            ORDER BY DATE_TRUNC('month', COALESCE(reported_at, occurred_start))
        """)).mappings().all()
        top_offenses = connection.execute(text("""
            SELECT
                ot.offense_code,
                ot.description AS offense_description,
                COUNT(DISTINCT io.incident_id)::INTEGER AS incident_count
            FROM offense_types ot
            JOIN incident_offenses io ON io.offense_id = ot.offense_id
            GROUP BY ot.offense_id, ot.offense_code, ot.description
            ORDER BY incident_count DESC, ot.offense_code ASC
            LIMIT 10
        """)).mappings().all()
        analytics_campuses = connection.execute(text("""
            SELECT
                c.campus_id,
                c.campus_name,
                COUNT(i.incident_id)::INTEGER AS incident_count
            FROM campuses c
            JOIN incidents i ON i.campus_id = c.campus_id
            GROUP BY c.campus_id, c.campus_name
            ORDER BY incident_count DESC, c.campus_name ASC
        """)).mappings().all()
        analytics_offenses = connection.execute(text("""
            SELECT
                ot.offense_code,
                ot.description AS offense_description,
                COUNT(DISTINCT i.incident_id)::INTEGER AS incident_count
            FROM incidents i
            JOIN incident_offenses io ON io.incident_id = i.incident_id
            JOIN offense_types ot ON ot.offense_id = io.offense_id
            GROUP BY ot.offense_id, ot.offense_code, ot.description
            ORDER BY incident_count DESC, ot.offense_code ASC
            LIMIT 10
        """)).mappings().all()
        analytics_trends = connection.execute(text("""
            SELECT
                TO_CHAR(
                    DATE_TRUNC('month', COALESCE(reported_at, occurred_start)),
                    'YYYY-MM'
                ) AS period,
                COUNT(*)::INTEGER AS incident_count
            FROM incidents
            WHERE COALESCE(reported_at, occurred_start) IS NOT NULL
            GROUP BY DATE_TRUNC('month', COALESCE(reported_at, occurred_start))
            ORDER BY DATE_TRUNC('month', COALESCE(reported_at, occurred_start))
        """)).mappings().all()

    assert overview_response.json() == {
        "total_incidents": totals["total_incidents"],
        "incidents_last_30_days": totals["incidents_last_30_days"],
        "active_campuses": active_campuses,
        "campus_breakdown": [dict(row) for row in overview_campuses],
        "monthly_trend": [dict(row) for row in monthly],
        "top_offenses": [dict(row) for row in top_offenses],
    }
    assert campus_response.json() == [dict(row) for row in analytics_campuses]
    assert offense_response.json() == [dict(row) for row in analytics_offenses]
    assert trend_response.json() == [dict(row) for row in analytics_trends]