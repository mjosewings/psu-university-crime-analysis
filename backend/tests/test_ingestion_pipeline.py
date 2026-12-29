import json
from datetime import datetime

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool
from sqlalchemy.orm import Session

from app.services import collector
from app.services.collector import CollectionResult, collect_incidents
from app.services.ingestion import run_ingestion
from app.services.normalization import (
    create_source_record_key,
    normalize_incident,
)
from app.routers.ingestion import get_ingestion_runs
from app.routers.quality import (
    QuarantineReviewUpdate,
    get_quality_summary,
    get_quarantined_record,
    list_quality_issues,
    list_quarantined_records,
    update_quarantine_review,
)
from app.db.session import get_db
from app.main import app


class FakeSession:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


@pytest.fixture
def db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    schema = (
        "CREATE TABLE campuses (campus_id INTEGER PRIMARY KEY, campus_name TEXT NOT NULL)",
        "CREATE TABLE campus_codes (source_code TEXT PRIMARY KEY, campus_id INTEGER NOT NULL)",
        "CREATE TABLE ingestion_runs (run_id INTEGER PRIMARY KEY AUTOINCREMENT, started_at DATETIME NOT NULL, finished_at DATETIME, status TEXT NOT NULL, source_url TEXT NOT NULL, lookback_days INTEGER NOT NULL, records_fetched INTEGER NOT NULL DEFAULT 0, records_inserted INTEGER NOT NULL DEFAULT 0, records_updated INTEGER NOT NULL DEFAULT 0, records_unchanged INTEGER NOT NULL DEFAULT 0, records_skipped INTEGER NOT NULL DEFAULT 0, pages_fetched INTEGER NOT NULL DEFAULT 0, error_message TEXT, metadata TEXT NOT NULL DEFAULT '{}')",
        "CREATE TABLE incidents (incident_id INTEGER PRIMARY KEY AUTOINCREMENT, incident_number TEXT, source_record_key TEXT NOT NULL UNIQUE, source_campus_code TEXT, campus_id INTEGER, reported_at DATETIME, occurred_start DATETIME, occurred_end DATETIME, occurred_raw TEXT, nature_of_incident TEXT, location TEXT, source_payload JSON NOT NULL, payload_hash TEXT NOT NULL, first_seen_at DATETIME NOT NULL, last_seen_at DATETIME NOT NULL, first_seen_run_id INTEGER, last_seen_run_id INTEGER, created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL)",
        "CREATE TABLE offense_types (offense_id INTEGER PRIMARY KEY AUTOINCREMENT, offense_code TEXT NOT NULL UNIQUE)",
        "CREATE TABLE incident_offenses (incident_id INTEGER NOT NULL, offense_id INTEGER NOT NULL, PRIMARY KEY (incident_id, offense_id))",
        "CREATE TABLE data_quality_issues (issue_id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INTEGER NOT NULL, incident_id INTEGER, field_name TEXT, issue_code TEXT NOT NULL, severity TEXT NOT NULL, details TEXT NOT NULL, resolved_at DATETIME, created_at DATETIME NOT NULL)",
        "CREATE TABLE campus_assignment_audit (audit_id INTEGER PRIMARY KEY AUTOINCREMENT, incident_id INTEGER NOT NULL, run_id INTEGER, previous_campus_id INTEGER, new_campus_id INTEGER, assignment_method TEXT NOT NULL, rationale TEXT, created_at DATETIME NOT NULL)",
        "CREATE TABLE incident_change_log (change_id INTEGER PRIMARY KEY AUTOINCREMENT, incident_id INTEGER NOT NULL, run_id INTEGER, previous_payload JSON NOT NULL, new_payload JSON NOT NULL, changed_at DATETIME NOT NULL)",
        "CREATE TABLE incident_quarantine (quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INTEGER NOT NULL, source_record_key TEXT NOT NULL, incident_number TEXT, raw_source_payload JSON NOT NULL, normalized_payload JSON NOT NULL, issue_codes JSON NOT NULL, status TEXT NOT NULL DEFAULT 'pending', created_at DATETIME NOT NULL, reviewed_at DATETIME, review_notes TEXT, UNIQUE (run_id, source_record_key))",
    )

    with engine.begin() as connection:
        for statement in schema:
            connection.execute(text(statement))
        connection.execute(
            text("INSERT INTO campuses (campus_id, campus_name) VALUES (1, 'University Park'), (2, 'Abington')")
        )
        connection.execute(
            text("INSERT INTO campus_codes (source_code, campus_id) VALUES ('UP', 1), ('AB', 2), ('PSHI', 1)")
        )

    session = Session(engine)
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


def make_record(**overrides):
    record = {
        "campus": "University Park",
        "incident_number": "24UP12345",
        "campus_code": "UP",
        "reported_datetime": "01/02/2024 10:30 AM",
        "occurred_datetime": "01/01/2024",
        "nature_of_incident": "Theft",
        "offenses": "Theft",
        "location": "University Park",
        "source_extension": "preserve me",
    }
    record.update(overrides)
    return record


def fixed_collection(records, *, complete=True, pages=2, errors=None):
    return lambda days_back, specific_campus=None: CollectionResult(
        records=records,
        pages_fetched=pages,
        complete=complete,
        errors=errors or [],
    )


def test_collector_requests_all_campuses_and_reports_partial_fetch(monkeypatch):
    session = FakeSession()
    calls = []
    raw_records = [
        {"campus": campus_name, "raw": "kept"}
        for campus_name in collector.scraper.CAMPUSES.values()
    ]

    def scrape_campus_with_stats(**kwargs):
        calls.append(kwargs)
        return {
            "records": raw_records,
            "pages_fetched": 46,
            "complete": False,
            "errors": ["one reported date could not be fetched"],
        }

    monkeypatch.setattr(collector.requests, "Session", lambda: session)
    monkeypatch.setattr(
        collector.scraper,
        "scrape_campus_with_stats",
        scrape_campus_with_stats,
    )

    result = collect_incidents(
        days_back=30,
        now=datetime(2026, 12, 29, 12, 0),
    )

    assert len(calls) == 1
    assert calls[0]["campus_filter"] == "All"
    assert calls[0]["campus_label"] == "All campuses"
    assert calls[0]["start_date"] == "11/29/2026"
    assert calls[0]["end_date"] == "12/29/2026"
    assert result.pages_fetched == 46
    assert len(result.records) == 23
    assert result.complete is False
    assert result.errors == ["one reported date could not be fetched"]
    assert result.records[0]["raw"] == "kept"
    assert session.closed


def test_collector_can_limit_to_one_campus(monkeypatch):
    session = FakeSession()
    calls = []

    def scrape_campus_with_stats(**kwargs):
        calls.append(kwargs)
        return {"records": [], "pages_fetched": 1, "complete": True, "errors": []}

    monkeypatch.setattr(collector.requests, "Session", lambda: session)
    monkeypatch.setattr(
        collector.scraper,
        "scrape_campus_with_stats",
        scrape_campus_with_stats,
    )

    result = collect_incidents(specific_campus="Abington")

    assert len(calls) == 1
    assert calls[0]["campus_label"] == "Abington"
    assert calls[0]["campus_filter"] == "2"
    assert result.complete


def test_scraper_uses_live_reported_date_filter_and_numeric_campus_ids(monkeypatch):
    class FakeResponse:
        text = "<html>" + "x" * 500 + "</html>"

        def raise_for_status(self):
            return None

    class FakeRequestSession(FakeSession):
        def __init__(self):
            super().__init__()
            self.headers = {}
            self.requests = []

        def get(self, url, params, timeout):
            self.requests.append((url, params, timeout))
            return FakeResponse()

    session = FakeRequestSession()
    monkeypatch.setattr(
        collector.scraper._scraper,
        "parse_incidents",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(collector.scraper._scraper.time, "sleep", lambda seconds: None)

    result = collector.scraper.scrape_campus_with_stats(
        campus_filter="1",
        campus_label="University Park",
        start_date="12/27/2026",
        end_date="12/28/2026",
        session=session,
    )

    assert result["complete"]
    assert result["pages_fetched"] == 2
    assert [request[1] for request in session.requests] == [
        {
            "title": "1",
            "page": 0,
            "field_reported_value_2": "2026-12-27",
        },
        {
            "title": "1",
            "page": 0,
            "field_reported_value_2": "2026-12-28",
        },
    ]
    assert all(request[2] == 8 for request in session.requests)


def test_scraper_extracts_four_letter_campus_code():
    html = """
        <div class="views-row">
            <span class="field--name-title">PSHI-2026-12-I-143586</span>
            <div class="field--name-field-reported">
                <div class="field__item">12/27/2026 9:57 PM</div>
            </div>
        </div>
    """

    record = collector.scraper.parse_incidents(html, "All campuses")[0]

    assert record["incident_number"] == "PSHI-2026-12-I-143586"
    assert record["campus_code"] == "PSHI"


def test_scraper_preserves_multiple_offense_fields():
    html = """
        <div class="views-row">
            <span class="field--name-title">24UP12345</span>
            <div class="field--name-field-reported">
                <div class="field__item">12/27/2026 9:57 PM</div>
            </div>
            <div class="field--name-field-offenses1">
                <div class="field__item">Theft</div>
                <div class="field__item">Criminal Trespass</div>
            </div>
        </div>
    """

    record = collector.scraper.parse_incidents(html, "All campuses")[0]

    assert record["offenses"] == "Theft\nCriminal Trespass"


def test_scraper_marks_collection_partial_when_an_incident_block_cannot_be_parsed(
        monkeypatch,
):
    class FakeResponse:
        text = "<html><div class='views-row'></div>" + "x" * 600 + "</html>"

        def raise_for_status(self):
            return None

    class FakeRequestSession(FakeSession):
        def __init__(self):
            super().__init__()
            self.headers = {}

        def get(self, url, params, timeout):
            return FakeResponse()

    monkeypatch.setattr(collector.scraper._scraper.time, "sleep", lambda seconds: None)

    result = collector.scraper.scrape_campus_with_stats(
        campus_filter="1",
        campus_label="University Park",
        start_date="12/27/2026",
        end_date="12/27/2026",
        session=FakeRequestSession(),
    )

    assert result["complete"] is False
    assert result["pages_fetched"] == 1
    assert any("incident block 0" in error for error in result["errors"])


def test_normalization_resolves_hyphenated_pshi_number_from_database(db):
    record = make_record(
        campus="All campuses",
        campus_code=None,
        incident_number="PSHI-2026-12-I-143586",
    )

    normalized = normalize_incident(db, record)

    assert normalized["source_campus_code"] == "PSHI"
    assert normalized["campus_id"] == 1
    assert normalized["assignment_method"] == "incident_number_code"


def test_ingestion_inserts_then_reruns_without_duplicate_and_preserves_source(db):
    records = [make_record()]

    first = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection(records),
    )
    second = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection(records),
    )

    assert first["status"] == "completed"
    assert first["records_inserted"] == 1
    assert first["records_fetched"] == 1
    assert first["pages_fetched"] == 2
    assert second["records_unchanged"] == 1
    assert db.execute(text("SELECT COUNT(*) FROM incidents")).scalar_one() == 1
    assert db.execute(text("SELECT COUNT(*) FROM incident_offenses")).scalar_one() == 1
    assert db.execute(text("SELECT COUNT(*) FROM incident_change_log")).scalar_one() == 0

    payload = db.execute(text("SELECT source_payload FROM incidents")).scalar_one()
    if isinstance(payload, str):
        payload = json.loads(payload)
    assert payload["source_record"]["source_extension"] == "preserve me"


def test_invalid_record_is_logged_while_valid_record_is_ingested(db):
    records = [
        make_record(incident_number="24UPBAD", reported_datetime="not a date"),
        make_record(incident_number="24ABGOOD", campus="Abington", campus_code="AB"),
    ]

    result = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection(records),
    )

    assert result["status"] == "partial"
    assert result["records_skipped"] == 1
    assert result["records_inserted"] == 1
    issue = db.execute(
        text("SELECT issue_code, severity FROM data_quality_issues")
    ).one()
    assert issue == ("INVALID_REPORTED_DATE", "error")
    assert db.execute(text("SELECT COUNT(*) FROM incidents")).scalar_one() == 1


def test_blocked_records_preserve_raw_payload_and_history_per_run(db):
    raw_record = make_record(
        incident_number="24UPBAD",
        reported_datetime="not a date",
    )

    first = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([raw_record, raw_record]),
    )
    second = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([raw_record]),
    )

    rows = db.execute(
        text("""
             SELECT run_id, source_record_key, raw_source_payload,
                    normalized_payload, issue_codes, status
             FROM incident_quarantine
             ORDER BY quarantine_id
             """)
    ).all()

    assert first["records_skipped"] == 2
    assert second["records_skipped"] == 1
    assert len(rows) == 2
    assert rows[0].run_id == first["run_id"]
    assert rows[1].run_id == second["run_id"]
    assert rows[0].source_record_key == "psu:24UPBAD"
    for row in rows:
        raw_payload = json.loads(row.raw_source_payload)
        normalized_payload = json.loads(row.normalized_payload)
        issue_codes = json.loads(row.issue_codes)
        assert raw_payload["source_extension"] == "preserve me"
        assert raw_payload["reported_datetime"] == "not a date"
        assert normalized_payload["reported_at"] is None
        assert issue_codes == ["INVALID_REPORTED_DATE"]
        assert row.status == "pending"

    assert db.execute(
        text("SELECT COUNT(*) FROM incidents")
    ).scalar_one() == 0


def test_normalization_failure_is_quarantined_with_original_record(db, monkeypatch):
    import app.services.ingestion as ingestion_service

    raw_record = make_record(incident_number="24UPNORMALIZE")
    monkeypatch.setattr(
        ingestion_service,
        "normalize_incident",
        lambda _db, _record: (_ for _ in ()).throw(ValueError("bad source row")),
    )

    result = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([raw_record]),
    )

    row = db.execute(
        text("""
             SELECT source_record_key, raw_source_payload,
                    normalized_payload, issue_codes
             FROM incident_quarantine
             """)
    ).one()
    assert result["records_skipped"] == 1
    assert row.source_record_key == "psu:24UPNORMALIZE"
    assert json.loads(row.raw_source_payload)["source_extension"] == "preserve me"
    assert json.loads(row.normalized_payload) == {}
    assert json.loads(row.issue_codes) == ["INGESTION_RECORD_FAILED"]


def test_quarantine_review_endpoints_preserve_incident_separation(db):
    run = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([
            make_record(incident_number="24UPREVIEW", reported_datetime="not a date"),
        ]),
    )

    listing = list_quarantined_records(
        status="pending",
        run_id=run["run_id"],
        limit=50,
        offset=0,
        db=db,
    )
    assert listing["total"] == 1
    quarantine_id = listing["data"][0]["quarantine_id"]
    detail = get_quarantined_record(quarantine_id, db)
    assert detail["raw_source_payload"]["incident_number"] == "24UPREVIEW"

    issues = list_quality_issues(
        severity="error",
        resolved=False,
        run_id=run["run_id"],
        limit=50,
        offset=0,
        db=db,
    )
    assert issues["total"] == 1
    assert issues["data"][0]["issue_code"] == "INVALID_REPORTED_DATE"

    reviewed = update_quarantine_review(
        quarantine_id,
        QuarantineReviewUpdate(
            status="reviewed",
            review_notes="Source date needs correction.",
        ),
        db,
    )
    assert reviewed["status"] == "reviewed"
    assert reviewed["reviewed_at"] is not None
    assert reviewed["review_notes"] == "Source date needs correction."
    assert db.execute(
        text("SELECT COUNT(*) FROM incidents")
    ).scalar_one() == 0


def test_quality_summary_returns_live_run_and_review_counts(db):
    run = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([
            make_record(incident_number="24UPSUMMARY", reported_datetime="not a date"),
        ]),
    )

    summary = get_quality_summary(db)

    assert summary["latest_run_id"] == run["run_id"]
    assert summary["latest_run_rejected"] == 1
    assert summary["statuses"] == {"pending": 1, "reviewed": 0, "resolved": 0}
    assert summary["issue_categories"] == [{
        "code": "INVALID_REPORTED_DATE",
        "label": "Invalid Reported Date",
        "count": 1,
    }]


def test_source_identity_normalizes_incident_number_case(db):
    normalized = normalize_incident(
        db,
        make_record(incident_number="24up12345"),
    )

    assert normalized["incident_number"] == "24UP12345"
    assert normalized["source_record_key"] == "psu:24UP12345"
    assert create_source_record_key(
        "24up12345",
        make_record(),
    ) == "psu:24UP12345"


def test_quality_lists_report_unpaginated_totals(db):
    run = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([
            make_record(incident_number="24UPTOTAL1", reported_datetime="not a date"),
            make_record(incident_number="24UPTOTAL2", reported_datetime="not a date"),
        ]),
    )

    quarantine = list_quarantined_records(
        status="pending",
        run_id=run["run_id"],
        limit=1,
        offset=0,
        db=db,
    )
    issues = list_quality_issues(
        severity="error",
        run_id=run["run_id"],
        limit=1,
        offset=0,
        db=db,
    )

    assert quarantine["total"] == 2
    assert len(quarantine["data"]) == 1
    assert issues["total"] == 2
    assert len(issues["data"]) == 1


def test_quality_http_routes_and_patch_cors(db):
    run = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([
            make_record(incident_number="24UPHTTP", reported_datetime="not a date"),
        ]),
    )
    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_db] = lambda: db

    try:
        with TestClient(app) as client:
            summary = client.get("/api/quality/summary")
            listing = client.get(
                "/api/quality/quarantine",
                params={"run_id": run["run_id"], "status": "pending"},
            )
            assert summary.status_code == 200
            assert summary.json()["latest_run_rejected"] == 1
            assert listing.status_code == 200
            assert listing.json()["total"] == 1
            record = listing.json()["data"][0]
            assert record["raw_source_payload"]["incident_number"] == "24UPHTTP"

            updated = client.patch(
                f"/api/quality/quarantine/{record['quarantine_id']}",
                json={"status": "reviewed", "review_notes": "Checked."},
            )
            assert updated.status_code == 200
            assert updated.json()["status"] == "reviewed"
            assert updated.json()["review_notes"] == "Checked."

            preflight = client.options(
                f"/api/quality/quarantine/{record['quarantine_id']}",
                headers={
                    "Origin": "http://localhost:5173",
                    "Access-Control-Request-Method": "PATCH",
                },
            )
            assert preflight.status_code == 200
            assert "PATCH" in preflight.headers["access-control-allow-methods"]
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_duplicate_in_same_fetch_does_not_create_duplicate_incident(db):
    result = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([make_record(), make_record()]),
    )

    assert result["status"] == "partial"
    assert result["records_inserted"] == 1
    assert result["records_skipped"] == 1
    assert db.execute(text("SELECT COUNT(*) FROM incidents")).scalar_one() == 1
    issue = db.execute(
        text("SELECT issue_code FROM data_quality_issues")
    ).scalar_one()
    assert issue == "DUPLICATE_SOURCE_RECORD"


def test_missing_offenses_do_not_delete_existing_relationships(db):
    initial = [make_record()]
    run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection(initial),
    )

    changed = [make_record(offenses="", location="Updated location")]
    result = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection(changed),
    )

    assert result["records_updated"] == 1
    assert db.execute(text("SELECT COUNT(*) FROM incident_offenses")).scalar_one() == 1
    assert db.execute(text("SELECT COUNT(*) FROM incident_change_log")).scalar_one() == 1


def test_campus_reassignment_is_audited(db):
    run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([make_record()]),
    )
    db.execute(
        text("UPDATE campus_codes SET campus_id = 2 WHERE source_code = 'UP'")
    )
    db.commit()

    result = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([make_record()]),
    )

    assert result["records_updated"] == 1
    audit = db.execute(
        text("""
             SELECT previous_campus_id, new_campus_id
             FROM campus_assignment_audit
             ORDER BY audit_id DESC
             LIMIT 1
             """)
    ).one()
    assert audit == (1, 2)


def test_partial_fetch_is_recorded_as_partial_run(db):
    result = run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection(
            [make_record()],
            complete=False,
            errors=["one campus could not be fetched"],
        ),
    )

    assert result["status"] == "partial"
    assert "one campus could not be fetched" in result["error_message"]
    stored = db.execute(
        text("SELECT status, records_inserted FROM ingestion_runs WHERE run_id = :run_id"),
        {"run_id": result["run_id"]},
    ).one()
    assert stored == ("partial", 1)


def test_ingestion_history_uses_the_database_run_columns(db):
    run_ingestion(
        db,
        source_url="https://example.test/crime-log",
        days_back=30,
        collect_fn=fixed_collection([]),
    )

    result = get_ingestion_runs(limit=1, db=db)

    assert result["total"] == 1
    assert result["data"][0]["fetched_count"] == 0
    assert result["data"][0]["inserted_count"] == 0
    assert result["data"][0]["page_count"] == 2