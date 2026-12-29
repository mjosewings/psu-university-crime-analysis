
import os

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from app.services.normalization import (
    extract_campus_code,
    resolve_campus,
)

from app.core.config import settings


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_LIVE_DATABASE_TESTS") != "1",
    reason="Set RUN_LIVE_DATABASE_TESTS=1 to verify campus resolution against PostgreSQL.",
)


# Use the same database configuration as the application.
engine = create_engine(settings.DATABASE_URL)


def test_campus_resolution():
    """Test campus resolution using incident number prefixes."""

    test_cases = [
        ("24UP12345", "University Park"),
        ("24AB12345", "Abington"),
        ("24HN12345", "Hershey"),
        ("24ER12345", "Erie (Behrend)"),
        ("24BKT12345", "Beaver"),
        ("24PSHI12345", "University Park"),
    ]

    print("\n--- CAMPUS RESOLUTION TESTS ---")

    with Session(engine) as db:
        for incident_number, expected_campus in test_cases:
            result = resolve_campus(
                db=db,
                incident_number=incident_number,
            )

            actual_campus = result["campus_name"]

            assert actual_campus == expected_campus, (
                f"{incident_number}: expected {expected_campus}, "
                f"got {actual_campus}. Resolution: {result}"
            )

            print(
                f"PASS: {incident_number} -> "
                f"{actual_campus} "
                f"({result['assignment_method']})"
            )


def test_scraper_fallback():
    """Test fallback to the scraper-provided campus code."""

    print("\n--- SCRAPER CODE FALLBACK TEST ---")

    with Session(engine) as db:
        result = resolve_campus(
            db=db,
            incident_number="24XX12345",
            source_campus_code="HS",
            scraper_campus_name="Hershey",
        )

        assert result["campus_name"] == "Hershey", result

        assert (
                result["assignment_method"] == "scraper_campus_code"
        ), result

        print("PASS: Scraper code fallback")
        print(result)


def test_name_fallback():
    """Test fallback to the scraper-provided campus name."""

    print("\n--- CAMPUS NAME FALLBACK TEST ---")

    with Session(engine) as db:
        result = resolve_campus(
            db=db,
            incident_number=None,
            source_campus_code=None,
            scraper_campus_name="Abington",
        )

        assert result["campus_name"] == "Abington", result

        assert (
                result["assignment_method"] == "scraper_campus_name"
        ), result

        print("PASS: Campus name fallback")
        print(result)
def diagnose_database_connection():
    print("\n--- DATABASE CONNECTION CHECK ---")

    print(
        "Database URL:",
        engine.url.render_as_string(hide_password=True)
    )

    print("Database driver:", engine.dialect.name)

    with engine.connect() as connection:
        if engine.dialect.name == "postgresql":
            result = connection.execute(
                text("""
                    SELECT
                        current_database(),
                        current_schema(),
                        current_user
                """)
            ).one()

            print("Database:", result[0])
            print("Schema:", result[1])
            print("Database user:", result[2])

        tables = connection.execute(
            text("""
                 SELECT table_name
                 FROM information_schema.tables
                 WHERE table_schema = 'public'
                 ORDER BY table_name
                 """)
        ).scalars().all() if engine.dialect.name == "postgresql" else []

        print("Public tables:", tables)

    print("--- END DATABASE CONNECTION CHECK ---\n")

def diagnose_campus_resolution():
    """Display database and campus-code diagnostics."""

    print("\n--- CAMPUS RESOLUTION DIAGNOSTICS ---")

    with Session(engine) as db:
        incident_number = "24UP12345"

        extracted_code = extract_campus_code(
            incident_number,
            db,
        )

        campus_count = db.execute(
            text("SELECT COUNT(*) FROM campuses")
        ).scalar_one()

        code_count = db.execute(
            text("SELECT COUNT(*) FROM campus_codes")
        ).scalar_one()

        mapping = db.execute(
            text("""
                 SELECT
                     cc.source_code,
                     cc.campus_id,
                     c.campus_name
                 FROM campus_codes cc
                          JOIN campuses c
                               ON c.campus_id = cc.campus_id
                 WHERE cc.source_code = 'UP'
                 """)
        ).mappings().one_or_none()

        result = resolve_campus(
            db=db,
            incident_number=incident_number,
        )

        print("Incident number:", incident_number)
        print("Extracted campus code:", extracted_code)
        print("Campus count:", campus_count)
        print("Campus code count:", code_count)
        print("UP database mapping:", mapping)
        print("Resolution result:", result)

    print("--- END DIAGNOSTICS ---\n")


def run_all_tests():
    diagnose_database_connection()
    diagnose_campus_resolution()

    test_campus_resolution()
    test_scraper_fallback()
    test_name_fallback()

    print("\nAll normalization tests passed!")


if __name__ == "__main__":
    try:
        run_all_tests()
    finally:
        engine.dispose()