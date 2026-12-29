
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool
from sqlalchemy.orm import Session

from app.services.normalization import resolve_campus


@pytest.fixture
def db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE campuses "
            "(campus_id INTEGER PRIMARY KEY, campus_name TEXT NOT NULL)"
        ))
        connection.execute(text(
            "CREATE TABLE campus_codes "
            "(source_code TEXT PRIMARY KEY, campus_id INTEGER NOT NULL)"
        ))
        connection.execute(text(
            "INSERT INTO campuses (campus_id, campus_name) VALUES "
            "(1, 'University Park'), "
            "(2, 'Abington'), "
            "(3, 'Hershey'), "
            "(4, 'Erie (Behrend)'), "
            "(5, 'Beaver')"
        ))
        connection.execute(text(
            "INSERT INTO campus_codes (source_code, campus_id) VALUES "
            "('UP', 1), "
            "('AB', 2), "
            "('HN', 3), "
            "('ER', 4), "
            "('BKT', 5), "
            "('PSHI', 1), "
            "('HS', 3)"
        ))

    with Session(engine) as session:
        yield session
    engine.dispose()


def test_campus_resolution(db):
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


def test_scraper_fallback(db):
    """Test fallback to the scraper-provided campus code."""

    print("\n--- SCRAPER CODE FALLBACK TEST ---")

    result = resolve_campus(
        db=db,
        incident_number="24XX12345",
        source_campus_code="HS",
        scraper_campus_name="Hershey",
    )

    assert result["campus_name"] == "Hershey", result

    assert result["assignment_method"] == "scraper_campus_code", result

    print("PASS: Scraper code fallback")
    print(result)


def test_name_fallback(db):
    """Test fallback to the scraper-provided campus name."""

    print("\n--- CAMPUS NAME FALLBACK TEST ---")

    result = resolve_campus(
        db=db,
        incident_number=None,
        source_campus_code=None,
        scraper_campus_name="Abington",
    )

    assert result["campus_name"] == "Abington", result

    assert result["assignment_method"] == "scraper_campus_name", result

    print("PASS: Campus name fallback")
    print(result)