from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import requests

from app.services import psu_crime_scraper as scraper


@dataclass
class CollectionResult:
    records: list[dict[str, Any]]
    pages_fetched: int
    complete: bool
    errors: list[str] = field(default_factory=list)


def collect_incidents(
        days_back: int = 30,
        specific_campus: str | None = None,
        debug: bool = False,
        now: datetime | None = None,
) -> CollectionResult:

    if days_back < 1:
        raise ValueError("days_back must be at least 1")

    end_dt = now or datetime.now()
    start_dt = end_dt - timedelta(days=days_back)

    start_date = start_dt.strftime("%m/%d/%Y")
    end_date = end_dt.strftime("%m/%d/%Y")

    campus_filter = "All"
    campus_label = "All campuses"

    if specific_campus:
        matches = [
            item
            for item in scraper.CAMPUSES.items()
            if specific_campus.lower() in item[1].lower()
        ]

        if not matches:
            raise ValueError(
                f"Unknown campus: {specific_campus}"
            )

        filter_code, campus_label = matches[0]
        campus_filter = scraper.CAMPUS_FILTER_VALUES[filter_code]

    session = requests.Session()

    try:
        result = scraper.scrape_campus_with_stats(
            campus_filter=campus_filter,
            campus_label=campus_label,
            start_date=start_date,
            end_date=end_date,
            session=session,
            debug=debug,
        )
    finally:
        session.close()

    return CollectionResult(
        records=result["records"],
        pages_fetched=result["pages_fetched"],
        complete=result["complete"],
        errors=result["errors"],
    )
