"""
Penn State Daily Crime Log Scraper (Fixed & Enhanced)
Scrapes https://www.police.psu.edu/daily-crime-log for all campuses
and builds a SQLite database with the results.

Usage:
    python3 psu_crime_scraper.py              # scrape last 30 days (default)
    python3 psu_crime_scraper.py --days 60   # scrape last 60 days
    python3 psu_crime_scraper.py --campus "University Park"  # specific campus
    python3 psu_crime_scraper.py --debug     # enable debug output
"""

import sqlite3
import re
import json
import sys
import time
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Dict

import requests
from bs4 import BeautifulSoup

# ── Configuration ──────────────────────────────────────────────────────────

BASE_URL = "https://www.police.psu.edu/daily-crime-log-bu"
DB_PATH = "psu_crime_log.db"
DEBUG_HTML_DIR = Path("debug_html")

CAMPUSES = {
    "Univ Park":     "University Park",
    "Abington":      "Abington",
    "Altoona":       "Altoona",
    "Beaver":        "Beaver",
    "Behrend":       "Erie (Behrend)",
    "Berks":         "Berks",
    "Brandywine":    "Brandywine",
    "Dickinson Law": "Dickinson Law",
    "DuBois":        "DuBois",
    "Fayette":       "Fayette",
    "Grtr Algny":    "Greater Allegheny",
    "Grt Valley":    "Great Valley",
    "Harrisburg":    "Harrisburg",
    "Hazleton":      "Hazleton",
    "Hershey":       "Hershey",
    "Lehigh Val":    "Lehigh Valley",
    "Mont Alto":     "Mont Alto",
    "New Ken":       "New Kensington",
    "Schuylkill":    "Schuylkill",
    "Shenango":      "Shenango",
    "Wlks-Barre":    "Wilkes-Barre",
    "Wrthn Scrn":    "Worthington Scranton",
    "York":          "York",
}
CAMPUS_FILTER_VALUES = {
    filter_code: str(index)
    for index, filter_code in enumerate(CAMPUSES, start=1)
}

# Campus code mapping for incident numbers
CAMPUS_CODES = {
    "UP": "University Park",
    "AB": "Abington",
    "AL": "Altoona",
    "BK": "Beaver",
    "BE": "Erie (Behrend)",
    "BR": "Berks",
    "BW": "Brandywine",
    "DL": "Dickinson Law",
    "DB": "DuBois",
    "FA": "Fayette",
    "GA": "Greater Allegheny",
    "GV": "Great Valley",
    "HB": "Harrisburg",
    "HZ": "Hazleton",
    "HS": "Hershey",
    "LV": "Lehigh Valley",
    "MA": "Mont Alto",
    "NK": "New Kensington",
    "SK": "Schuylkill",
    "SH": "Shenango",
    "WB": "Wilkes-Barre",
    "WS": "Worthington Scranton",
    "YK": "York",
    # Temporary/alternate codes seen in incident numbers
    "HN": "Hershey",
    "ER": "Erie (Behrend)",
    "BKT": "Beaver",
    "SL": "Schuylkill",
    "DS": "DuBois",
    "FE": "Fayette",
    "ABT": "Abington",
    "PSHI": "University Park",  # Penn State Hershey incidents
}

# Reverse mapping
CAMPUS_NAME_TO_CODE = {v: k for k, v in CAMPUS_CODES.items()}

# ── Logging Setup ──────────────────────────────────────────────────────────

def setup_logging(debug=False):
    """Configure logging based on debug flag."""
    level = logging.DEBUG if debug else logging.INFO
    logging.basicConfig(
        level=level,
        format='%(asctime)s [%(levelname)s] %(message)s',
        datefmt='%H:%M:%S'
    )
    return logging.getLogger(__name__)

logger = logging.getLogger(__name__)

# ── Parsing ────────────────────────────────────────────────────────────────

def save_debug_html(html: str, campus: str, page: int):
    """Save HTML to file for debugging."""
    DEBUG_HTML_DIR.mkdir(exist_ok=True)
    filepath = DEBUG_HTML_DIR / f"{campus.replace(' ', '_')}_page{page}.html"
    with open(filepath, 'w', encoding='utf-8') as f:
        f.write(html)
    logger.debug(f"Saved debug HTML to {filepath}")

def parse_incidents(
        html: str,
        campus_label: str,
        debug=False,
        parse_errors: List[str] = None,
) -> List[Dict]:
    """
    Parse incident records from the crime log HTML page.

    The page structure uses .views-row for each incident, with structured HTML fields.
    Fields are in divs with class "field__item" under labeled containers.
    """
    soup = BeautifulSoup(html, "html.parser")
    incidents = []

    # Find all incident blocks
    blocks = soup.select(".views-row")

    if not blocks:
        logger.debug(f"No incident blocks found for {campus_label}")
        if debug:
            logger.debug("HTML preview:")
            logger.debug(soup.prettify()[:2000])
        return incidents

    for idx, block in enumerate(blocks):
        incident = {
            "campus": campus_label,
            "incident_number": "",
            "campus_code": CAMPUS_NAME_TO_CODE.get(campus_label, ""),
            "reported_datetime": "",
            "occurred_datetime": "",
            "nature_of_incident": "",
            "offenses": "",
            "location": "",
        }

        try:
            # Extract Incident Number from h2 or title field
            incident_elem = block.select_one("span.field--name-title")
            if incident_elem:
                incident["incident_number"] = incident_elem.get_text(strip=True)
                # Extract campus code from incident number (e.g., "24UP12345" -> "UP")
                code_match = re.match(
                    r'(?:\d{2})?([A-Z]{2,4})(?=\d|-|$)',
                    incident["incident_number"].upper(),
                )
                if code_match:
                    incident["campus_code"] = code_match.group(1)

            # Extract Reported datetime
            reported_elem = block.select_one("div.field--name-field-reported .field__item")
            if reported_elem:
                incident["reported_datetime"] = reported_elem.get_text(strip=True)

            # Extract Occurred datetime (may be a range)
            occurred_elem = block.select_one("div.field--name-field-occurred .field__item")
            if occurred_elem:
                incident["occurred_datetime"] = occurred_elem.get_text(strip=True)

            # Extract Nature of Incident
            nature_elem = block.select_one("div.field--name-field-nature-of-incident1 .field__item")
            if nature_elem:
                incident["nature_of_incident"] = nature_elem.get_text(strip=True)

            # Extract Offenses
            offenses_elem = block.select_one("div.field--name-field-offenses1 .field__item")
            if offenses_elem:
                incident["offenses"] = offenses_elem.get_text(strip=True)

            # Extract Location
            location_elem = block.select_one("div.field--name-field-location .field__item")
            if location_elem:
                incident["location"] = location_elem.get_text(strip=True)

            if debug and idx == 0:
                logger.debug(f"First incident parsed:")
                logger.debug(f"  Number: {incident['incident_number']}")
                logger.debug(f"  Reported: {incident['reported_datetime']}")
                logger.debug(f"  Nature: {incident['nature_of_incident']}")

            # Only add if we have at least some data
            if any([
                incident.get("incident_number"),
                incident.get("reported_datetime"),
                incident.get("nature_of_incident")
            ]):
                incidents.append(incident)
            else:
                logger.debug(f"Skipping empty incident block {idx}")
                if parse_errors is not None:
                    parse_errors.append(
                        f"incident block {idx} contained no identifying fields"
                    )

        except Exception as e:
            logger.debug(f"Error parsing incident block {idx}: {e}")
            if parse_errors is not None:
                parse_errors.append(
                    f"incident block {idx} could not be parsed: {e}"
                )
            continue

    return incidents

# ── Scraping ───────────────────────────────────────────────────────────────

def scrape_campus(campus_filter: str, campus_label: str,
                  start_date: str = None, end_date: str = None,
                  session: requests.Session = None,
                  max_pages: int = 100,
                  debug: bool = False) -> List[Dict]:
    """Scrape all pages for a campus and return its incidents."""
    result = scrape_campus_with_stats(
        campus_filter=campus_filter,
        campus_label=campus_label,
        start_date=start_date,
        end_date=end_date,
        session=session,
        max_pages=max_pages,
        debug=debug,
    )

    return result["records"]


def _reported_dates(
        start_date: str = None,
        end_date: str = None,
) -> List[datetime | None]:
    if not start_date and not end_date:
        return [None]

    def parse_date(value: str) -> datetime:
        for date_format in ("%Y-%m-%d", "%m/%d/%Y"):
            try:
                return datetime.strptime(value, date_format)
            except ValueError:
                continue
        raise ValueError(f"Unsupported reported-date format: {value}")

    start = parse_date(start_date or end_date)
    end = parse_date(end_date or start_date)

    if start > end:
        raise ValueError("start_date cannot be after end_date")

    dates = []
    current = start

    while current <= end:
        dates.append(current)
        current += timedelta(days=1)

    return dates


def scrape_campus_with_stats(campus_filter: str, campus_label: str,
                             start_date: str = None, end_date: str = None,
                             session: requests.Session = None,
                             max_pages: int = 100,
                             debug: bool = False) -> Dict:
    """Return campus records together with fetch completion details."""
    try:
        report_dates = _reported_dates(start_date, end_date)
    except ValueError as exc:
        return {
            "records": [],
            "pages_fetched": 0,
            "complete": False,
            "errors": [str(exc)],
        }

    s = session or requests.Session()
    owns_session = session is None
    s.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.5",
    })

    all_incidents = []
    pages_fetched = 0
    errors = []
    complete = True

    try:
        for reported_date in report_dates:
            page = 0
            consecutive_empty = 0
            date_complete = False

            while page < max_pages:
                params = {"title": campus_filter, "page": page}

                if reported_date is not None:
                    params["field_reported_value_2"] = (
                        reported_date.strftime("%Y-%m-%d")
                    )

                try:
                    logger.debug(
                        f"Fetching {campus_label} page {page} for {reported_date}"
                    )
                    response = s.get(BASE_URL, params=params, timeout=8)
                    response.raise_for_status()
                    pages_fetched += 1

                    if debug:
                        save_debug_html(response.text, campus_label, page)

                    if len(response.text) < 500:
                        errors.append(
                            f"{campus_label} page {page} returned a suspiciously short response."
                        )
                        complete = False
                        break

                    page_parse_errors = []
                    incidents = parse_incidents(
                        response.text,
                        campus_label,
                        debug=debug,
                        parse_errors=page_parse_errors,
                    )
                    if page_parse_errors:
                        errors.extend(
                            f"{campus_label} page {page}: {error}"
                            for error in page_parse_errors
                        )
                        complete = False
                except requests.exceptions.RequestException as exc:
                    errors.append(f"{campus_label} page {page}: {exc}")
                    complete = False
                    break
                except Exception as exc:
                    errors.append(f"{campus_label} page {page} could not be parsed: {exc}")
                    complete = False
                    break

                if incidents:
                    consecutive_empty = 0
                    all_incidents.extend(incidents)
                else:
                    consecutive_empty += 1

                    if reported_date is not None or consecutive_empty >= 3:
                        date_complete = True

                time.sleep(1.0)

                if date_complete:
                    break

                page += 1

            if not date_complete:
                complete = False

                if page >= max_pages:
                    errors.append(
                        f"{campus_label} reached the maximum page limit ({max_pages}) for {reported_date}."
                    )
    finally:
        if owns_session:
            s.close()

    return {
        "records": all_incidents,
        "pages_fetched": pages_fetched,
        "complete": complete,
        "errors": errors,
    }

def scrape_all_campuses(days_back: int = 30, specific_campus: str = None, debug: bool = False) -> List[Dict]:
    """Scrape the last N days for ALL campuses (or a specific one)."""
    end_dt    = datetime.now()
    start_dt  = end_dt - timedelta(days=days_back)
    start_str = start_dt.strftime("%m/%d/%Y")
    end_str   = end_dt.strftime("%m/%d/%Y")

    logger.info(f"📅 Date range: {start_str} → {end_str}")

    session     = requests.Session()
    all_records = []

    # Filter to specific campus if requested
    campuses_to_scrape = CAMPUSES.items()
    if specific_campus:
        # Find matching campus
        matched = False
        for filter_code, label in CAMPUSES.items():
            if specific_campus.lower() in label.lower():
                campuses_to_scrape = [(filter_code, label)]
                matched = True
                break
        if not matched:
            logger.error(f"Campus '{specific_campus}' not found!")
            return []

    for filter_code, label in campuses_to_scrape:
        logger.info(f"\n🏫 Scraping: {label} ({filter_code})")
        records = scrape_campus(filter_code, label, start_str, end_str, session, debug=debug)
        logger.info(f"  ✅ {len(records)} total incidents")
        all_records.extend(records)

        # Small delay between campuses
        time.sleep(2.0)

    return all_records

# ── Database ───────────────────────────────────────────────────────────────

CREATE_CAMPUSES_SQL = """
                      CREATE TABLE IF NOT EXISTS campuses (
                                                              campus_id    INTEGER PRIMARY KEY AUTOINCREMENT,
                                                              campus_code  TEXT NOT NULL UNIQUE,
                                                              campus_name  TEXT NOT NULL
                      ); \
                      """

CREATE_INCIDENTS_SQL = """
                       CREATE TABLE IF NOT EXISTS incidents (
                                                                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                                                                incident_number     TEXT UNIQUE,
                                                                campus_id           INTEGER REFERENCES campuses(campus_id),
                           reported_datetime   TEXT,
                           occurred_start      TEXT,
                           occurred_end        TEXT,
                           nature_of_incident  TEXT,
                           location            TEXT,
                           created_at          TEXT DEFAULT CURRENT_TIMESTAMP
                           ); \
                       """

CREATE_OFFENSES_SQL = """
                      CREATE TABLE IF NOT EXISTS offense_types (
                                                                   offense_id   INTEGER PRIMARY KEY AUTOINCREMENT,
                                                                   offense_code TEXT NOT NULL UNIQUE,
                                                                   description  TEXT
                      ); \
                      """

CREATE_INCIDENT_OFFENSES_SQL = """
                               CREATE TABLE IF NOT EXISTS incident_offenses (
                                                                                incident_id INTEGER REFERENCES incidents(id),
                                   offense_id  INTEGER REFERENCES offense_types(offense_id),
                                   PRIMARY KEY (incident_id, offense_id)
                                   ); \
                               """

CREATE_VIEWS_SQL = [
    """
    CREATE VIEW IF NOT EXISTS v_incidents_full AS
    SELECT
        i.id,
        i.incident_number,
        c.campus_name AS campus,
        i.reported_datetime,
        i.occurred_start,
        i.occurred_end,
        i.nature_of_incident,
        i.location,
        (
            SELECT GROUP_CONCAT(ot.offense_code, ' | ')
            FROM incident_offenses io
                     JOIN offense_types ot ON ot.offense_id = io.offense_id
            WHERE io.incident_id = i.id
        ) AS offenses
    FROM incidents i
             JOIN campuses c ON i.campus_id = c.campus_id;
    """,
    """
    CREATE VIEW IF NOT EXISTS v_incidents_by_campus AS
    SELECT
        c.campus_name,
        COUNT(*)                 AS total_incidents,
        MIN(i.reported_datetime) AS earliest_report,
        MAX(i.reported_datetime) AS latest_report
    FROM incidents i
             JOIN campuses c ON i.campus_id = c.campus_id
    GROUP BY c.campus_name
    ORDER BY total_incidents DESC;
    """,
    """
    CREATE VIEW IF NOT EXISTS v_top_offenses AS
    SELECT
        ot.offense_code,
        COUNT(*) AS frequency
    FROM incident_offenses io
             JOIN offense_types ot ON ot.offense_id = io.offense_id
    GROUP BY ot.offense_code
    ORDER BY frequency DESC;
    """,
]

CAMPUS_SEED = [
    (code, name) for code, name in CAMPUS_CODES.items()
]

def build_database(records: List[Dict], db_path: str = DB_PATH) -> sqlite3.Connection:
    """Create the SQLite database and insert all records."""
    con = sqlite3.connect(db_path)
    cur = con.cursor()

    # Create tables
    cur.execute(CREATE_CAMPUSES_SQL)
    cur.execute(CREATE_INCIDENTS_SQL)
    cur.execute(CREATE_OFFENSES_SQL)
    cur.execute(CREATE_INCIDENT_OFFENSES_SQL)
    for view_sql in CREATE_VIEWS_SQL:
        cur.execute(view_sql)

    # Seed campuses
    cur.executemany(
        "INSERT OR IGNORE INTO campuses (campus_code, campus_name) VALUES (?,?)",
        CAMPUS_SEED
    )

    # Build campus lookup
    cur.execute("SELECT campus_code, campus_id FROM campuses")
    campus_map = dict(cur.fetchall())

    inserted = 0
    updated = 0
    skipped = 0

    for rec in records:
        code = rec.get("campus_code", "")
        campus_id = campus_map.get(code)

        if not campus_id:
            logger.warning(f"  ⚠️  Unknown campus code: {code} for campus {rec.get('campus')}")
            # Try to get by name
            campus_name = rec.get("campus", "")
            code = CAMPUS_NAME_TO_CODE.get(campus_name)
            campus_id = campus_map.get(code) if code else None

            if not campus_id:
                logger.warning(f"  ⚠️  Skipping record, cannot determine campus")
                skipped += 1
                continue

        # Parse occurred datetime
        occ       = rec.get("occurred_datetime", "")
        occ_parts = [p.strip() for p in occ.split(" to ")] if occ else []
        occ_start = occ_parts[0] if occ_parts else ""
        occ_end   = occ_parts[1] if len(occ_parts) > 1 else ""

        incident_number = rec.get("incident_number", "")

        try:
            # Check if incident already exists
            if incident_number:
                cur.execute(
                    "SELECT id FROM incidents WHERE incident_number = ?",
                    (incident_number,)
                )
                existing = cur.fetchone()

                if existing:
                    logger.debug(f"  Incident {incident_number} already exists, skipping")
                    skipped += 1
                    continue

            # Insert incident
            cur.execute(
                """INSERT INTO incidents
                   (incident_number, campus_id, reported_datetime,
                    occurred_start, occurred_end,
                    nature_of_incident, location)
                   VALUES (?,?,?,?,?,?,?)""",
                (
                    incident_number or None,
                    campus_id,
                    rec.get("reported_datetime", ""),
                    occ_start,
                    occ_end,
                    rec.get("nature_of_incident", ""),
                    rec.get("location", ""),
                )
            )
            inc_id = cur.lastrowid

            # Insert offenses
            offense_text = rec.get("offenses", "")
            if offense_text:
                # Split by newlines and clean
                for raw_offense in offense_text.split("\n"):
                    code_str = raw_offense.strip()
                    if not code_str or len(code_str) > 200:
                        continue

                    cur.execute(
                        "INSERT OR IGNORE INTO offense_types (offense_code) VALUES (?)",
                        (code_str,)
                    )
                    cur.execute(
                        "SELECT offense_id FROM offense_types WHERE offense_code=?",
                        (code_str,)
                    )
                    off_row = cur.fetchone()
                    if off_row:
                        off_id = off_row[0]
                        cur.execute(
                            "INSERT OR IGNORE INTO incident_offenses VALUES (?,?)",
                            (inc_id, off_id)
                        )

            inserted += 1

        except sqlite3.IntegrityError as e:
            logger.debug(f"  Duplicate incident: {incident_number}")
            skipped += 1
        except Exception as e:
            logger.error(f"  ⚠️  DB insert error for {incident_number}: {e}")
            logger.debug(f"  Problematic record: {json.dumps(rec, indent=2)}")
            skipped += 1

    con.commit()
    logger.info(f"\n✅ Inserted: {inserted} | Skipped: {skipped}")
    return con

# ── Summary ───────────────────────────────────────────────────────────────

def print_summary(con: sqlite3.Connection):
    """Print database statistics."""
    cur = con.cursor()

    print("\n" + "="*70)
    print(" DATABASE SUMMARY")
    print("="*70)

    cur.execute("SELECT COUNT(*) FROM incidents")
    total = cur.fetchone()[0]
    print(f"  Total incidents:    {total}")

    if total == 0:
        print("\n  ⚠️  No incidents found in database!")
        print("  This could mean:")
        print("    - The website structure has changed")
        print("    - There are no incidents in the selected date range")
        print("    - Network issues prevented scraping")
        print("\n  Try running with --debug flag for more information")
        print("="*70)
        return

    cur.execute("SELECT COUNT(*) FROM offense_types")
    print(f"  Unique offenses:    {cur.fetchone()[0]}")

    cur.execute("SELECT COUNT(DISTINCT campus_id) FROM incidents")
    print(f"  Campuses with data: {cur.fetchone()[0]}")

    print("\n── Incidents by Campus " + "─"*45)
    cur.execute("SELECT * FROM v_incidents_by_campus LIMIT 15")
    rows = cur.fetchall()

    if rows:
        print(f"  {'Campus':<25} {'Total':>6} {'Latest':>12}")
        print("  " + "-"*45)
        for campus, total, _, latest in rows:
            latest_str = (latest or '')[:10] if latest else 'N/A'
            print(f"  {campus:<25} {total:>6} {latest_str:>12}")
    else:
        print("  No data available")

    print("\n── Top 10 Offense Types " + "─"*42)
    cur.execute("SELECT * FROM v_top_offenses LIMIT 10")
    rows = cur.fetchall()

    if rows:
        for offense, freq in rows:
            print(f"  {offense:<50} {freq:>4}x")
    else:
        print("  No offense data available")

    print("\n── Recent Incidents " + "─"*48)
    cur.execute("""
                SELECT incident_number, campus, nature_of_incident, reported_datetime
                FROM v_incidents_full
                ORDER BY reported_datetime DESC
                    LIMIT 5
                """)
    rows = cur.fetchall()

    if rows:
        for inc_num, campus, nature, reported in rows:
            print(f"\n  {inc_num or 'N/A'} - {campus}")
            print(f"  {nature[:65]}")
            print(f"  Reported: {reported}")
    else:
        print("  No recent incidents")

    print("\n" + "="*70)

# ── Main ──────────────────────────────────────────────────────────────────

def main():
    """Main entry point."""
    # Parse arguments
    days = 30
    specific_campus = None
    debug = False

    args = sys.argv[1:]
    i = 0
    while i < len(args):
        arg = args[i]

        if arg in ['--days', '-d']:
            if i + 1 < len(args):
                try:
                    days = int(args[i + 1])
                    i += 1
                except ValueError:
                    print(f"Invalid days value: {args[i + 1]}")
                    sys.exit(1)
        elif arg.startswith('--days='):
            try:
                days = int(arg.split('=', 1)[1])
            except ValueError:
                print(f"Invalid days value in {arg}")
                sys.exit(1)
        elif arg in ['--campus', '-c']:
            if i + 1 < len(args):
                specific_campus = args[i + 1]
                i += 1
        elif arg.startswith('--campus='):
            specific_campus = arg.split('=', 1)[1]
        elif arg in ['--debug', '-v']:
            debug = True
        elif arg in ['--help', '-h']:
            print(__doc__)
            sys.exit(0)

        i += 1

    # Setup logging
    setup_logging(debug)

    # Display configuration
    logger.info("="*70)
    logger.info(" Penn State Crime Log Scraper")
    logger.info("="*70)
    logger.info(f"  Days to scrape: {days}")
    logger.info(f"  Specific campus: {specific_campus or 'All campuses'}")
    logger.info(f"  Debug mode: {debug}")
    logger.info(f"  Database: {DB_PATH}")
    logger.info("="*70)

    # Scrape
    logger.info(f"\n🌐 Starting scrape...")
    records = scrape_all_campuses(days_back=days, specific_campus=specific_campus, debug=debug)
    logger.info(f"\n📦 Total records scraped: {len(records)}")

    if not records:
        logger.warning("\n⚠️  No records were scraped!")
        logger.warning("Possible reasons:")
        logger.warning("  1. No incidents in the selected date range")
        logger.warning("  2. Website structure has changed")
        logger.warning("  3. Network connectivity issues")
        logger.warning("\nTry:")
        logger.warning("  - Running with --debug flag")
        logger.warning("  - Increasing --days parameter")
        logger.warning("  - Checking network connectivity")
        sys.exit(1)

    # Build database
    logger.info(f"\n🗄️  Building SQLite database: {DB_PATH}")
    con = build_database(records, DB_PATH)

    # Print summary
    print_summary(con)
    con.close()

    # Export JSON
    json_path = DB_PATH.replace(".db", "_records.json")
    with open(json_path, "w", encoding='utf-8') as f:
        json.dump(records, f, indent=2, ensure_ascii=False)
    logger.info(f"\n📄 Records exported to JSON: {json_path}")

    logger.info("\n✅ Scraping complete!")

if __name__ == "__main__":
    main()