# PSU Campus Safety Intelligence Dashboard

The PSU Campus Safety Intelligence Dashboard is an independent public-safety
research project for exploring incidents reported in the
[Penn State Daily Crime Log](https://www.police.psu.edu/daily-crime-log).
Its React, TypeScript, and Vite frontend reads aggregate and incident data
from a FastAPI service backed by PostgreSQL.

> **Disclaimer:** This is not an official Penn State University or University
> Police website. Source records may be incomplete or changed after reporting.
> This dashboard is not an emergency reporting service; call 911 in an
> emergency.

## Features

- Overview KPIs, incident trends, campus and offense comparisons, and a campus map.
- Incident search, campus/date filters, pagination, and record details.
- Quarantine review, validation-issue history, and ingestion-run monitoring.
- Responsive layouts and coordinated light/dark themes.

## Dashboard preview

The screenshots below illustrate the dashboard's user experience with representative
data. Live values are supplied by the configured PostgreSQL-backed API.

### Overview

The overview provides an at-a-glance executive summary of campus safety reporting,
including incident totals, 30-day activity, active campuses, and a 15-day change
indicator. Supporting panels visualize recent trends, leading offense categories,
campus comparisons, data-quality status, and the latest reported incidents.

![Campus Safety Dashboard overview](assets/screenshots/overview.png)

### Incident records

The incident workspace supports searchable, paginated review of daily crime-log
records. Users can apply text, reported-date, and campus filters, then inspect
reported date, occurrence period, location, offense codes, and incident details.

![Incident records and details](assets/screenshots/incidents.png)

### Campus analysis

The campus view compares incident volume across Penn State campuses and supports
date-range filtering for focused, time-bounded analysis.

![Campus incident comparison](assets/screenshots/campuses.png)

### Offense analysis

The offense-types view ranks reported offense categories by incident count, making
it easier to identify the most prevalent categories for the selected campus and
reporting period.

![Offense type analysis](assets/screenshots/offenses.png)

### Timeline

The timeline view presents incident activity across a selected date range and pairs
historical trends with a feed of recent reported records. It supports both campus
selection and configurable reporting periods.

![Incident timeline](assets/screenshots/timeline.png)

### Data quality

The data-quality workspace monitors ingestion health and provides a structured
review workflow for quarantined records, validation issues, and ingestion-run
history. It helps operators distinguish records that need review from records that
have been accepted or resolved.

![Data-quality monitoring and review](assets/screenshots/data-quality.png)

### Campus map

The map view presents a geographic perspective on campus activity and applies the
selected campus and date-range filters. When a public Mapbox token is configured,
the frontend renders interactive campus geography.

![Campus map](assets/screenshots/map.png)

## Repository layout

- `src/` — Vite frontend, typed API client, hooks, charts, and pages.
- `backend/app/` — FastAPI routes, PostgreSQL access, scraper,
  normalization, validation, and ingestion services.
- `backend/migrations/` — PostgreSQL migrations for quality workflows.
- `backend/tests/` — backend API and ingestion tests.
- `psu-mark.svg` — project identification artwork imported by the frontend.

## Requirements

- Node.js 20 or newer and npm.
- Python 3.10 or newer.
- A PostgreSQL database with the application's base schema and campus
  reference data already provisioned.

The repository includes the quarantine migration but not a complete base-schema
bootstrap script. Before running the API or ingestion, the database must
provide the tables used by the application, including `campuses`,
`campus_codes`, `incidents`, `offense_types`, `incident_offenses`,
`ingestion_runs`, `data_quality_issues`, `campus_assignment_audit`, and
`incident_change_log`.

## Run locally

### Backend

From the repository root, create a virtual environment, install dependencies,
and copy the backend environment template:

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

On Windows PowerShell, activate the environment with
`.\.venv\Scripts\Activate.ps1` instead.

Set `DATABASE_URL` in `backend/.env` to a PostgreSQL connection string. The
other values configure the API title, source URL, rolling ingestion lookback,
and allowed frontend origin. Never put database credentials in a frontend
`VITE_*` variable.

For an existing database with the base tables, apply the quarantine migration
once. The migration expects `ingestion_runs` to already exist because
`incident_quarantine.run_id` is a foreign key:

```bash
python -m app.db.migrate_quarantine
```

Start the API from the `backend` directory:

```bash
python -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

The API is available at `http://localhost:8000`. Interactive documentation is
at `http://localhost:8000/docs`, liveness is at
`http://localhost:8000/health/live`, and database readiness is at
`http://localhost:8000/health/ready`.

### Frontend

In a second terminal at the repository root:

```bash
npm ci
cp .env.example .env.local
npm run dev
```

Open `http://localhost:5173`. `VITE_API_URL` defaults to
`http://localhost:8000`. `VITE_MAPBOX_TOKEN` is optional and enables the map;
use a public token restricted to the required origins and styles. Vite
variables are included in browser code and must not contain secrets.

## API overview

- `GET /api/v1/overview/` — dashboard aggregates.
- `GET /api/v1/campuses/` — campus data.
- `GET /api/v1/incidents/` — searchable, paginated incidents with campus and reported-date filters.
- `GET /api/v1/analytics/campuses`, `/api/v1/analytics/offenses`, and `/api/v1/analytics/trends` — filtered aggregates.
- `GET /api/quality/summary`, `/api/quality/quarantine`, and `/api/quality/issues` — data-quality monitoring and review.
- `PATCH /api/quality/quarantine/{id}` — update review status and notes; review does not promote a record into incident analytics.
- `GET /api/v1/ingestion/runs` — ingestion history.

Incident-list date filters use reported dates. Analytics use reported dates
with an occurrence-start fallback; the interface displays this behavior.

## Ingestion

Run one ingestion from the `backend` directory with:

```bash
python -m tests.run_ingestion
```

`LOOKBACK_DAYS` controls the rolling source re-fetch window, not incident
retention. Schedule the command with an external scheduler (for example,
Windows Task Scheduler or cron) if automatic collection is needed; the API
does not start a scheduler.

## Verification

```bash
# From backend/
python -m pytest -q

# From the repository root
npm run build
```

There is currently no npm test script; the backend test suite and frontend
production build are the repository's automated verification commands.
The normalization tests use a self-contained SQLite fixture with representative
campus names and source-code mappings.

## Development

See [DEVELOPMENT.md](DEVELOPMENT.md) for the backend/frontend architecture,
database assumptions, environment variables, and validation workflow.

## Data and attribution

The application collects records from the
[Penn State Daily Crime Log](https://www.police.psu.edu/daily-crime-log).
It is an independent research and analytics project, not an official Penn State
product. The supplied Penn State mark is used for project identification and
does not imply University endorsement.
