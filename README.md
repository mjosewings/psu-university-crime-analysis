# PSU Campus Safety Intelligence Dashboard

An independent public-safety research project for exploring incidents reported in the Penn State Daily Crime Log. The React, TypeScript, and Vite dashboard reads live aggregate and incident data from a FastAPI service backed by PostgreSQL.

> This is not an official Penn State University or University Police website. Source records may be incomplete or later corrected. This dashboard is not an emergency reporting service; call 911 for emergencies.

## Features

- Overview KPIs, incident trends, campus and offense comparisons, and a campus map.
- Incident search, campus/date filters, pagination, and record details.
- Quarantine review, validation-issue history, and ingestion-run monitoring.
- Responsive layouts and coordinated light/dark themes.

## Repository layout

- `src/` — Vite frontend, typed API client, feature hooks, charts, and pages.
- `backend/app/` — FastAPI routes, PostgreSQL access, scraper, normalization, validation, and ingestion services.
- `backend/migrations/` — database migrations for quality workflows.
- `backend/tests/` — backend API and ingestion tests.
- `public/` — static frontend assets.

## Requirements

- Node.js 20 or newer and npm.
- Python 3.10 or newer.
- A PostgreSQL database with the application's base schema and campus reference data provisioned.

## Run locally

### Backend

From the repository root, create and activate a virtual environment, install dependencies, and copy the safe environment template:

```powershell
Set-Location backend
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Set `DATABASE_URL` in `backend/.env` to your PostgreSQL connection string. The other values configure the API title, source URL, rolling ingestion lookback, and allowed frontend origin. Never put database credentials in frontend `VITE_*` variables.

For an existing database, apply the quarantine migration once:

```powershell
python -m app.db.migrate_quarantine
```

Start the API from the `backend` directory:

```powershell
python -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

The API is available at `http://localhost:8000`; interactive documentation is at `http://localhost:8000/docs`. Check database connectivity at `http://localhost:8000/health/ready`.

### Frontend

In a second terminal at the repository root:

```powershell
npm install
Copy-Item .env.example .env.local
npm run dev
```

Open `http://localhost:5173`. `VITE_API_URL` defaults to `http://localhost:8000`. `VITE_MAPBOX_TOKEN` is optional and enables the map; use a public token restricted to the required origins and styles. Vite variables are included in browser code and must not contain secrets.

## API overview

- `GET /api/v1/overview/` — dashboard aggregates.
- `GET /api/v1/incidents/` — searchable, paginated incidents with campus and reported-date filters.
- `GET /api/v1/analytics/campuses`, `/api/v1/analytics/offenses`, and `/api/v1/analytics/trends` — filtered aggregates.
- `GET /api/quality/summary`, `/api/quality/quarantine`, and `/api/quality/issues` — data-quality monitoring and review.
- `PATCH /api/quality/quarantine/{id}` — update review status and notes; review does not promote a record into incident analytics.
- `GET /api/v1/ingestion/runs` — ingestion history.

Incident-list date filters use reported dates. Analytics use reported dates with occurrence-start fallback; the interface labels this difference.

## Ingestion

Run one ingestion from the `backend` directory with:

```powershell
python -m tests.run_ingestion
```

`LOOKBACK_DAYS` controls the rolling source re-fetch window, not incident retention. Schedule the command with an external scheduler (for example, Windows Task Scheduler) if automatic collection is needed; no scheduler service is started by the API.

## Verification

```powershell
# From backend
python -m pytest -q

# From the repository root
npm run build
```

## Data and attribution

The application collects records from the [Penn State Daily Crime Log](https://www.police.psu.edu/daily-crime-log). It is an independent research and analytics project, not an official Penn State product. The supplied Penn State mark is used for project identification and does not imply University endorsement.
