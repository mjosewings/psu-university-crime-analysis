# Development guide

This guide describes the repository's current implementation and local
verification workflow.

## Architecture

The application has two processes:

- `backend/` is a FastAPI application using SQLAlchemy and PostgreSQL.
- `src/` is a Vite React application that calls the API using
  `VITE_API_URL`.

Frontend API calls are centralized in `src/api/client.ts`. Backend routes are
registered in `backend/app/main.py` under `/api/v1` and `/api/quality`.

## Database setup

The repository does not include a complete PostgreSQL bootstrap migration.
Provision a PostgreSQL database with the base application schema before
starting the API or running ingestion.

The code currently reads or writes these base tables:

- `campuses` and `campus_codes`
- `incidents` and `offense_types`
- `incident_offenses`
- `ingestion_runs`
- `data_quality_issues`
- `campus_assignment_audit`
- `incident_change_log`

After the base schema is present, run the repository migration once:

```bash
cd backend
python -m app.db.migrate_quarantine
```

The migration creates `incident_quarantine` and its indexes. It references
`ingestion_runs(run_id)`, so `ingestion_runs` must already exist.

## Environment

Backend settings are loaded from `backend/.env` by Pydantic settings:

| Variable | Purpose | Default/example |
| --- | --- | --- |
| `DATABASE_URL` | PostgreSQL connection string | Required |
| `SOURCE_URL` | Daily Crime Log source URL | Required; set in `backend/.env.example` |
| `LOOKBACK_DAYS` | Number of days collected per ingestion run | `30` |
| `FRONTEND_ORIGIN` | Single allowed CORS origin | `http://localhost:5173` |
| `APP_NAME` | FastAPI application title | `PSU Campus Crime Analytics API` |
| `APP_VERSION` | FastAPI application version | `1.0.0` |

Frontend settings are read at Vite build time:

| Variable | Purpose |
| --- | --- |
| `VITE_API_URL` | Backend origin; defaults to `http://localhost:8000` |
| `VITE_MAPBOX_TOKEN` | Optional browser-side public Mapbox token |

Vite values are shipped to the browser. Do not place database credentials or
other secrets in them.

## Backend commands

Run all backend commands from `backend/`:

```bash
python -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
python -m tests.run_ingestion
python -m pytest -q
python -m app.db.migrate_quarantine
```

Use `/health/live` for process liveness and `/health/ready` for a database
connectivity check. The API serves interactive Swagger documentation at
`/docs`.

## Frontend commands

Run frontend commands from the repository root:

```bash
npm ci
npm run dev
npm run build
npm run preview
```

The production build runs `tsc -b` before Vite builds the application.

## Verification expectations

Before submitting a change:

1. Run `python -m pytest -q` from `backend/`.
2. Run `npm run build` from the repository root.
3. Confirm API and frontend environment variables match the intended
   origins and database.

The campus-normalization tests in `backend/tests/test_normalization.py`
connect directly to `DATABASE_URL`. They require the base `campuses` and
`campus_codes` tables and mapping rows; an empty or placeholder database will
cause collection or assertion failures even though the rest of the suite may
pass.
