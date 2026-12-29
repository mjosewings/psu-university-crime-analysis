import json

from app.core.config import settings
from app.db.session import SessionLocal, engine
from app.services.ingestion import run_ingestion


def main() -> None:
    try:
        with SessionLocal() as db:
            result = run_ingestion(
                db,
                source_url=settings.SOURCE_URL,
                days_back=settings.LOOKBACK_DAYS,
            )
        print(json.dumps(result, indent=2, default=str))
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()