
from collections.abc import Generator

from sqlalchemy import create_engine, make_url, text
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import settings


database_url = make_url(settings.DATABASE_URL)
engine_options: dict[str, object] = {"pool_pre_ping": True}

if database_url.get_backend_name() != "sqlite":
    engine_options.update({
        "pool_size": 5,
        "max_overflow": 5,
        "pool_recycle": 300,
    })

engine = create_engine(settings.DATABASE_URL, **engine_options)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
)


def get_db() -> Generator[Session, None, None]:
    db = SessionLocal()

    try:
        yield db
    finally:
        db.close()


def check_database_connection() -> bool:
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        return True

    except Exception:
        return False
