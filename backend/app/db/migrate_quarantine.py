from pathlib import Path

from app.db.session import engine


def main() -> None:
    migration_path = (
        Path(__file__).resolve().parents[2]
        / "migrations"
        / "001_incident_quarantine.sql"
    )
    statements = [
        statement.strip()
        for statement in migration_path.read_text(encoding="utf-8").split(";")
        if statement.strip()
    ]

    with engine.begin() as connection:
        for statement in statements:
            connection.exec_driver_sql(statement)

    print("incident_quarantine migration applied")


if __name__ == "__main__":
    main()