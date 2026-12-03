import logging
from pathlib import Path
from typing import List, Tuple

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import URL, Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from src.config import Settings, settings

logger = logging.getLogger(__name__)

SQLITE_MEMORY_PATH = ":memory:"
SQLITE_BUSY_TIMEOUT_SECONDS = 30
POSTGRES_CONNECT_TIMEOUT_SECONDS = 10


def build_engine(config: Settings) -> Engine:
    """Create the SQLAlchemy engine for the configured backend. It does not connect to the database."""
    if config.DB_BACKEND == "postgres":
        # URL.create keeps passwords with characters such as "@" or "/" intact (no manual quoting).
        url = URL.create(
            "postgresql+psycopg",
            username=config.POSTGRES_USER,
            password=config.POSTGRES_PASSWORD.get_secret_value() if config.POSTGRES_PASSWORD else None,
            host=config.POSTGRES_HOST,
            port=config.POSTGRES_PORT,
            database=config.POSTGRES_DB,
        )
        return create_engine(
            url,
            connect_args={"connect_timeout": POSTGRES_CONNECT_TIMEOUT_SECONDS},
            pool_pre_ping=True,
        )

    # "timeout" is how long SQLite waits for a lock before failing with "database is locked".
    connect_args = {"check_same_thread": False, "timeout": SQLITE_BUSY_TIMEOUT_SECONDS}
    if config.SQLITE_PATH == SQLITE_MEMORY_PATH:
        # One shared connection, otherwise every connection would see its own empty database.
        return create_engine(
            URL.create("sqlite", database=SQLITE_MEMORY_PATH),
            connect_args=connect_args,
            poolclass=StaticPool,
        )
    Path(config.SQLITE_PATH).parent.mkdir(parents=True, exist_ok=True)
    return create_engine(URL.create("sqlite", database=config.SQLITE_PATH), connect_args=connect_args)


# Columns added after the first release: (table, column, SQL type). create_all never adds a column to a
# table that already exists, so ensure_columns adds them at startup. They must be nullable.
ADDED_COLUMNS: List[Tuple[str, str, str]] = [
    ("automations", "static_inputs", "TEXT"),
]


def _add_column_sql(dialect_name: str, table: str, column: str, sql_type: str) -> str:
    # SQLite has no IF NOT EXISTS for ADD COLUMN: it is checked by looking at the table first.
    if_not_exists = "IF NOT EXISTS " if dialect_name == "postgresql" else ""
    return f"ALTER TABLE {table} ADD COLUMN {if_not_exists}{column} {sql_type}"


def _column_names(engine: Engine, table: str) -> set:
    return {column["name"] for column in inspect(engine).get_columns(table)}


def ensure_columns(engine: Engine) -> None:
    """Add the columns of ADDED_COLUMNS that an older database lacks. Safe to run on every startup.

    Another replica may add the same column between our check and our ALTER. That ALTER then fails,
    so the table is inspected again: if the column exists now, the other replica did the work.
    """
    for table, column, sql_type in ADDED_COLUMNS:
        if not inspect(engine).has_table(table) or column in _column_names(engine, table):
            continue
        try:
            with engine.begin() as connection:
                connection.execute(text(_add_column_sql(engine.dialect.name, table, column, sql_type)))
        except DBAPIError:
            if column not in _column_names(engine, table):
                raise
            logger.info("Column %s.%s was added by another process", table, column)
        else:
            logger.info("Added column %s.%s to an existing table", table, column)


engine = build_engine(settings)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

Base = declarative_base()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        # Ensure the connection is closed after the request
        db.close()
