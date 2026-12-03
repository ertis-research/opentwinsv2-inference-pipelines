import json
import logging

import pytest
from pydantic import ValidationError
from sqlalchemy import Column, Integer, String, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import declarative_base, sessionmaker

from src.config import Settings
from src.database import build_engine
from src.models.pipeline import Pipeline

REQUIRED_ENV = {
    "KUBERNETES_NAMESPACE": "test-namespace",
    "KAFKA_BROKERS": "kafka.test:9092",
    "THINGS_SERVICE_URL": "http://things.test",
    "BENTLOY_SERVICE_URL": "http://bentloy.test",
}
POSTGRES_ENV = {
    "DB_BACKEND": "postgres",
    "POSTGRES_HOST": "db.test",
    "POSTGRES_DB": "pipelines",
    "POSTGRES_USER": "pipelines_user",
    "POSTGRES_PASSWORD": "s3cret-value",
}
DATABASE_VARIABLES = ("DB_BACKEND", "SQLITE_PATH", "DATABASE_URL", "POSTGRES_PORT", *POSTGRES_ENV)


@pytest.fixture
def clean_env(monkeypatch):
    """Only the required settings are set: conftest's test values and the developer's environment are removed."""
    for name in DATABASE_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    for name, value in REQUIRED_ENV.items():
        monkeypatch.setenv(name, value)
    return monkeypatch


def make_settings(monkeypatch, **env: str) -> Settings:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return Settings(_env_file=None)


def postgres_settings(monkeypatch, **overrides: str) -> Settings:
    return make_settings(monkeypatch, **{**POSTGRES_ENV, **overrides})


# ---- settings -------------------------------------------------------------------------------

def test_defaults(clean_env):
    settings = make_settings(clean_env)
    assert settings.DB_BACKEND == "sqlite"
    assert settings.SQLITE_PATH == "/data/inference-pipelines.db"
    assert settings.POSTGRES_PORT == 5432
    assert settings.POSTGRES_HOST is None


@pytest.mark.parametrize("value", ["postgres", "POSTGRES", "Postgres", " postgres "])
def test_backend_is_case_insensitive(clean_env, value):
    assert postgres_settings(clean_env, DB_BACKEND=value).DB_BACKEND == "postgres"


def test_invalid_backend_names_the_variable_and_hides_the_value(clean_env):
    with pytest.raises(ValidationError) as error:
        make_settings(clean_env, DB_BACKEND="mysql-secret-marker")
    assert "DB_BACKEND" in str(error.value)
    assert "mysql-secret-marker" not in str(error.value)


@pytest.mark.parametrize("missing", ["POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"])
def test_postgres_requires_each_variable(clean_env, missing):
    env = {name: value for name, value in POSTGRES_ENV.items() if name != missing}
    with pytest.raises(ValidationError) as error:
        make_settings(clean_env, **env)
    assert missing in str(error.value)
    for name, value in env.items():
        if name != "DB_BACKEND":
            assert value not in str(error.value)


def test_postgres_variables_are_not_needed_for_sqlite(clean_env):
    assert make_settings(clean_env, DB_BACKEND="sqlite").DB_BACKEND == "sqlite"


@pytest.mark.parametrize("blank", ["", "   "])
def test_blank_values_count_as_unset(clean_env, blank):
    settings = make_settings(clean_env, DB_BACKEND=blank, SQLITE_PATH=blank, POSTGRES_PORT=blank, POSTGRES_HOST=blank)
    assert settings.DB_BACKEND == "sqlite"
    assert settings.SQLITE_PATH == "/data/inference-pipelines.db"
    assert settings.POSTGRES_PORT == 5432
    assert settings.POSTGRES_HOST is None


@pytest.mark.parametrize("blank", ["", "   "])
def test_blank_postgres_value_is_reported_as_missing(clean_env, blank):
    with pytest.raises(ValidationError) as error:
        postgres_settings(clean_env, POSTGRES_HOST=blank)
    assert "POSTGRES_HOST" in str(error.value)


@pytest.mark.parametrize("port", ["0", "65536", "abc"])
def test_invalid_port_is_rejected(clean_env, port):
    with pytest.raises(ValidationError) as error:
        postgres_settings(clean_env, POSTGRES_PORT=port)
    assert "POSTGRES_PORT" in str(error.value)


def test_password_is_not_in_repr_or_error_text(clean_env):
    settings = postgres_settings(clean_env)
    assert "s3cret-value" not in repr(settings)
    assert "s3cret-value" not in str(settings)
    with pytest.raises(ValidationError) as error:
        postgres_settings(clean_env, POSTGRES_PORT="not-a-port")
    assert "s3cret-value" not in str(error.value)


def test_unknown_dotenv_keys_are_ignored(clean_env, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("SOMETHING_OLD=1\nSQLITE_PATH=./data/from-file.db\n", encoding="utf-8")
    assert Settings(_env_file=env_file).SQLITE_PATH == "./data/from-file.db"


def test_leftover_database_url_is_ignored_with_a_warning(clean_env, caplog):
    clean_env.setenv("DATABASE_URL", "sqlite:///./leftover-marker.db")
    with caplog.at_level(logging.WARNING, logger="src.config"):
        settings = Settings(_env_file=None)
    assert settings.SQLITE_PATH == "/data/inference-pipelines.db"
    assert "DATABASE_URL" in caplog.text
    assert "leftover-marker" not in caplog.text
    assert "leftover-marker" not in repr(settings)


def test_leftover_database_url_in_dotenv_is_ignored_with_a_warning(clean_env, caplog, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("DATABASE_URL=sqlite:///./leftover-marker.db\n", encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="src.config"):
        settings = Settings(_env_file=env_file)
    assert settings.DB_BACKEND == "sqlite"
    assert "DATABASE_URL" in caplog.text
    assert "leftover-marker" not in caplog.text


# ---- engine ---------------------------------------------------------------------------------

def test_postgres_engine_is_built_without_connecting(clean_env):
    # "db.test" does not resolve: building the engine must not try to reach it.
    engine = build_engine(postgres_settings(clean_env))
    assert engine.dialect.name == "postgresql"
    assert engine.dialect.driver == "psycopg"
    assert engine.pool._pre_ping is True
    assert engine.url.host == "db.test"
    assert engine.url.port == 5432
    assert engine.url.database == "pipelines"
    assert engine.url.username == "pipelines_user"


def test_postgres_password_with_special_characters(clean_env):
    password = "p@ss:w/ord#?%&= x"
    engine = build_engine(postgres_settings(clean_env, POSTGRES_PASSWORD=password))
    assert engine.url.password == password
    assert engine.url.host == "db.test"
    assert password not in repr(engine.url)


def test_sqlite_engine_creates_the_parent_directory(clean_env, tmp_path):
    path = tmp_path / "missing" / "nested" / "pipelines.db"
    engine = build_engine(make_settings(clean_env, SQLITE_PATH=str(path)))
    assert engine.dialect.name == "sqlite"
    assert path.parent.is_dir()
    with engine.connect() as connection:
        assert connection.execute(text("PRAGMA busy_timeout")).scalar() == 30000
    engine.dispose()
    assert path.exists()


def test_sqlite_memory_engine_shares_one_database_and_creates_no_file(clean_env, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    engine = build_engine(make_settings(clean_env, SQLITE_PATH=":memory:"))
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE t (id INTEGER)"))
    with engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM t")).scalar() == 0
    assert list(tmp_path.iterdir()) == []


def test_data_persists_across_two_engines_on_the_same_file(clean_env, tmp_path):
    settings = make_settings(clean_env, SQLITE_PATH=str(tmp_path / "data" / "pipelines.db"))
    Base = declarative_base()

    class Item(Base):
        __tablename__ = "items"
        id = Column(Integer, primary_key=True)
        name = Column(String)

    first = build_engine(settings)
    Base.metadata.create_all(first)
    with sessionmaker(bind=first)() as session:
        session.add(Item(name="kept"))
        session.commit()
    first.dispose()

    second = build_engine(settings)
    Base.metadata.create_all(second)  # create_all does not wipe existing data
    with sessionmaker(bind=second)() as session:
        assert [item.name for item in session.query(Item).all()] == ["kept"]
    second.dispose()


# ---- queries --------------------------------------------------------------------------------

def test_search_is_case_insensitive(client, db_session):
    for name in ("Alpha-One", "beta-two", "ALPHA-three"):
        db_session.add(Pipeline(
            name=name, cron_expression="0 * * * *", status="active",
            source_things=json.dumps({}), ml_model="m1", target_events=json.dumps([]),
        ))
    db_session.commit()
    result = client.get("/api/v1/pipelines?search=alpha").json()
    assert sorted(a["title"] for a in result["results"]) == ["ALPHA-three", "Alpha-One"]


def test_search_is_case_insensitive_on_postgres_too():
    # PostgreSQL LIKE is case-sensitive: icontains must compile to ILIKE (or lower() on both sides).
    sql = str(Pipeline.name.icontains("Alpha").compile(dialect=postgresql.dialect())).lower()
    assert "ilike" in sql or "lower(" in sql


# ---- schema upgrade -------------------------------------------------------------------------

OLD_SCHEMA = """
    CREATE TABLE automations (
        id INTEGER NOT NULL PRIMARY KEY,
        name VARCHAR,
        cron_expression VARCHAR,
        status VARCHAR,
        source_things TEXT,
        ml_model VARCHAR,
        target_events TEXT
    )
"""


def _old_database(path):
    import sqlite3
    connection = sqlite3.connect(path)
    connection.execute(OLD_SCHEMA)
    connection.execute(
        "INSERT INTO automations (name, cron_expression, status, source_things, ml_model, target_events) "
        "VALUES ('old-pipeline', '0 * * * *', 'active', '{\"urn:t\": [{\"property\": \"p\", \"mapping_key\": \"k\"}]}', "
        "'m1', '[]')"
    )
    connection.commit()
    connection.close()


def _columns(engine):
    from sqlalchemy import inspect
    return {c["name"] for c in inspect(engine).get_columns("automations")}


def test_ensure_columns_upgrades_an_old_sqlite_file_and_the_row_still_lists(clean_env, tmp_path):
    from fastapi.testclient import TestClient
    from src.database import Base, ensure_columns, get_db
    from src.main import app

    path = tmp_path / "old.db"
    _old_database(path)
    engine = build_engine(make_settings(clean_env, SQLITE_PATH=str(path)))
    assert "static_inputs" not in _columns(engine)

    Base.metadata.create_all(bind=engine)  # does not add the column to the existing table
    assert "static_inputs" not in _columns(engine)
    ensure_columns(engine)
    assert "static_inputs" in _columns(engine)
    ensure_columns(engine)  # idempotent

    def override_get_db():
        with sessionmaker(bind=engine)() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(app) as client:
            body = client.get("/api/v1/pipelines").json()
    finally:
        app.dependency_overrides.pop(get_db, None)
    assert body["pagination"]["total_items"] == 1
    assert body["results"][0]["title"] == "old-pipeline"
    assert body["results"][0]["properties"]["static_inputs"]["const"] == {}
    assert body["results"][0]["properties"]["source_things"]["const"] == {"urn:t": [{"property": "p", "mapping_key": "k"}]}

    with sessionmaker(bind=engine)() as session:
        session.add(Pipeline(
            name="new", cron_expression="0 * * * *", status="active", source_things="{}", ml_model="m",
            target_events="[]", static_inputs=json.dumps({"a": 1}),
        ))
        session.commit()
        assert session.query(Pipeline).filter_by(name="new").one().static_inputs == '{"a": 1}'
    engine.dispose()


def test_ensure_columns_does_nothing_on_a_new_database(clean_env, tmp_path):
    from src.database import Base, ensure_columns
    engine = build_engine(make_settings(clean_env, SQLITE_PATH=str(tmp_path / "new.db")))
    ensure_columns(engine)  # no table yet: nothing to add, no error
    Base.metadata.create_all(bind=engine)
    assert "static_inputs" in _columns(engine)
    ensure_columns(engine)
    engine.dispose()


def test_ensure_columns_tolerates_another_replica_adding_the_column_first(clean_env, tmp_path, mocker):
    from src import database
    path = tmp_path / "race.db"
    _old_database(path)
    engine = build_engine(make_settings(clean_env, SQLITE_PATH=str(path)))
    real = database._column_names
    calls = []

    def stale_then_real(eng, table):
        calls.append(table)
        if len(calls) == 1:
            # The other replica adds the column right after our check
            with eng.begin() as connection:
                connection.execute(text("ALTER TABLE automations ADD COLUMN static_inputs TEXT"))
            return {"id", "name"}
        return real(eng, table)

    mocker.patch.object(database, "_column_names", side_effect=stale_then_real)
    database.ensure_columns(engine)  # our ALTER fails with "duplicate column": tolerated
    assert "static_inputs" in real(engine, "automations")
    engine.dispose()


def test_ensure_columns_reports_a_real_failure(clean_env, tmp_path, mocker):
    from sqlalchemy.exc import OperationalError
    from src import database
    path = tmp_path / "broken.db"
    _old_database(path)
    engine = build_engine(make_settings(clean_env, SQLITE_PATH=str(path)))
    mocker.patch.object(database, "_add_column_sql", return_value="ALTER TABLE missing_table ADD COLUMN x TEXT")
    with pytest.raises(OperationalError):
        database.ensure_columns(engine)
    engine.dispose()


def test_add_column_sql_is_idempotent_on_postgres_and_plain_on_sqlite():
    from src.database import _add_column_sql
    assert _add_column_sql("postgresql", "automations", "static_inputs", "TEXT") == (
        "ALTER TABLE automations ADD COLUMN IF NOT EXISTS static_inputs TEXT")
    assert _add_column_sql("sqlite", "automations", "static_inputs", "TEXT") == (
        "ALTER TABLE automations ADD COLUMN static_inputs TEXT")
