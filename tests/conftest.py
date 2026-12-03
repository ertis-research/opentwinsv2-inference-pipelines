import os

# Settings are read when src is imported, so the test environment is set first. The database is
# in memory (no file is created) and the developer's .env cannot select Postgres.
os.environ["DB_BACKEND"] = "sqlite"
os.environ["SQLITE_PATH"] = ":memory:"
for _name, _value in (
    ("KUBERNETES_NAMESPACE", "test-namespace"),
    ("KAFKA_BROKERS", "kafka.test:9092"),
    ("THINGS_SERVICE_URL", "http://things.test"),
    ("BENTLOY_SERVICE_URL", "http://bentloy.test"),
):
    os.environ.setdefault(_name, _value)

import pytest
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool
from sqlalchemy.orm import sessionmaker
from src.database import Base, get_db
from src.main import app
from fastapi.testclient import TestClient
from unittest.mock import AsyncMock, MagicMock
import src.api.v1.pipelines as pipelines_router

# In-memory SQLite shared by every connection (StaticPool), so tests leave no database file behind
engine = create_engine(
    "sqlite://",
    connect_args={"check_same_thread": False},
    poolclass=StaticPool,
)
TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

@pytest.fixture(scope="function")
def db_session():
    Base.metadata.create_all(bind=engine)
    db = TestingSessionLocal()
    try:
        yield db
    finally:
        db.close()
        Base.metadata.drop_all(bind=engine)

@pytest.fixture(scope="function")
def client(db_session):
    def override_get_db():
        try:
            yield db_session
        finally:
            pass
    app.dependency_overrides[get_db] = override_get_db
    with TestClient(app) as c:
        yield c
    app.dependency_overrides.clear()

@pytest.fixture(autouse=True)
def mock_k8s_service(mocker):
    # Patch the reference the router imported at import time
    mock = mocker.patch.object(pipelines_router, "k8s_service")
    mock.create_cronjob.return_value = MagicMock()
    mock.delete_cronjob.return_value = MagicMock()
    mock.suspend_cronjob.return_value = MagicMock()
    mock.trigger_job.return_value = MagicMock(metadata=MagicMock(name="manual-job"))
    mock.get_job_executions.return_value = [{"name": "job-1", "status": "succeeded"}]
    return mock

PIPELINE_THING_PREFIX = "urn:inference-pipelines:"


async def _default_get_thing(thing_id: str):
    # Source Things exist; pipeline Things do not exist yet
    if thing_id.startswith(PIPELINE_THING_PREFIX):
        return None
    return {"id": thing_id, "properties": {}}


@pytest.fixture(autouse=True)
def mock_external_services(mocker):
    # Patch the router's service instances (not the classes) so no real WoT/Bentloy calls are made
    get_thing = mocker.patch.object(
        pipelines_router.wot_service, "get_thing",
        AsyncMock(side_effect=_default_get_thing),
    )
    save_thing = mocker.patch.object(pipelines_router.wot_service, "save_thing", AsyncMock(return_value=None))
    delete_thing = mocker.patch.object(pipelines_router.wot_service, "delete_thing", AsyncMock(return_value=None))
    get_model = mocker.patch.object(
        pipelines_router.bentloy_service, "get_model",
        AsyncMock(return_value={
            "inferred_model_name": "m1",
            "service_name": "bentloy-model-m1",
            "predict_endpoint": "http://bentloy-model-m1:3000/predict",
        }),
    )
    return {"get_thing": get_thing, "save_thing": save_thing, "delete_thing": delete_thing, "get_model": get_model}
