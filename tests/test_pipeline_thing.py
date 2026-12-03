import asyncio
import json

import httpx
import pytest
from kubernetes.client.exceptions import ApiException
from sqlalchemy.exc import SQLAlchemyError

from src.models.pipeline import Pipeline
from src.schemas.pipeline import PipelineThingRequest, PropertyMapping, TargetEvent
from src.services.pipeline_thing import (
    pipeline_from_thing,
    build_pipeline_thing,
    pipeline_k8s_name,
    pipeline_thing_id,
    with_status,
)
from src.services.wot_service import WOT_WRITE_TIMEOUT, WotError, WotService

BASE = "/api/v1/pipelines"
THING_ID = "urn:inference-pipelines:machine-temperature-monitor"

PAYLOAD = {
    "name": "Machine Temperature Monitor",
    "cron_expression": "*/5 * * * *",
    "source_things": {"urn:dev:ops:sensor-01": [{"property": "temperature", "mapping_key": "t1"}]},
    "ml_model": "temp-anomaly-v1",
    "target_events": [{"topic": "alerts.temperature", "event_type": "anomaly"}],
}


def _td(status="active", **overrides):
    td = build_pipeline_thing(
        name=PAYLOAD["name"],
        cron_expression=PAYLOAD["cron_expression"],
        source_things={"urn:dev:ops:sensor-01": [PropertyMapping(property="temperature", mapping_key="t1")]},
        ml_model=PAYLOAD["ml_model"],
        target_events=[TargetEvent(topic="alerts.temperature", event_type="anomaly")],
        status=status,
    )
    td.update(overrides)
    return td


def _things_service_view(td):
    """What the Things service returns: extra/null fields added to the stored TD."""
    stored = json.loads(json.dumps(td))
    stored.update({"links": None, "security": None, "observable": False, "@context": [td["@context"]]})
    for prop in stored["properties"].values():
        prop.update({"observable": False, "links": None, "writeOnly": None})
    return stored


# --- pure functions -------------------------------------------------------------------

def test_names_and_ids():
    assert pipeline_k8s_name("Machine Temperature Monitor") == "machine-temperature-monitor"
    assert pipeline_thing_id("Machine Temperature Monitor") == THING_ID


def test_build_td_matches_plan():
    td = _td()
    assert td["id"] == THING_ID
    assert td["title"] == "Machine Temperature Monitor"
    assert td["@type"] == "InferencePipeline"
    assert td["properties"]["cron_expression"] == {
        "type": "string", "readOnly": True, "const": "*/5 * * * *", "forms": []}
    assert td["properties"]["source_things"]["type"] == "object"
    assert td["properties"]["source_things"]["const"] == {
        "urn:dev:ops:sensor-01": [{"property": "temperature", "mapping_key": "t1"}]}
    assert td["properties"]["target_events"]["type"] == "array"
    assert td["properties"]["status"]["const"] == "active"
    for action in ("trigger", "pause", "resume"):
        assert td["actions"][action]["title"] and td["actions"][action]["description"]
        assert td["actions"][action]["forms"] == []
    assert td["events"]["anomaly"] == {
        "title": "anomaly",
        "description": "Prediction published on Kafka topic alerts.temperature.",
        "forms": [],
    }


def test_shared_event_type_makes_one_event_listing_all_topics():
    td = build_pipeline_thing(
        "p", "* * * * *", {}, "m",
        [TargetEvent(topic="a", event_type="x"), TargetEvent(topic="b", event_type="x"),
         TargetEvent(topic="c", event_type="y")],
        "active",
    )
    assert list(td["events"]) == ["x", "y"]
    assert "a" in td["events"]["x"]["description"] and "b" in td["events"]["x"]["description"]


def test_td_contains_no_addresses():
    td = _td()
    del td["@context"]  # a W3C namespace URL, not an address of ours
    text = json.dumps(td).lower()
    assert "http" not in text and "kafka:" not in text and "9092" not in text
    assert all(prop["forms"] == [] for prop in _td()["properties"].values())


def test_round_trip_including_things_service_extras():
    for status in ("active", "paused"):
        td = PipelineThingRequest.model_validate(_things_service_view(_td(status)))
        config, got_status = pipeline_from_thing(td)
        assert got_status == status
        assert config.name == PAYLOAD["name"]
        assert config.cron_expression == PAYLOAD["cron_expression"]
        assert config.ml_model == PAYLOAD["ml_model"]
        assert config.model_dump()["source_things"] == PAYLOAD["source_things"]
        assert config.model_dump()["target_events"] == PAYLOAD["target_events"]


def test_context_may_be_a_string_or_a_list():
    for context in ("https://www.w3.org/2022/wot/td/v1.1", ["https://www.w3.org/2022/wot/td/v1.1"]):
        PipelineThingRequest.model_validate(_td(**{"@context": context}))


# --- creation -------------------------------------------------------------------------

def test_create_saves_td_and_returns_it(client, mock_external_services, mock_k8s_service):
    r = client.post(BASE, json=_td())
    assert r.status_code == 200
    assert r.json() == _td()
    saved = mock_external_services["save_thing"].await_args.args[0]
    assert saved == _td()
    assert mock_k8s_service.create_cronjob.call_args.kwargs["name"] == "machine-temperature-monitor"
    assert mock_k8s_service.create_cronjob.call_args.kwargs["suspend"] is False


def test_create_conflict_when_pipeline_thing_exists(client, mock_external_services, mock_k8s_service):
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = {"id": THING_ID}
    r = client.post(BASE, json=_td())
    assert r.status_code == 409
    mock_k8s_service.create_cronjob.assert_not_called()
    mock_external_services["save_thing"].assert_not_awaited()
    mock_external_services["delete_thing"].assert_not_awaited()


def test_create_502_when_things_check_fails(client, mock_external_services, mock_k8s_service):
    mock_external_services["get_thing"].side_effect = WotError("down")
    assert client.post(BASE, json=_td()).status_code == 502
    mock_k8s_service.create_cronjob.assert_not_called()


def test_create_404_for_missing_source_thing(client, mock_external_services):
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = None
    assert client.post(BASE, json=_td()).status_code == 404


def test_create_k8s_409_does_not_touch_thing_or_cronjob(client, mock_external_services, mock_k8s_service):
    mock_k8s_service.create_cronjob.side_effect = ApiException(status=409)
    assert client.post(BASE, json=_td()).status_code == 409
    mock_external_services["save_thing"].assert_not_awaited()
    mock_external_services["delete_thing"].assert_not_awaited()
    mock_k8s_service.delete_cronjob.assert_not_called()


def test_create_other_k8s_failure_is_500(client, mock_k8s_service):
    mock_k8s_service.create_cronjob.side_effect = ApiException(status=500)
    assert client.post(BASE, json=_td()).status_code == 500


def test_create_save_thing_failure_compensates(client, db_session, mock_external_services, mock_k8s_service):
    mock_external_services["save_thing"].side_effect = WotError("boom")
    r = client.post(BASE, json=_td())
    assert r.status_code == 502
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)
    mock_k8s_service.delete_cronjob.assert_called_once_with("machine-temperature-monitor")
    assert db_session.query(Pipeline).count() == 0


def test_compensation_failures_do_not_mask_original_error(client, mock_external_services, mock_k8s_service):
    mock_external_services["save_thing"].side_effect = WotError("boom")
    mock_external_services["delete_thing"].side_effect = WotError("also down")
    mock_k8s_service.delete_cronjob.side_effect = RuntimeError("k8s down")
    r = client.post(BASE, json=_td())
    assert r.status_code == 502
    assert "boom" in r.json()["detail"]
    mock_k8s_service.delete_cronjob.assert_called_once()


def test_create_db_failure_compensates(client, db_session, mock_external_services, mock_k8s_service, mocker):
    mocker.patch.object(db_session, "commit", side_effect=SQLAlchemyError("db down"))
    rollback = mocker.spy(db_session, "rollback")
    r = client.post(BASE, json=_td())
    assert r.status_code == 500
    rollback.assert_called()
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)
    mock_k8s_service.delete_cronjob.assert_called_once_with("machine-temperature-monitor")


@pytest.mark.parametrize("name", ["bad_name", "\u00dcn\u00ef", "-leading", "trailing-", "newline\n", "x" * 53, ""])
def test_invalid_name_is_422(client, mock_k8s_service, name):
    td = _td()
    td["title"], td["id"] = name, pipeline_thing_id(name)
    r = client.post(BASE, json=td)
    assert r.status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


def test_name_of_52_chars_is_accepted(client):
    td = _td()
    td["title"], td["id"] = "a" * 52, pipeline_thing_id("a" * 52)
    assert client.post(BASE, json=td).status_code == 200


def test_old_row_with_odd_name_is_still_listed(client, db_session):
    db_session.add(Pipeline(
        name="Odd_Name!", cron_expression="0 * * * *", status="active",
        source_things=json.dumps({}), ml_model="m1", target_events=json.dumps([]),
    ))
    db_session.commit()
    r = client.get(f"{BASE}")
    assert r.status_code == 200
    assert r.json()["results"][0]["title"] == "Odd_Name!"
    assert r.json()["results"][0]["id"] == "urn:inference-pipelines:odd_name!"


# --- delete ---------------------------------------------------------------------------

def _create(client):
    return client.post(BASE, json=_td()).json()["id"]


def test_delete_removes_cronjob_thing_and_row(client, db_session, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    assert client.delete(f"{BASE}/{auto_id}").status_code == 204
    mock_k8s_service.delete_cronjob.assert_called_once_with("machine-temperature-monitor")
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)
    assert db_session.query(Pipeline).count() == 0


def test_delete_things_failure_is_502_and_keeps_row(client, db_session, mock_external_services):
    auto_id = _create(client)
    mock_external_services["delete_thing"].side_effect = WotError("down")
    assert client.delete(f"{BASE}/{auto_id}").status_code == 502
    assert db_session.query(Pipeline).count() == 1


def test_delete_k8s_failure_is_502_and_keeps_row(client, db_session, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    mock_k8s_service.delete_cronjob.side_effect = ApiException(status=500)
    assert client.delete(f"{BASE}/{auto_id}").status_code == 502
    mock_external_services["delete_thing"].assert_not_awaited()
    assert db_session.query(Pipeline).count() == 1


# --- status ---------------------------------------------------------------------------

def test_pause_updates_td_and_cronjob(client, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    r = client.patch(f"{BASE}/{auto_id}", json={"status": "paused"})
    assert r.status_code == 200
    assert r.json() == _td("paused")
    assert mock_external_services["save_thing"].await_args.args[0] == _td("paused")
    mock_k8s_service.suspend_cronjob.assert_called_once_with("machine-temperature-monitor", suspend=True)


def test_invalid_status_is_400(client):
    auto_id = _create(client)
    assert client.patch(f"{BASE}/{auto_id}", json={"status": "nope"}).status_code == 400


def _stored_thing_with_extras(status="active"):
    """The Thing as people may have changed it: links, rules and a subscription were added."""
    thing = _things_service_view(_td(status))
    thing["links"] = [{"href": "urn:dev:ops:sensor-01", "rel": "monitors"}]
    thing["rules"] = [{"name": "alert-rule"}]
    thing["subscriptions"] = [{"topic": "ops"}]
    return thing


def test_pause_keeps_what_people_added_to_the_thing(client, mock_external_services):
    auto_id = _create(client)
    stored = _stored_thing_with_extras()
    original = json.loads(json.dumps(stored))
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = stored
    r = client.patch(f"{BASE}/{auto_id}", json={"status": "paused"})
    assert r.status_code == 200
    saved = mock_external_services["save_thing"].await_args.args[0]
    assert r.json() == saved  # the stored Thing (links included) with the row's configuration on top
    expected = json.loads(json.dumps(original))
    expected["properties"]["status"]["const"] = "paused"
    assert saved == expected
    assert saved is not stored and stored == original  # the Thing that was read is not mutated


def test_pause_adds_a_missing_status_property_to_the_stored_thing(client, mock_external_services):
    auto_id = _create(client)
    stored = _stored_thing_with_extras()
    del stored["properties"]["status"]
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = stored
    assert client.patch(f"{BASE}/{auto_id}", json={"status": "paused"}).status_code == 200
    saved = mock_external_services["save_thing"].await_args.args[0]
    assert saved["properties"]["status"]["const"] == "paused"
    assert saved["links"] == stored["links"]


def test_status_reading_the_thing_fails_is_502_before_any_change(client, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    mock_external_services["save_thing"].reset_mock()
    mock_external_services["get_thing"].side_effect = WotError("down")
    assert client.patch(f"{BASE}/{auto_id}", json={"status": "paused"}).status_code == 502
    mock_k8s_service.suspend_cronjob.assert_not_called()
    mock_external_services["save_thing"].assert_not_awaited()
    mock_external_services["delete_thing"].assert_not_awaited()


def test_status_things_failure_restores_cronjob_and_deletes_a_thing_that_did_not_exist(
        client, db_session, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    mock_external_services["save_thing"].side_effect = WotError("down")
    r = client.patch(f"{BASE}/{auto_id}", json={"status": "paused"})
    assert r.status_code == 502
    assert [c.kwargs["suspend"] for c in mock_k8s_service.suspend_cronjob.call_args_list] == [True, False]
    assert db_session.query(Pipeline).one().status == "active"
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)


def test_status_things_failure_restores_the_exact_thing_read_before(
        client, db_session, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    stored = _stored_thing_with_extras()
    original = json.loads(json.dumps(stored))
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = stored
    mock_external_services["save_thing"].reset_mock()
    mock_external_services["save_thing"].side_effect = WotError("down")
    assert client.patch(f"{BASE}/{auto_id}", json={"status": "paused"}).status_code == 502
    saved = [c.args[0] for c in mock_external_services["save_thing"].await_args_list]
    assert len(saved) == 2 and saved[0]["properties"]["status"]["const"] == "paused"
    assert saved[1] == original and saved[1]["links"] == original["links"]
    mock_external_services["delete_thing"].assert_not_awaited()
    assert [c.kwargs["suspend"] for c in mock_k8s_service.suspend_cronjob.call_args_list] == [True, False]


def test_writes_wait_longer_than_a_slow_thing_update():
    assert WOT_WRITE_TIMEOUT.read >= 60


def test_status_k8s_failure_is_502_without_touching_thing(client, mock_external_services, mock_k8s_service):
    auto_id = _create(client)
    mock_external_services["save_thing"].reset_mock()
    mock_k8s_service.suspend_cronjob.side_effect = ApiException(status=500)
    assert client.patch(f"{BASE}/{auto_id}", json={"status": "paused"}).status_code == 502
    mock_external_services["save_thing"].assert_not_awaited()


def test_status_db_failure_restores_cronjob_and_deletes_a_thing_that_did_not_exist(
        client, db_session, mock_external_services, mock_k8s_service, mocker):
    auto_id = _create(client)
    mocker.patch.object(db_session, "commit", side_effect=SQLAlchemyError("db down"))
    r = client.patch(f"{BASE}/{auto_id}", json={"status": "paused"})
    assert r.status_code == 500
    assert [c.kwargs["suspend"] for c in mock_k8s_service.suspend_cronjob.call_args_list] == [True, False]
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)


def test_status_db_failure_restores_the_exact_thing_read_before(
        client, db_session, mock_external_services, mock_k8s_service, mocker):
    auto_id = _create(client)
    stored = _stored_thing_with_extras()
    original = json.loads(json.dumps(stored))
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = stored
    mock_external_services["save_thing"].reset_mock()
    mocker.patch.object(db_session, "commit", side_effect=SQLAlchemyError("db down"))
    assert client.patch(f"{BASE}/{auto_id}", json={"status": "paused"}).status_code == 500
    saved = [c.args[0] for c in mock_external_services["save_thing"].await_args_list]
    assert saved[-1] == original
    mock_external_services["delete_thing"].assert_not_awaited()


def test_status_gives_old_pipeline_its_thing(client, db_session, mock_external_services):
    db_session.add(Pipeline(
        name="Machine Temperature Monitor", cron_expression="*/5 * * * *", status="active",
        source_things=json.dumps(PAYLOAD["source_things"]), ml_model="temp-anomaly-v1",
        target_events=json.dumps(PAYLOAD["target_events"]),
    ))
    db_session.commit()
    assert client.patch(f"{BASE}/{THING_ID}", json={"status": "paused"}).status_code == 200
    assert mock_external_services["save_thing"].await_args.args[0] == _td("paused")


def test_old_row_without_a_thing_is_listed_and_read_from_the_row(client, db_session, mock_external_services):
    db_session.add(Pipeline(
        name="Machine Temperature Monitor", cron_expression="*/5 * * * *", status="paused",
        source_things=json.dumps(PAYLOAD["source_things"]), ml_model="temp-anomaly-v1",
        target_events=json.dumps(PAYLOAD["target_events"]),
    ))
    db_session.commit()
    assert client.get(BASE).json()["results"] == [_td("paused")]
    mock_external_services["get_thing"].assert_not_awaited()  # the list never calls the Things service
    assert client.get(f"{BASE}/{THING_ID}").json() == _td("paused")  # no stored Thing: built from the row


# --- WotService (HTTP mocked with httpx.MockTransport) --------------------------------

_REAL_ASYNC_CLIENT = httpx.AsyncClient  # captured before any patching


def _wot(monkeypatch, handler):
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(
        "src.services.wot_service.httpx.AsyncClient",
        lambda **kw: _REAL_ASYNC_CLIENT(transport=transport, **kw),
    )
    return WotService("http://things.test")


@pytest.mark.anyio
async def test_get_thing_404_is_none_and_500_is_error(monkeypatch):
    service = _wot(monkeypatch, lambda req: httpx.Response(404))
    assert await service.get_thing("urn:x:y") is None
    service = _wot(monkeypatch, lambda req: httpx.Response(500))
    with pytest.raises(WotError):
        await service.get_thing("urn:x:y")


@pytest.mark.anyio
async def test_get_thing_network_failure_and_bad_json(monkeypatch):
    def boom(req):
        raise httpx.ConnectError("down")
    with pytest.raises(WotError):
        await _wot(monkeypatch, boom).get_thing("urn:x:y")
    with pytest.raises(WotError):
        await _wot(monkeypatch, lambda req: httpx.Response(200, content=b"not json")).get_thing("urn:x:y")


@pytest.mark.anyio
async def test_save_thing_puts_with_encoded_id(monkeypatch):
    seen = []
    def handler(req):
        seen.append(req)
        return httpx.Response(200)
    await _wot(monkeypatch, handler).save_thing({"id": "urn:a:b/c d"})
    assert seen[0].method == "PUT"
    assert seen[0].url.raw_path == b"/things/urn:a:b%2Fc%20d"
    assert json.loads(seen[0].content) == {"id": "urn:a:b/c d"}


@pytest.mark.anyio
async def test_save_thing_failure_raises(monkeypatch):
    with pytest.raises(WotError):
        await _wot(monkeypatch, lambda req: httpx.Response(500)).save_thing({"id": "urn:a:b"})


@pytest.mark.anyio
async def test_delete_thing_success_and_failures(monkeypatch):
    await _wot(monkeypatch, lambda req: httpx.Response(204)).delete_thing("urn:a:b")
    with pytest.raises(WotError):
        await _wot(monkeypatch, lambda req: httpx.Response(500)).delete_thing("urn:a:b")


@pytest.mark.anyio
async def test_delete_thing_404_and_gone_is_success(monkeypatch):
    await _wot(monkeypatch, lambda req: httpx.Response(404)).delete_thing("urn:a:b")


@pytest.mark.anyio
async def test_delete_thing_404_but_still_exists_is_error(monkeypatch):
    def handler(req):
        return httpx.Response(404) if req.method == "DELETE" else httpx.Response(200, json={"id": "urn:a:b"})
    with pytest.raises(WotError):
        await _wot(monkeypatch, handler).delete_thing("urn:a:b")


# --- static inputs --------------------------------------------------------------------------

STATIC = {"text": "1", "flag": True, "whole": 1, "decimal": 1.5, "off": False}


def test_td_always_has_the_static_inputs_property():
    assert _td()["properties"]["static_inputs"] == {
        "type": "object", "readOnly": True, "const": {}, "forms": []}
    td = build_pipeline_thing("p", "* * * * *", {}, "m", [], "active", static_inputs=STATIC)
    assert td["properties"]["static_inputs"]["const"] == STATIC
    assert td["properties"]["static_inputs"]["type"] == "object"


def test_round_trip_keeps_static_input_types():
    td = build_pipeline_thing(
        PAYLOAD["name"], PAYLOAD["cron_expression"], {}, PAYLOAD["ml_model"], [], "active", static_inputs=STATIC)
    wire = json.loads(json.dumps(_things_service_view(td)))
    config, _ = pipeline_from_thing(PipelineThingRequest.model_validate(wire))
    assert config.static_inputs == STATIC
    assert {k: type(v) for k, v in config.static_inputs.items()} == {k: type(v) for k, v in STATIC.items()}
    assert config.source_things == {}


def test_td_without_optional_properties_gets_defaults():
    td = _td()
    for name in ("static_inputs", "source_things", "status"):
        del td["properties"][name]
    config, status = pipeline_from_thing(PipelineThingRequest.model_validate(td))
    assert config.static_inputs == {} and config.source_things == {} and status == "active"


def test_post_static_input_repeating_a_mapping_key_is_422(client, mock_k8s_service):
    td = _td()
    td["properties"]["static_inputs"]["const"] = {"t1": 1}
    assert client.post(BASE, json=td).status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


def test_post_paused_td_creates_a_suspended_cronjob(client, mock_k8s_service):
    r = client.post(BASE, json=_things_service_view(_td("paused")))
    assert r.status_code == 200
    # "observable" is extra content of the body: it is saved and returned with the generated content
    assert r.json() == {**_td("paused"), "observable": False}
    assert mock_k8s_service.create_cronjob.call_args.kwargs["suspend"] is True


def test_post_existing_pipeline_is_409(client, mock_external_services):
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = {"id": THING_ID}
    assert client.post(BASE, json=_td()).status_code == 409


def test_with_status_copies_and_changes_only_the_status():
    stored = _stored_thing_with_extras()
    before = json.loads(json.dumps(stored))
    changed = with_status(stored, "paused")
    assert stored == before
    assert changed["properties"]["status"]["const"] == "paused"
    changed["properties"]["status"]["const"] = "active"
    assert changed == before


@pytest.mark.parametrize("handler", [
    lambda request: httpx.Response(500),
    lambda request: (_ for _ in ()).throw(httpx.ConnectError(f"cannot reach {request.url}")),
])
@pytest.mark.parametrize("call", ["get", "save", "delete"])
def test_wot_errors_never_show_the_service_address(mocker, handler, call):
    real_client = httpx.AsyncClient
    mocker.patch(
        "src.services.wot_service.httpx.AsyncClient",
        lambda **kwargs: real_client(transport=httpx.MockTransport(handler), **kwargs),
    )
    service = WotService("http://private-host:1234")
    coroutine = {
        "get": lambda: service.get_thing("urn:a:b"),
        "save": lambda: service.save_thing({"id": "urn:a:b"}),
        "delete": lambda: service.delete_thing("urn:a:b"),
    }[call]()
    with pytest.raises(WotError) as error:
        asyncio.run(coroutine)
    assert "private-host" not in str(error.value)
