"""Content that people add to the pipeline Thing (links, rules, subscriptions, other properties)."""
import copy
import json

import httpx
import pytest

from src.services.wot_service import WotError, WotRejectedError, WotService
from tests.test_pipelines import make_td, minimal_td

BASE = "/api/v1/pipelines"
THING_ID = "urn:inference-pipelines:extras-pipeline"

LINKS = [{"href": "urn:dev:ops:sensor-01", "rel": "monitors"}]
RULES = [{"name": "alert-rule", "when": {"gt": 5}}]
SUBSCRIBED = ["ops.alerts"]
MY_PROPERTY = {"type": "string", "const": "people", "forms": []}


def _td(**kwargs):
    return make_td("Extras Pipeline", target_events=[{"topic": "t", "event_type": "e"}], **kwargs)


def _td_with_extras(**overrides):
    td = _td()
    td.update({
        "links": copy.deepcopy(LINKS), "otv2:rules": copy.deepcopy(RULES), "otv2:subscribedEvents": list(SUBSCRIBED),
        "version": {"instance": "1.0.0"}, "security": ["nosec_sc"],
    })
    td["properties"]["mine"] = copy.deepcopy(MY_PROPERTY)
    td.update(overrides)
    return td


@pytest.fixture
def things(mock_external_services):
    """A small fake Things service: save, get and delete work on a dict."""
    store = {}

    async def get_thing(thing_id):
        if thing_id in store:
            return copy.deepcopy(store[thing_id])
        return None if thing_id.startswith("urn:inference-pipelines:") else {"id": thing_id, "properties": {}}

    async def save_thing(td):
        store[td["id"]] = copy.deepcopy(td)

    async def delete_thing(thing_id):
        store.pop(thing_id, None)

    mock_external_services["get_thing"].side_effect = get_thing
    mock_external_services["save_thing"].side_effect = save_thing
    mock_external_services["delete_thing"].side_effect = delete_thing
    return store


# --- POST ----------------------------------------------------------------------------------------

def test_post_saves_the_extras_with_the_generated_content_and_returns_what_was_saved(client, things):
    td = _td_with_extras()
    r = client.post(BASE, json=td)
    assert r.status_code == 200
    saved = things[THING_ID]
    assert r.json() == saved
    assert saved["links"] == LINKS and saved["otv2:rules"] == RULES and saved["otv2:subscribedEvents"] == SUBSCRIBED
    assert saved["version"] == {"instance": "1.0.0"} and saved["security"] == ["nosec_sc"]
    assert saved["properties"]["mine"] == MY_PROPERTY
    assert saved == td  # nothing else changed: the body was already the generated content plus the extras


def test_post_generated_content_wins_and_extras_inside_generated_properties_are_ignored(client, things):
    td = _td_with_extras()
    td["description"] = "mine"
    td["actions"] = {"own": {}}
    td["events"] = {"own": {}}
    td["properties"]["cron_expression"]["observable"] = True
    td["properties"]["cron_expression"]["links"] = ["x"]
    client.post(BASE, json=td)
    saved = things[THING_ID]
    assert saved["description"] == _td()["description"]
    assert saved["actions"] == _td()["actions"] and saved["events"] == _td()["events"]
    assert saved["properties"]["cron_expression"] == _td()["properties"]["cron_expression"]


def test_post_null_extras_count_as_absent(client, things):
    td = _td()
    td.update({"links": None, "security": None, "otv2:rules": None})
    td["properties"]["mine"] = None
    assert client.post(BASE, json=td).status_code == 200
    assert things[THING_ID] == _td()


def test_post_extra_type_and_context_values_are_added_to_ours(client, things):
    td = _td()
    td["@type"] = ["InferencePipeline", "ex:Mine"]
    td["@context"] = ["https://www.w3.org/2022/wot/td/v1.1", {"ex": "https://example.org/"}]
    r = client.post(BASE, json=td)
    assert r.status_code == 200
    assert r.json()["@type"] == ["ex:Mine", "InferencePipeline"]
    assert r.json()["@context"] == [{"ex": "https://example.org/"}, "https://www.w3.org/2022/wot/td/v1.1"]
    # Posting what GET returns gives the same Thing
    assert client.get(f"{BASE}/{THING_ID}").json() == r.json()


def test_plain_post_keeps_type_and_context_as_text(client, things):
    assert client.post(BASE, json=minimal_td("extras-pipeline")).json()["@type"] == "InferencePipeline"


@pytest.mark.parametrize("path,value", [
    (["links"], {"href": "x"}), (["links"], "text"), (["links"], [float("nan")]),
    (["otv2:rules"], [{"deep": {"x": [float("inf")]}}]), (["version"], {"v": float("-inf")}),
    (["properties", "mine"], "text"), (["properties", "mine"], [1]), (["properties", "mine"], {"a": [float("nan")]}),
    (["@type"], 5), (["@type"], [{"a": 1}]), (["@context"], 5),
])
def test_post_malformed_extras_are_422(client, things, mock_k8s_service, path, value):
    td = _td()
    target = td
    for key in path[:-1]:
        target = target.setdefault(key, {})
    target[path[-1]] = value
    body = json.dumps(td)  # NaN and Infinity are written as such, as a client in Python or JavaScript might
    r = client.post(BASE, content=body, headers={"Content-Type": "application/json"})
    assert r.status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()
    assert things == {}


def test_round_trip_post_get_post_with_links_rules_subscriptions_and_an_extra_property(client, things):
    first = client.post(BASE, json=_td_with_extras()).json()
    got = client.get(f"{BASE}/{THING_ID}").json()
    assert got == first
    assert client.delete(f"{BASE}/{THING_ID}").status_code == 204
    assert things == {}
    again = client.post(BASE, json=got)
    assert again.status_code == 200 and again.json() == first
    assert client.get(f"{BASE}/{THING_ID}").json() == first


# --- GET -----------------------------------------------------------------------------------------

def test_get_returns_the_stored_thing_with_the_row_configuration_on_top(client, things):
    client.post(BASE, json=_td_with_extras())
    # Somebody changed the Thing in the Things service: a link added, the stored status edited by hand
    things[THING_ID]["links"].append({"href": "urn:other", "rel": "related"})
    things[THING_ID]["properties"]["status"]["const"] = "paused"
    got = client.get(f"{BASE}/{THING_ID}").json()
    assert got["links"] == LINKS + [{"href": "urn:other", "rel": "related"}]
    assert got["properties"]["status"]["const"] == "active"  # the row wins for the configuration


def test_get_things_failure_is_502_never_a_silently_incomplete_thing(client, things, mock_external_services):
    client.post(BASE, json=_td_with_extras())
    mock_external_services["get_thing"].side_effect = WotError("down")
    assert client.get(f"{BASE}/{THING_ID}").status_code == 502


def test_get_without_a_stored_thing_gives_the_thing_built_from_the_row(client, things):
    client.post(BASE, json=_td_with_extras())
    things.clear()
    assert client.get(f"{BASE}/{THING_ID}").json() == _td()


def test_list_is_built_from_rows_without_links_and_without_things_calls(client, things, mock_external_services):
    client.post(BASE, json=_td_with_extras())
    mock_external_services["get_thing"].reset_mock()
    results = client.get(BASE).json()["results"]
    assert results == [_td()] and "links" not in results[0]
    mock_external_services["get_thing"].assert_not_called()


def test_patch_response_includes_the_links(client, things):
    client.post(BASE, json=_td_with_extras())
    r = client.patch(f"{BASE}/{THING_ID}", json={"status": "paused"})
    assert r.status_code == 200
    assert r.json() == things[THING_ID]
    assert r.json()["links"] == LINKS and r.json()["properties"]["status"]["const"] == "paused"


# --- PUT -----------------------------------------------------------------------------------------

def _created(client, things):
    client.post(BASE, json=_td_with_extras())
    return copy.deepcopy(things[THING_ID])


def test_put_create_is_post(client, things, mock_k8s_service):
    r = client.put(f"{BASE}/{THING_ID}", json=_td_with_extras())
    assert r.status_code == 200 and r.json() == things[THING_ID]
    assert r.json()["links"] == LINKS
    mock_k8s_service.create_cronjob.assert_called_once()


def test_put_without_extras_keeps_the_stored_ones(client, things):
    original = _created(client, things)
    td = _td(cron_expression="*/10 * * * *")
    r = client.put(f"{BASE}/{THING_ID}", json=td)
    assert r.status_code == 200 and r.json() == things[THING_ID]
    saved = things[THING_ID]
    assert saved["links"] == LINKS and saved["otv2:rules"] == RULES and saved["properties"]["mine"] == MY_PROPERTY
    assert saved["properties"]["cron_expression"]["const"] == "*/10 * * * *"
    assert saved["version"] == original["version"]


def test_put_replaces_the_extras_present_in_the_body_and_keeps_the_absent_ones(client, things):
    _created(client, things)
    td = _td()
    td["links"] = [{"href": "urn:new", "rel": "next"}]
    td["properties"]["mine"] = {"type": "string", "const": "changed"}
    td["properties"]["added"] = {"type": "number", "const": 1}
    saved = client.put(f"{BASE}/{THING_ID}", json=td).json()
    assert saved["links"] == [{"href": "urn:new", "rel": "next"}]
    assert saved["properties"]["mine"] == {"type": "string", "const": "changed"}
    assert saved["properties"]["added"] == {"type": "number", "const": 1}
    assert saved["otv2:rules"] == RULES and saved["otv2:subscribedEvents"] == SUBSCRIBED


def test_put_with_an_empty_list_removes_the_links(client, things):
    _created(client, things)
    td = _td()
    td["links"] = []
    saved = client.put(f"{BASE}/{THING_ID}", json=td).json()
    assert saved["links"] == []
    assert saved["otv2:rules"] == RULES


def test_put_keeps_the_types_of_the_stored_thing_and_adds_those_of_the_body(client, things):
    _created(client, things)
    things[THING_ID]["@type"] = ["InferencePipeline", "ex:Stored"]
    things[THING_ID]["@context"] = ["https://www.w3.org/2022/wot/td/v1.1", "https://example.org/stored"]
    td = _td()
    td["@type"] = ["InferencePipeline", "ex:Body"]
    saved = client.put(f"{BASE}/{THING_ID}", json=td).json()
    assert saved["@type"] == ["InferencePipeline", "ex:Stored", "ex:Body"]
    assert saved["@context"] == ["https://www.w3.org/2022/wot/td/v1.1", "https://example.org/stored"]


def test_put_response_is_exactly_what_was_saved_and_get_returns_it(client, things):
    _created(client, things)
    td = _td(ml_model="m2")
    r = client.put(f"{BASE}/{THING_ID}", json=td)
    assert r.json() == things[THING_ID]
    assert client.get(f"{BASE}/{THING_ID}").json() == r.json()


def test_put_rollback_restores_the_exact_stored_thing_with_its_links(client, things, mock_external_services, mock_k8s_service):
    original = _created(client, things)
    mock_k8s_service.replace_cronjob.return_value = "previous-spec"
    seen = []

    async def failing_save(td):
        seen.append(copy.deepcopy(td))
        if len(seen) == 1:
            raise WotError("down")
        things[td["id"]] = copy.deepcopy(td)

    mock_external_services["save_thing"].side_effect = failing_save
    td = _td(ml_model="m2")
    td["links"] = []
    assert client.put(f"{BASE}/{THING_ID}", json=td).status_code == 502
    assert seen[0]["links"] == [] and seen[1] == original
    assert things[THING_ID] == original
    mock_k8s_service.restore_cronjob.assert_called_once_with("extras-pipeline", "previous-spec")


# --- rejected by the Things service ----------------------------------------------------------------

def test_post_rejected_by_things_is_422_after_the_same_compensation(client, mock_external_services, mock_k8s_service):
    mock_external_services["save_thing"].side_effect = WotRejectedError("rejected")
    assert client.post(BASE, json=_td()).status_code == 422
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)
    mock_k8s_service.delete_cronjob.assert_called_once_with("extras-pipeline")


def test_put_rejected_by_things_is_422_after_restoring(client, things, mock_external_services, mock_k8s_service):
    original = _created(client, things)
    mock_k8s_service.replace_cronjob.return_value = "previous-spec"
    mock_external_services["save_thing"].side_effect = WotRejectedError("rejected")
    assert client.put(f"{BASE}/{THING_ID}", json=_td(ml_model="m2")).status_code == 422
    mock_k8s_service.restore_cronjob.assert_called_once_with("extras-pipeline", "previous-spec")


def test_other_things_failures_stay_502(client, mock_external_services):
    mock_external_services["save_thing"].side_effect = WotError("down")
    assert client.post(BASE, json=_td()).status_code == 502


@pytest.mark.anyio
async def test_save_thing_400_is_a_rejection_without_address_or_body(monkeypatch):
    real = httpx.AsyncClient
    transport = httpx.MockTransport(lambda request: httpx.Response(400, text="secret body http://private-host:1234"))
    monkeypatch.setattr("src.services.wot_service.httpx.AsyncClient", lambda **kw: real(transport=transport, **kw))
    with pytest.raises(WotRejectedError) as error:
        await WotService("http://private-host:1234").save_thing({"id": "urn:a:b"})
    assert "private-host" not in str(error.value) and "secret" not in str(error.value)


@pytest.mark.anyio
@pytest.mark.parametrize("status", [401, 404, 500, 503])
async def test_save_thing_other_errors_are_plain_wot_errors(monkeypatch, status):
    real = httpx.AsyncClient
    transport = httpx.MockTransport(lambda request: httpx.Response(status))
    monkeypatch.setattr("src.services.wot_service.httpx.AsyncClient", lambda **kw: real(transport=transport, **kw))
    with pytest.raises(WotError) as error:
        await WotService("http://things.test").save_thing({"id": "urn:a:b"})
    assert not isinstance(error.value, WotRejectedError)
