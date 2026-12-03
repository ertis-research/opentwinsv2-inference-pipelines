import json
from urllib.parse import quote

import pytest

from src.schemas.pipeline import PropertyMapping, TargetEvent
from src.services.pipeline_thing import build_pipeline_thing, pipeline_thing_id

BASE = "/api/v1/pipelines"


def make_td(name, cron_expression="0 * * * *", source_things=None, ml_model="m1", target_events=None,
            status="active", static_inputs=None):
    """A pipeline Thing Description as a client would post it."""
    return build_pipeline_thing(
        name=name,
        cron_expression=cron_expression,
        source_things={
            thing_id: [PropertyMapping(**m) for m in mappings]
            for thing_id, mappings in (source_things or {}).items()
        },
        ml_model=ml_model,
        target_events=[TargetEvent(**te) for te in (target_events or [])],
        status=status,
        static_inputs=static_inputs,
    )


def minimal_td(name="min-pipeline"):
    """Only what is required: id, title and three const properties."""
    return {
        "id": pipeline_thing_id(name),
        "title": name,
        "properties": {
            "cron_expression": {"const": "0 * * * *"},
            "ml_model": {"const": "m1"},
            "target_events": {"const": []},
        },
    }


def test_create_pipeline_returns_the_saved_td(client, mock_external_services):
    td = make_td(
        "test-pipeline", "*/5 * * * *",
        source_things={"urn:dev:wot:sensor-1": [{"property": "temp", "mapping_key": "t"}]},
        ml_model="test-model",
        target_events=[{"topic": "test-topic", "event_type": "test-event"}],
    )
    response = client.post(BASE, json=td)
    assert response.status_code == 200
    assert response.json() == td
    assert mock_external_services["save_thing"].await_args.args[0] == td


def test_minimal_td_creates_with_defaults(client, mock_k8s_service, mock_external_services):
    r = client.post(BASE, json=minimal_td())
    assert r.status_code == 200
    body = r.json()
    assert body["id"] == "urn:inference-pipelines:min-pipeline"
    assert body["properties"]["status"]["const"] == "active"
    assert body["properties"]["source_things"]["const"] == {}
    assert body["properties"]["static_inputs"]["const"] == {}
    assert mock_k8s_service.create_cronjob.call_args.kwargs["suspend"] is False
    assert mock_external_services["save_thing"].await_args.args[0] == body


def test_responses_have_no_numeric_id_or_thing_id_field(client):
    body = client.post(BASE, json=minimal_td()).json()
    assert isinstance(body["id"], str)
    assert "thing_id" not in body and "name" not in body
    for item in (client.get(f"{BASE}/{body['id']}").json(), client.get(BASE).json()["results"][0]):
        assert isinstance(item["id"], str) and "thing_id" not in item


def test_extras_in_the_posted_td_are_ignored(client):
    td = minimal_td()
    td.update({"links": [{"href": "x"}], "security": None, "something": 1})
    td["properties"]["ml_model"].update({"observable": False, "forms": None})
    td["properties"]["unknown"] = {"const": 1}
    assert client.post(BASE, json=td).status_code == 200


def test_list_pipelines(client):
    client.post(BASE, json=minimal_td("auto-1"))
    response = client.get(BASE)
    assert response.status_code == 200
    results = response.json()["results"]
    assert len(results) == 1 and results[0]["title"] == "auto-1"


def test_get_pipeline_by_thing_id(client):
    td = make_td("auto-2", source_things={"t1": []})
    client.post(BASE, json=td)
    response = client.get(f"{BASE}/{td['id']}")
    assert response.status_code == 200
    assert response.json() == td


def test_list_does_not_call_the_things_service(client, mock_external_services):
    client.post(BASE, json=minimal_td())
    for mock in mock_external_services.values():
        mock.reset_mock()
    assert client.get(BASE).status_code == 200
    for mock in mock_external_services.values():
        mock.assert_not_called()


def test_get_one_reads_the_stored_thing_only_to_include_what_people_added(client, mock_external_services):
    td = client.post(BASE, json=minimal_td()).json()
    for mock in mock_external_services.values():
        mock.reset_mock()
    assert client.get(f"{BASE}/{td['id']}").status_code == 200
    mock_external_services["get_thing"].assert_awaited_once_with(td["id"])
    mock_external_services["save_thing"].assert_not_called()
    mock_external_services["delete_thing"].assert_not_called()


def test_get_after_post_and_posted_again_after_delete_gives_the_same_pipeline(client):
    td = make_td(
        "Round Trip", source_things={"urn:dev:s": [{"property": "p", "mapping_key": "k"}]},
        static_inputs={"text": "1", "flag": True, "whole": 1, "decimal": 1.5},
        target_events=[{"topic": "t", "event_type": "e"}], status="paused",
    )
    client.post(BASE, json=td)
    first = client.get(f"{BASE}/{td['id']}").json()
    assert client.delete(f"{BASE}/{td['id']}").status_code == 204
    assert client.post(BASE, json=first).json() == first
    assert client.get(f"{BASE}/{td['id']}").json() == first


def test_encoded_and_plain_ids_work_on_every_path(client):
    td = client.post(BASE, json=minimal_td("Encoded Id")).json()
    for thing_id in (td["id"], quote(td["id"], safe="")):
        assert client.get(f"{BASE}/{thing_id}").json() == td
        assert client.post(f"{BASE}/{thing_id}/runs").status_code == 200
        assert client.get(f"{BASE}/{thing_id}/runs").status_code == 200
        assert client.patch(f"{BASE}/{thing_id}", json={"status": "active"}).status_code == 200
    assert client.delete(f"{BASE}/{quote(td['id'], safe='')}").status_code == 204


@pytest.mark.parametrize("thing_id", ["1", "urn:other:min-pipeline", "urn:inference-pipelines:nope", "min-pipeline"])
def test_unknown_numeric_or_foreign_ids_are_404(client, thing_id):
    client.post(BASE, json=minimal_td())
    assert client.get(f"{BASE}/{thing_id}").status_code == 404
    assert client.delete(f"{BASE}/{thing_id}").status_code == 404
    assert client.patch(f"{BASE}/{thing_id}", json={"status": "paused"}).status_code == 404
    assert client.post(f"{BASE}/{thing_id}/runs").status_code == 404
    assert client.get(f"{BASE}/{thing_id}/runs").status_code == 404


def test_lookup_finds_names_with_spaces_and_capitals(client, db_session):
    from src.models.pipeline import Pipeline
    db_session.add(Pipeline(
        name="Old Row NAME", cron_expression="0 * * * *", status="active",
        source_things=json.dumps({}), ml_model="m1", target_events=json.dumps([]),
    ))
    db_session.commit()
    r = client.get(f"{BASE}/urn:inference-pipelines:old-row-name")
    assert r.status_code == 200 and r.json()["title"] == "Old Row NAME"
    assert client.get(f"{BASE}/urn:inference-pipelines:Old-Row-Name").status_code == 404


def test_lookup_of_non_ascii_names(client, db_session):
    from src.models.pipeline import Pipeline
    db_session.add(Pipeline(
        name="\u00dcn\u00ef", cron_expression="0 * * * *", status="active",
        source_things=json.dumps({}), ml_model="m1", target_events=json.dumps([]),
    ))
    db_session.commit()
    assert client.get(f"{BASE}/{quote('urn:inference-pipelines:\u00fcn\u00ef', safe='')}").status_code == 200


def test_plain_config_body_is_422(client, mock_k8s_service):
    payload = {
        "name": "plain", "cron_expression": "0 * * * *", "source_things": {}, "ml_model": "m1",
        "target_events": [],
    }
    assert client.post(BASE, json=payload).status_code == 422
    assert client.post(BASE, json={**payload, "cron": "0 * * * *"}).status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


def test_import_is_not_a_create_route(client, mock_k8s_service):
    assert client.post(f"{BASE}/import", json=minimal_td()).status_code in (404, 405)
    mock_k8s_service.create_cronjob.assert_not_called()


def _td_with(path, value):
    td = minimal_td()
    target = td
    for key in path[:-1]:
        target = target[key]
    if value is ...:
        del target[path[-1]]
    else:
        target[path[-1]] = value
    return td


@pytest.mark.parametrize("path,value", [
    (["id"], ...), (["title"], ...), (["properties"], ...), (["id"], None), (["id"], 5), (["title"], None),
    (["properties"], None), (["properties"], []),
    (["properties", "cron_expression"], ...), (["properties", "ml_model"], ...),
    (["properties", "target_events"], ...),
    (["properties", "cron_expression"], None), (["properties", "cron_expression", "const"], None),
    (["properties", "cron_expression", "const"], ...), (["properties", "cron_expression", "const"], 5),
    (["properties", "ml_model", "const"], ...), (["properties", "target_events", "const"], None),
    (["properties", "target_events", "const"], {"topic": "t"}),
    (["properties", "target_events", "const"], [{"topic": "t"}]),
    (["properties", "source_things"], None), (["properties", "source_things"], {}),
    (["properties", "source_things"], {"const": None}), (["properties", "source_things"], {"const": []}),
    (["properties", "static_inputs"], None), (["properties", "static_inputs"], {"const": None}),
    (["properties", "static_inputs"], {"const": {"a": None}}), (["properties", "static_inputs"], {"const": {"": 1}}),
    (["properties", "static_inputs"], {"const": [1]}),
    (["properties", "status"], None), (["properties", "status"], {}), (["properties", "status"], {"const": None}),
    (["properties", "status"], {"const": "running"}),
])
def test_malformed_td_is_422(client, mock_k8s_service, path, value):
    assert client.post(BASE, json=_td_with(path, value)).status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


@pytest.mark.parametrize("body", [[], "text", 5, None])
def test_non_object_body_is_422(client, body):
    assert client.post(BASE, json=body).status_code == 422


def test_invalid_json_is_422(client):
    r = client.post(BASE, content="{not json", headers={"Content-Type": "application/json"})
    assert r.status_code == 422


def test_id_must_match_title(client, mock_k8s_service):
    td = minimal_td()
    td["id"] = "urn:inference-pipelines:another"
    assert client.post(BASE, json=td).status_code == 422
    td["id"] = "urn:other:min-pipeline"
    assert client.post(BASE, json=td).status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


def test_update_status(client):
    td = make_td("auto-3", source_things={})
    client.post(BASE, json=td)
    response = client.patch(f"{BASE}/{td['id']}", json={"status": "paused"})
    assert response.status_code == 200
    assert response.json() == {**td, "properties": {**td["properties"], "status": {**td["properties"]["status"], "const": "paused"}}}
    assert client.get(f"{BASE}/{td['id']}").json() == response.json()


def test_delete_pipeline_is_204_with_empty_body(client):
    td = client.post(BASE, json=minimal_td("auto-4")).json()
    response = client.delete(f"{BASE}/{td['id']}")
    assert response.status_code == 204
    assert response.content == b""
    assert client.get(f"{BASE}/{td['id']}").status_code == 404


def test_trigger_pipeline(client):
    td = client.post(BASE, json=minimal_td("auto-5")).json()
    response = client.post(f"{BASE}/{td['id']}/runs")
    assert response.status_code == 200
    assert "job_name" in response.json()


def test_get_executions(client):
    td = client.post(BASE, json=minimal_td("auto-6")).json()
    response = client.get(f"{BASE}/{td['id']}/runs")
    assert response.status_code == 200
    assert len(response.json()) > 0


def _seed(db_session, n, prefix="auto"):
    from src.models.pipeline import Pipeline
    for i in range(1, n + 1):
        db_session.add(Pipeline(
            name=f"{prefix}-{i}", cron_expression="0 * * * *", status="active",
            source_things=json.dumps({}), ml_model="m1", target_events=json.dumps([]),
        ))
    db_session.commit()


def test_list_pagination_first_and_second_page(client, db_session):
    _seed(db_session, 5)
    r = client.get("/api/v1/pipelines?page=1&pageSize=2").json()
    assert [a["title"] for a in r["results"]] == ["auto-1", "auto-2"]
    assert r["pagination"] == {
        "total_items": 5, "total_pages": 3, "current_page": 1,
        "page_size": 2, "has_next": True, "has_prev": False,
    }
    r = client.get("/api/v1/pipelines?page=2&pageSize=2").json()
    assert [a["title"] for a in r["results"]] == ["auto-3", "auto-4"]
    assert r["pagination"]["has_next"] is True
    assert r["pagination"]["has_prev"] is True


def test_list_pagination_last_page(client, db_session):
    _seed(db_session, 5)
    r = client.get("/api/v1/pipelines?page=3&pageSize=2").json()
    assert [a["title"] for a in r["results"]] == ["auto-5"]
    assert r["pagination"]["has_next"] is False
    assert r["pagination"]["has_prev"] is True


def test_list_pagination_out_of_range(client, db_session):
    _seed(db_session, 3)
    r = client.get("/api/v1/pipelines?page=10&pageSize=2").json()
    assert r["results"] == []
    assert r["pagination"]["total_items"] == 3
    assert r["pagination"]["has_next"] is False


def test_list_pagination_empty(client):
    r = client.get("/api/v1/pipelines").json()
    assert r["results"] == []
    assert r["pagination"]["total_items"] == 0
    assert r["pagination"]["total_pages"] == 0
    assert r["pagination"]["has_next"] is False
    assert r["pagination"]["has_prev"] is False


def test_list_pagination_search(client, db_session):
    _seed(db_session, 3, "alpha")
    _seed(db_session, 2, "beta")
    r = client.get("/api/v1/pipelines?search=beta").json()
    assert r["pagination"]["total_items"] == 2
    assert all("beta" in a["title"] for a in r["results"])


def test_list_page_zero_is_422(client):
    assert client.get("/api/v1/pipelines?page=0").status_code == 422


# --- static inputs ---------------------------------------------------------------------------

STATIC_BASE = BASE
THING_MAPPINGS = {"urn:dev:sensor-1": [{"property": "temp", "mapping_key": "t"}]}
MIXED_STATIC = {"text": "1", "flag": True, "whole": 1, "decimal": 1.5, "zero": 0, "off": False, "float_one": 1.0}


def _static_td(**kwargs):
    return make_td("static-pipeline", target_events=[{"topic": "t", "event_type": "e"}], **kwargs)


def _cronjob_env(mock_k8s_service):
    return mock_k8s_service.create_cronjob.call_args.kwargs["env_vars"]


def test_create_with_things_only_has_empty_static_inputs(client, mock_k8s_service):
    r = client.post(STATIC_BASE, json=_static_td(source_things=THING_MAPPINGS))
    assert r.status_code == 200
    assert r.json()["properties"]["static_inputs"]["const"] == {}
    assert json.loads(_cronjob_env(mock_k8s_service)["STATIC_INPUTS"]) == {}
    assert json.loads(_cronjob_env(mock_k8s_service)["SOURCE_THINGS"]) == THING_MAPPINGS


def test_create_with_static_inputs_only(client, mock_k8s_service, mock_external_services):
    r = client.post(STATIC_BASE, json=_static_td(static_inputs=MIXED_STATIC))
    assert r.status_code == 200
    assert r.json()["properties"]["source_things"]["const"] == {}
    assert r.json()["properties"]["static_inputs"]["const"] == MIXED_STATIC
    env = _cronjob_env(mock_k8s_service)
    assert json.loads(env["SOURCE_THINGS"]) == {}
    # The types survive the trip through the CronJob variable
    stored = json.loads(env["STATIC_INPUTS"])
    assert stored == MIXED_STATIC
    assert {k: type(v) for k, v in stored.items()} == {k: type(v) for k, v in MIXED_STATIC.items()}
    # No Thing has to exist: only the pipeline Thing itself is looked up
    looked_up = [c.args[0] for c in mock_external_services["get_thing"].await_args_list]
    assert looked_up == ["urn:inference-pipelines:static-pipeline"]


def test_create_with_things_and_static_inputs(client, mock_k8s_service):
    r = client.post(STATIC_BASE, json=_static_td(source_things=THING_MAPPINGS, static_inputs={"mode": "fast"}))
    assert r.status_code == 200
    assert json.loads(_cronjob_env(mock_k8s_service)["STATIC_INPUTS"]) == {"mode": "fast"}
    assert r.json()["properties"]["static_inputs"]["const"] == {"mode": "fast"}


def test_create_with_no_inputs_at_all(client, mock_k8s_service):
    r = client.post(STATIC_BASE, json=_static_td())
    assert r.status_code == 200
    assert json.loads(_cronjob_env(mock_k8s_service)["SOURCE_THINGS"]) == {}


def test_static_inputs_keep_their_types_when_read_back(client):
    td = client.post(STATIC_BASE, json=_static_td(static_inputs=MIXED_STATIC)).json()
    for body in (client.get(f"{STATIC_BASE}/{td['id']}").json(), client.get(STATIC_BASE).json()["results"][0]):
        values = body["properties"]["static_inputs"]["const"]
        assert values == MIXED_STATIC
        assert {k: type(v) for k, v in values.items()} == {k: type(v) for k, v in MIXED_STATIC.items()}


@pytest.mark.parametrize("bad", [None, [1], {"a": 1}, {"": 1}])
def test_invalid_static_values_are_422(client, mock_k8s_service, bad):
    value = bad if isinstance(bad, dict) and "" in bad else {"x": bad}
    td = _static_td()
    td["properties"]["static_inputs"]["const"] = value
    assert client.post(STATIC_BASE, json=td).status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


@pytest.mark.parametrize("literal", ["NaN", "Infinity", "-Infinity"])
def test_nan_and_infinity_are_422(client, mock_k8s_service, literal):
    raw = json.dumps(_static_td()).replace('"static_inputs": {"type": "object", "readOnly": true, "const": {}',
                                          '"static_inputs": {"type": "object", "readOnly": true, "const": {"x": ' + literal + '}')
    assert literal in raw
    r = client.post(STATIC_BASE, content=raw, headers={"Content-Type": "application/json"})
    assert r.status_code == 422
    mock_k8s_service.create_cronjob.assert_not_called()


def test_static_input_with_the_mapping_key_of_a_thing_is_422(client, mock_k8s_service):
    r = client.post(STATIC_BASE, json=_static_td(source_things=THING_MAPPINGS, static_inputs={"t": 1}))
    assert r.status_code == 422
    assert "t" in json.dumps(r.json()["detail"])
    mock_k8s_service.create_cronjob.assert_not_called()


def test_static_input_may_share_a_name_with_a_property(client):
    # Only mapping_key names model inputs; the Thing property name is a different namespace.
    r = client.post(STATIC_BASE, json=_static_td(source_things=THING_MAPPINGS, static_inputs={"temp": 1}))
    assert r.status_code == 200


def test_row_made_before_static_inputs_lists_and_reads_fine(client, db_session):
    from src.models.pipeline import Pipeline
    db_session.add(Pipeline(
        name="old-row", cron_expression="0 * * * *", status="active", source_things=json.dumps(THING_MAPPINGS),
        ml_model="m1", target_events=json.dumps([]), static_inputs=None,
    ))
    db_session.commit()
    assert client.get(STATIC_BASE).json()["results"][0]["properties"]["static_inputs"]["const"] == {}
    one = client.get(f"{STATIC_BASE}/urn:inference-pipelines:old-row").json()
    assert one["properties"]["static_inputs"]["const"] == {}


def test_status_update_keeps_static_inputs_in_the_pipeline_thing(client, mock_external_services):
    td = client.post(STATIC_BASE, json=_static_td(static_inputs=MIXED_STATIC)).json()
    assert client.patch(f"{STATIC_BASE}/{td['id']}", json={"status": "paused"}).status_code == 200
    saved = mock_external_services["save_thing"].await_args.args[0]
    assert saved["properties"]["static_inputs"]["const"] == MIXED_STATIC
    assert saved["properties"]["status"]["const"] == "paused"


def test_422_keeps_the_usual_error_body(client):
    error = client.post(BASE, json={"id": 1}).json()["detail"][0]
    assert error["loc"] and error["type"] and error["msg"]


def test_worker_labels_do_not_match_the_api_service_and_fit_kubernetes_limits():
    from unittest.mock import MagicMock
    from src.services.k8s_service import K8sService

    service = K8sService.__new__(K8sService)  # no Kubernetes configuration needed
    service.batch_v1, service.namespace = MagicMock(), "test"
    service.create_cronjob(name="a" * 52, schedule="0 0 * * *", image="img", env_vars={})
    body = service.batch_v1.create_namespaced_cron_job.call_args.kwargs["body"]
    labels = body.spec.job_template.spec.template.metadata.labels
    assert labels == {"app": "inference-pipelines-worker", "pipeline": "a" * 52}
    assert all(len(value) <= 63 for value in labels.values())


def test_list_runs_kubernetes_failure_is_502(client, mock_k8s_service):
    td = client.post(BASE, json=minimal_td("runs-down")).json()
    mock_k8s_service.get_job_executions.side_effect = RuntimeError("k8s down")
    response = client.get(f"{BASE}/{td['id']}/runs")
    assert response.status_code == 502
    assert "k8s down" in response.json()["detail"]


def test_delete_database_failure_is_500_and_keeps_the_row(client, db_session, mocker):
    from sqlalchemy.exc import SQLAlchemyError

    td = client.post(BASE, json=minimal_td("delete-db-down")).json()
    commit = mocker.patch.object(db_session, "commit", side_effect=SQLAlchemyError("db down"))
    response = client.delete(f"{BASE}/{td['id']}")
    assert response.status_code == 500
    assert "detail" in response.json()
    mocker.stop(commit)
    assert client.delete(f"{BASE}/{td['id']}").status_code == 204


def test_job_executions_with_jobs_that_have_not_started():
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from src.services.k8s_service import K8sService

    def job(name, start_time):
        return SimpleNamespace(
            metadata=SimpleNamespace(name=name, labels={"cronjob-name": "p"}, owner_references=None),
            status=SimpleNamespace(succeeded=None, failed=None, start_time=start_time, completion_time=None),
        )

    service = K8sService.__new__(K8sService)  # no Kubernetes configuration needed
    service.namespace = "test"
    service.batch_v1 = MagicMock()
    service.batch_v1.list_namespaced_job.return_value.items = [
        job("old", datetime(2026, 1, 1, tzinfo=timezone.utc)),
        job("waiting-1", None),
        job("new", datetime(2026, 1, 2, tzinfo=timezone.utc)),
        job("waiting-2", None),
    ]
    names = [run["name"] for run in service.get_job_executions("p")]
    assert set(names[:2]) == {"waiting-1", "waiting-2"}
    assert names[2:] == ["new", "old"]
