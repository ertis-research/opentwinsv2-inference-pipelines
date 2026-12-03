import json
from unittest.mock import MagicMock, call

import pytest
from kubernetes import client as k8s_client
from kubernetes.client.exceptions import ApiException
from sqlalchemy.exc import SQLAlchemyError

from src.models.pipeline import Pipeline
from src.services.k8s_service import K8sService
from src.services.pipeline_thing import merge_thing
from src.services.wot_service import WotError
from tests.test_pipelines import make_td, minimal_td

BASE = "/api/v1/pipelines"
NAME = "Put Pipeline"
THING_ID = "urn:inference-pipelines:put-pipeline"
OLD_SPEC = object()  # stands for the spec the CronJob had before


def _put(client, td, thing_id=None):
    return client.put(f"{BASE}/{thing_id or td['id']}", json=td)


def _original_td(**kwargs):
    return make_td(NAME, "0 * * * *", ml_model="m1", target_events=[{"topic": "t", "event_type": "e"}], **kwargs)


def _new_td(**kwargs):
    base = dict(
        cron_expression="*/10 * * * *", ml_model="m2",
        source_things={"urn:dev:s2": [{"property": "p2", "mapping_key": "k2"}]},
        static_inputs={"mode": "fast"}, target_events=[{"topic": "t2", "event_type": "e2"}],
    )
    base.update(kwargs)
    return make_td(NAME, **base)


@pytest.fixture
def existing(client, mock_k8s_service, mock_external_services):
    """A created pipeline, with the call mocks reset and replace_cronjob returning a known spec."""
    assert client.post(BASE, json=_original_td()).status_code == 200
    mock_k8s_service.reset_mock()
    mock_k8s_service.replace_cronjob.return_value = OLD_SPEC
    for mock in mock_external_services.values():
        mock.reset_mock()
    return THING_ID


def _stored_thing(td):
    thing = json.loads(json.dumps(td))
    thing["links"] = [{"href": "urn:x", "rel": "monitors"}]
    thing["rules"] = [{"name": "r"}]
    thing["subscriptions"] = [{"topic": "s"}]
    thing["properties"]["mine"] = {"type": "string", "const": "people"}
    thing["properties"]["ml_model"]["observable"] = False
    return thing


def _set_stored(mock_external_services, thing):
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = thing


def test_put_creates_when_there_is_no_row(client, mock_k8s_service, mock_external_services):
    td = _new_td()
    r = _put(client, td)
    assert r.status_code == 200 and r.json() == td
    mock_k8s_service.create_cronjob.assert_called_once()
    mock_k8s_service.replace_cronjob.assert_not_called()
    assert client.get(f"{BASE}/{td['id']}").json() == td


def test_put_create_keeps_the_post_errors(client, mock_external_services, mock_k8s_service):
    mock_external_services["get_thing"].side_effect = None
    mock_external_services["get_thing"].return_value = None
    assert _put(client, _new_td()).status_code == 404  # missing source Thing
    mock_external_services["get_thing"].return_value = {"id": THING_ID}
    assert _put(client, make_td(NAME)).status_code == 409
    mock_k8s_service.create_cronjob.assert_not_called()


def test_put_create_compensates_like_post(client, mock_external_services, mock_k8s_service):
    mock_external_services["save_thing"].side_effect = WotError("boom")
    assert _put(client, _new_td()).status_code == 502
    mock_k8s_service.delete_cronjob.assert_called_once_with("put-pipeline")
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)


def test_put_modifies_every_field(client, db_session, existing, mock_k8s_service, mock_external_services):
    td = _new_td(status="paused")
    td["title"] = "PUT Pipeline"  # same slug, new capitals
    td["id"] = THING_ID
    r = _put(client, td)
    assert r.status_code == 200 and r.json() == td
    kwargs = mock_k8s_service.replace_cronjob.call_args.kwargs
    assert kwargs["name"] == "put-pipeline" and kwargs["schedule"] == "*/10 * * * *" and kwargs["suspend"] is True
    assert kwargs["image"]
    env = kwargs["env_vars"]
    assert env["ML_MODEL"] == "m2"
    assert json.loads(env["SOURCE_THINGS"]) == {"urn:dev:s2": [{"property": "p2", "mapping_key": "k2"}]}
    assert json.loads(env["STATIC_INPUTS"]) == {"mode": "fast"}
    assert json.loads(env["TARGET_EVENTS"]) == [{"topic": "t2", "event_type": "e2"}]
    assert {"KAFKA_BROKERS", "THINGS_SERVICE_URL", "BENTLOY_SERVICE_URL"} <= env.keys()
    mock_k8s_service.create_cronjob.assert_not_called()
    assert mock_external_services["save_thing"].await_args.args[0] == td
    row = db_session.query(Pipeline).one()
    assert (row.name, row.cron_expression, row.ml_model, row.status) == ("PUT Pipeline", "*/10 * * * *", "m2", "paused")
    assert json.loads(row.static_inputs) == {"mode": "fast"}
    assert client.get(f"{BASE}/{THING_ID}").json() == td


def test_put_absent_optional_properties_mean_empty_and_keep_the_status(client, db_session, existing):
    client.patch(f"{BASE}/{THING_ID}", json={"status": "paused"})
    td = minimal_td("put-pipeline")
    r = _put(client, td)
    assert r.status_code == 200
    body = r.json()
    assert body["properties"]["status"]["const"] == "paused"
    assert body["properties"]["source_things"]["const"] == {}
    assert body["properties"]["static_inputs"]["const"] == {}
    assert db_session.query(Pipeline).one().status == "paused"


def test_put_present_status_is_applied(client, existing, mock_k8s_service):
    td = _original_td(status="paused")
    assert _put(client, td).json()["properties"]["status"]["const"] == "paused"
    assert mock_k8s_service.replace_cronjob.call_args.kwargs["suspend"] is True
    td = _original_td(status="active")
    assert _put(client, td).json()["properties"]["status"]["const"] == "active"
    assert mock_k8s_service.replace_cronjob.call_args.kwargs["suspend"] is False


def test_put_id_mismatch_is_400(client, existing, mock_k8s_service):
    assert client.put(f"{BASE}/{THING_ID}", json=minimal_td("another")).status_code == 400
    assert client.put(f"{BASE}/urn:inference-pipelines:another", json=_original_td()).status_code == 400
    mock_k8s_service.replace_cronjob.assert_not_called()
    mock_k8s_service.create_cronjob.assert_not_called()


def test_put_validation_is_422(client, existing, mock_k8s_service):
    td = _original_td()
    td["properties"]["ml_model"]["const"] = None
    assert _put(client, td).status_code == 422
    assert client.put(f"{BASE}/{THING_ID}", json={"name": "x"}).status_code == 422
    td = _original_td()
    td["title"] = "Other Name"  # id and title no longer match
    assert _put(client, td, THING_ID).status_code == 422
    mock_k8s_service.replace_cronjob.assert_not_called()


def test_put_missing_source_thing_or_model_changes_nothing(client, existing, mock_external_services, mock_k8s_service):
    mock_external_services["get_model"].return_value = None
    assert _put(client, _new_td()).status_code == 404
    mock_external_services["get_model"].return_value = {"inferred_model_name": "m2"}
    mock_external_services["get_thing"].side_effect = lambda thing_id: None
    assert _put(client, _new_td()).status_code == 404
    mock_k8s_service.replace_cronjob.assert_not_called()
    mock_external_services["save_thing"].assert_not_awaited()


def test_put_keeps_what_people_added_to_the_thing(client, existing, mock_external_services):
    stored = _stored_thing(_original_td())
    original = json.loads(json.dumps(stored))
    _set_stored(mock_external_services, stored)
    td = _new_td()
    assert _put(client, td).status_code == 200
    saved = mock_external_services["save_thing"].await_args.args[0]
    assert saved["links"] == original["links"] and saved["rules"] == original["rules"]
    assert saved["subscriptions"] == original["subscriptions"]
    assert saved["properties"]["mine"] == original["properties"]["mine"]
    assert saved["properties"]["ml_model"]["const"] == "m2"
    assert saved["properties"]["ml_model"]["observable"] is False
    assert saved["properties"]["source_things"] == td["properties"]["source_things"]
    assert stored == original  # the Thing that was read is not mutated


def test_put_reading_the_thing_fails_is_502_and_changes_nothing(client, existing, mock_external_services, mock_k8s_service):
    mock_external_services["get_thing"].side_effect = [{"id": "urn:dev:s2"}, WotError("down")]
    assert _put(client, _new_td()).status_code == 502
    mock_k8s_service.replace_cronjob.assert_not_called()
    mock_external_services["save_thing"].assert_not_awaited()


def test_put_invalid_cron_is_422_and_changes_nothing(client, db_session, existing, mock_k8s_service, mock_external_services):
    mock_k8s_service.replace_cronjob.side_effect = ApiException(status=422, reason="Unprocessable")
    assert _put(client, _new_td()).status_code == 422
    mock_k8s_service.restore_cronjob.assert_not_called()
    mock_external_services["save_thing"].assert_not_awaited()
    assert db_session.query(Pipeline).one().cron_expression == "0 * * * *"


def test_put_missing_cronjob_is_502_with_a_clear_message(client, existing, mock_k8s_service, mock_external_services):
    mock_k8s_service.replace_cronjob.side_effect = ApiException(status=404)
    r = _put(client, _new_td())
    assert r.status_code == 502
    assert "delete the pipeline and create it again" in r.json()["detail"]
    mock_external_services["save_thing"].assert_not_awaited()


@pytest.mark.parametrize("error", [ApiException(status=500), RuntimeError("down")])
def test_put_other_k8s_failure_is_502(client, existing, mock_k8s_service, error):
    mock_k8s_service.replace_cronjob.side_effect = error
    assert _put(client, _new_td()).status_code == 502


def test_put_things_failure_restores_cronjob_then_deletes_a_missing_thing(
        client, db_session, existing, mock_k8s_service, mock_external_services):
    mock_external_services["save_thing"].side_effect = WotError("down")
    assert _put(client, _new_td()).status_code == 502
    mock_k8s_service.restore_cronjob.assert_called_once_with("put-pipeline", OLD_SPEC)
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)
    assert db_session.query(Pipeline).one().ml_model == "m1"


def test_put_things_failure_restores_the_exact_thing_read(client, existing, mock_k8s_service, mock_external_services):
    stored = _stored_thing(_original_td())
    original = json.loads(json.dumps(stored))
    _set_stored(mock_external_services, stored)
    mock_external_services["save_thing"].side_effect = WotError("down")
    assert _put(client, _new_td()).status_code == 502
    saved = [c.args[0] for c in mock_external_services["save_thing"].await_args_list]
    assert len(saved) == 2 and saved[1] == original
    mock_k8s_service.restore_cronjob.assert_called_once_with("put-pipeline", OLD_SPEC)
    mock_external_services["delete_thing"].assert_not_awaited()


def test_put_db_failure_restores_cronjob_and_thing(client, db_session, existing, mock_k8s_service, mock_external_services, mocker):
    stored = _stored_thing(_original_td())
    original = json.loads(json.dumps(stored))
    _set_stored(mock_external_services, stored)
    mocker.patch.object(db_session, "commit", side_effect=SQLAlchemyError("db down"))
    assert _put(client, _new_td()).status_code == 500
    mock_k8s_service.restore_cronjob.assert_called_once_with("put-pipeline", OLD_SPEC)
    assert mock_external_services["save_thing"].await_args.args[0] == original
    db_session.expire_all()
    assert db_session.query(Pipeline).one().ml_model == "m1"


def test_put_db_failure_deletes_a_thing_that_did_not_exist(client, existing, mock_k8s_service, mock_external_services, mocker, db_session):
    mocker.patch.object(db_session, "commit", side_effect=SQLAlchemyError("db down"))
    assert _put(client, _new_td()).status_code == 500
    mock_k8s_service.restore_cronjob.assert_called_once_with("put-pipeline", OLD_SPEC)
    mock_external_services["delete_thing"].assert_awaited_once_with(THING_ID)


def test_put_compensation_failures_do_not_mask_the_error(client, existing, mock_k8s_service, mock_external_services):
    mock_external_services["save_thing"].side_effect = WotError("boom")
    mock_external_services["delete_thing"].side_effect = WotError("also down")
    mock_k8s_service.restore_cronjob.side_effect = RuntimeError("k8s down")
    r = _put(client, _new_td())
    assert r.status_code == 502 and "boom" in r.json()["detail"]
    mock_external_services["delete_thing"].assert_awaited_once()


def test_put_works_with_an_encoded_id(client, existing):
    from urllib.parse import quote
    assert client.put(f"{BASE}/{quote(THING_ID, safe='')}", json=_original_td()).status_code == 200


def test_merge_thing_overwrites_generated_keys_only():
    stored = {"id": "a", "title": "old", "links": [1], "properties": {"x": {"const": 1, "observable": False}, "mine": {"const": 2}}}
    before = json.loads(json.dumps(stored))
    merged = merge_thing(stored, {"title": "new", "properties": {"x": {"const": 5}, "y": {"const": 6}}})
    assert stored == before
    assert merged == {"id": "a", "title": "new", "links": [1], "properties": {
        "x": {"const": 5, "observable": False}, "mine": {"const": 2}, "y": {"const": 6}}}


# --- K8sService with a fake BatchV1Api -----------------------------------------------------------

def _service():
    service = K8sService.__new__(K8sService)  # no Kubernetes configuration needed
    service.batch_v1, service.namespace = MagicMock(), "test"
    return service


def _current_cronjob():
    return k8s_client.V1CronJob(
        metadata=k8s_client.V1ObjectMeta(
            name="p", resource_version="42", labels={"l": "v"}, annotations={"a": "b"}),
        spec=k8s_client.V1CronJobSpec(schedule="0 0 * * *", suspend=True, job_template=k8s_client.V1JobTemplateSpec()),
    )


def test_replace_cronjob_sends_resource_version_and_returns_previous_spec():
    service = _service()
    current = _current_cronjob()
    service.batch_v1.read_namespaced_cron_job.return_value = current
    previous = service.replace_cronjob("p", "*/5 * * * *", "img:2", {"A": "1"}, suspend=False)
    assert previous is current.spec
    service.batch_v1.read_namespaced_cron_job.assert_called_once_with(name="p", namespace="test")
    kwargs = service.batch_v1.replace_namespaced_cron_job.call_args.kwargs
    assert kwargs["name"] == "p" and kwargs["namespace"] == "test"
    body = kwargs["body"]
    assert body.metadata.resource_version == "42" and body.metadata.labels == {"l": "v"}
    assert body.spec.schedule == "*/5 * * * *" and body.spec.suspend is False
    assert body.spec.concurrency_policy == "Forbid"
    container = body.spec.job_template.spec.template.spec.containers[0]
    assert container.image == "img:2" and [(e.name, e.value) for e in container.env] == [("A", "1")]
    service.batch_v1.create_namespaced_cron_job.assert_not_called()
    service.batch_v1.delete_namespaced_job.assert_not_called()  # running Jobs are not touched


def test_create_and_replace_build_the_same_spec():
    service = _service()
    service.batch_v1.read_namespaced_cron_job.return_value = _current_cronjob()
    service.create_cronjob("p", "0 1 * * *", "img", {"A": "1"}, suspend=True)
    service.replace_cronjob("p", "0 1 * * *", "img", {"A": "1"}, suspend=True)
    created = service.batch_v1.create_namespaced_cron_job.call_args.kwargs["body"].spec
    replaced = service.batch_v1.replace_namespaced_cron_job.call_args.kwargs["body"].spec
    assert created == replaced


def test_restore_cronjob_puts_the_previous_spec_back():
    service = _service()
    current = _current_cronjob()
    service.batch_v1.read_namespaced_cron_job.return_value = current
    previous = service.replace_cronjob("p", "*/5 * * * *", "img", {})
    service.batch_v1.read_namespaced_cron_job.return_value = _current_cronjob()
    service.restore_cronjob("p", previous)
    assert service.batch_v1.replace_namespaced_cron_job.call_args.kwargs["body"].spec is previous


def test_replace_cronjob_missing_raises_404_without_replacing():
    service = _service()
    service.batch_v1.read_namespaced_cron_job.side_effect = ApiException(status=404)
    with pytest.raises(ApiException) as error:
        service.replace_cronjob("p", "0 * * * *", "img", {})
    assert error.value.status == 404
    service.batch_v1.replace_namespaced_cron_job.assert_not_called()


def test_merge_keeps_types_and_context_added_by_people():
    from src.services.pipeline_thing import merge_thing

    generated = {"@type": "InferencePipeline", "@context": "https://www.w3.org/2022/wot/td/v1.1"}
    stored = {"@type": ["InferencePipeline", "ex:Mine"], "@context": "https://example.org/mine"}
    merged = merge_thing(stored, generated)
    assert merged["@type"] == ["InferencePipeline", "ex:Mine"]
    assert merged["@context"] == ["https://example.org/mine", "https://www.w3.org/2022/wot/td/v1.1"]
    assert stored["@context"] == "https://example.org/mine"
    assert merge_thing({}, generated) == {key: [value] for key, value in generated.items()}
