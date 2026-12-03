import asyncio

import httpx
import pytest

from src.services.bentloy_service import BentloyError, BentloyService


def _response(status, json_body=None):
    return httpx.Response(status, json=json_body, request=httpx.Request("POST", "http://b/list_models"))


def _model(name):
    return {
        "service_name": f"bentloy-model-{name}",
        "inferred_model_name": name,
        "predict_endpoint": f"http://bentloy-model-{name}:3000/predict",
    }


def _page(models, has_next=False, discovery=None):
    return {
        "discovered_models": models,
        "discovery": discovery or {"source": "k8s", "status": "ok", "error": None},
        "pagination": {"discovered_models": {"has_next": has_next}},
    }


def _get(mocker, *responses):
    post = mocker.patch("httpx.AsyncClient.post", side_effect=list(responses))
    return post


def _run(name="m1"):
    return asyncio.run(BentloyService("http://b").get_model(name))


def test_first_request_params(mocker):
    post = _get(mocker, _response(200, _page([_model("m1")])))
    assert _run("m1")["inferred_model_name"] == "m1"
    sent = post.call_args.kwargs["json"]
    assert sent == {"page": 1, "page_size": 100, "query": "m1"}


def test_exact_match_among_substring_matches(mocker):
    _get(mocker, _response(200, _page([_model("churn_v2_eu"), _model("churn_v2")])))
    assert _run("churn_v2")["inferred_model_name"] == "churn_v2"


def test_no_exact_match_returns_none(mocker):
    _get(mocker, _response(200, _page([_model("churn_v2_eu")])))
    assert _run("churn_v2") is None


def test_walks_pages(mocker):
    post = _get(
        mocker,
        _response(200, _page([_model("m1_eu")], has_next=True)),
        _response(200, _page([_model("m1")], has_next=False)),
    )
    assert _run("m1")["inferred_model_name"] == "m1"
    assert post.call_count == 2
    assert [c.kwargs["json"]["page"] for c in post.call_args_list] == [1, 2]


def test_stops_when_no_next_page(mocker):
    post = _get(mocker, _response(200, _page([_model("other")], has_next=False)))
    assert _run("m1") is None
    assert post.call_count == 1


def test_discovery_error_raises(mocker):
    _get(mocker, _response(200, _page([], discovery={"source": "k8s", "status": "error", "error": "k8s down"})))
    with pytest.raises(BentloyError, match="Bentloy model discovery failed: k8s down"):
        _run("m1")


def test_get_model_400_raises_bentloy_error(mocker):
    _get(mocker, _response(400, {"error": "Bad Request", "detail": "page must be >= 1"}))
    with pytest.raises(BentloyError, match="page must be >= 1"):
        _run("m1")


def test_infere_payload_uses_inferred_name_and_predict_endpoint(mocker):
    model = _model("m1")

    def fake_post(url, json=None, **kwargs):
        if url.endswith("/list_models"):
            return _response(200, _page([model]))
        return _response(200, {"predictions": [1]})

    post = mocker.patch("httpx.AsyncClient.post", side_effect=fake_post)
    result = asyncio.run(BentloyService("http://b").infere_with_model("m1", {"x": 1}))
    assert result == [1]
    predict = [c for c in post.call_args_list if c.args[0].endswith("/predict")][0]
    assert predict.kwargs["json"] == {
        "model_name": "m1",
        "model_url": model["predict_endpoint"],
        "data": {"x": 1},
    }


# --- failures are never "not found" ---------------------------------------------------------

def _bad_json():
    return httpx.Response(200, content=b"not json", request=httpx.Request("POST", "http://b/list_models"))


@pytest.mark.parametrize("failure", [
    httpx.ConnectError("down http://private-address:1234"),
    httpx.ReadTimeout("slow"),
    httpx.RemoteProtocolError("broken"),
])
def test_get_model_network_failure_raises_without_leaking_the_address(mocker, failure):
    _get(mocker, failure)
    with pytest.raises(BentloyError) as error:
        _run("m1")
    assert type(failure).__name__ in str(error.value)
    assert "private-address" not in str(error.value)


@pytest.mark.parametrize("status", [401, 404, 500, 503])
def test_get_model_non_2xx_raises(mocker, status):
    _get(mocker, _response(status, {"detail": "x"}))
    with pytest.raises(BentloyError, match=str(status)):
        _run("m1")


def test_get_model_invalid_json_raises(mocker):
    _get(mocker, _bad_json())
    with pytest.raises(BentloyError, match="invalid JSON"):
        _run("m1")


@pytest.mark.parametrize("body", [
    [],
    "text",
    {},
    {"discovered_models": None},
    {"discovered_models": ["not-a-dict"]},
    {"discovered_models": [], "discovery": "ok"},
    {"discovered_models": [], "pagination": "x"},
    {"discovered_models": [], "pagination": {"discovered_models": "x"}},
])
def test_get_model_unexpected_shape_raises(mocker, body):
    _get(mocker, _response(200, body))
    with pytest.raises(BentloyError, match="unexpected response"):
        _run("m1")


def test_get_model_failure_on_a_later_page_raises(mocker):
    _get(mocker, _response(200, _page([_model("m1_eu")], has_next=True)), _response(500))
    with pytest.raises(BentloyError):
        _run("m1")


def test_get_model_raises_when_pages_run_out_with_more_to_come(mocker):
    from src.services import bentloy_service
    post = mocker.patch(
        "httpx.AsyncClient.post",
        side_effect=lambda *a, **k: _response(200, _page([_model("m1_eu")], has_next=True)),
    )
    with pytest.raises(BentloyError, match="more than"):
        _run("m1")
    assert post.call_count == bentloy_service.MAX_PAGES


def test_get_model_finds_the_model_on_the_last_allowed_page(mocker):
    from src.services import bentloy_service
    responses = [_response(200, _page([_model("m1_eu")], has_next=True))] * (bentloy_service.MAX_PAGES - 1)
    _get(mocker, *responses, _response(200, _page([_model("m1")], has_next=True)))
    assert _run("m1")["inferred_model_name"] == "m1"


def _record_timeouts(monkeypatch):
    from src.services import bentloy_service
    seen = []
    real = httpx.AsyncClient

    def factory(**kwargs):
        seen.append(kwargs.get("timeout"))
        return real(**kwargs)

    monkeypatch.setattr(bentloy_service.httpx, "AsyncClient", factory)
    return seen


def test_explicit_timeouts_for_listing_and_predicting(mocker, monkeypatch):
    def fake_post(url, json=None, **kwargs):
        if url.endswith("/list_models"):
            return _response(200, _page([_model("m1")]))
        return _response(200, {"predictions": [1]})

    mocker.patch("httpx.AsyncClient.post", side_effect=fake_post)  # patched before the class is wrapped
    seen = _record_timeouts(monkeypatch)
    asyncio.run(BentloyService("http://b").infere_with_model("m1", {}))
    assert [t.read for t in seen] == [30.0, 60.0]


# --- infere_with_model ----------------------------------------------------------------------

def _infere(mocker, predict_response, models=None):
    def fake_post(url, json=None, **kwargs):
        if url.endswith("/list_models"):
            return _response(200, _page([_model("m1")] if models is None else models))
        if isinstance(predict_response, Exception):
            raise predict_response
        return predict_response

    mocker.patch("httpx.AsyncClient.post", side_effect=fake_post)
    return asyncio.run(BentloyService("http://b").infere_with_model("m1", {"x": 1}))


def test_infere_missing_model_raises_bentloy_error_not_key_error(mocker):
    with pytest.raises(BentloyError, match="m1 was not found"):
        _infere(mocker, _response(200, {}), models=[_model("m1_eu")])


def test_infere_lets_a_discovery_failure_propagate(mocker):
    _get(mocker, httpx.ConnectError("down"))
    with pytest.raises(BentloyError, match="list the models"):
        asyncio.run(BentloyService("http://b").infere_with_model("m1", {}))


@pytest.mark.parametrize("failure", [
    httpx.ReadTimeout("slow"),
    httpx.ConnectError("down"),
    _response(500, {"detail": "boom"}),
    _response(400, {"detail": "bad data"}),
    httpx.Response(200, content=b"not json", request=httpx.Request("POST", "http://b/predict")),
    _response(200, "just text"),
    _response(200, 7),
])
def test_infere_predict_failure_raises_instead_of_returning_empty(mocker, failure):
    with pytest.raises(BentloyError, match="prediction"):
        _infere(mocker, failure)


def test_infere_returns_the_predictions_or_the_whole_body(mocker):
    assert _infere(mocker, _response(200, {"predictions": [{"a_predictions": 1}]})) == [{"a_predictions": 1}]
    assert _infere(mocker, _response(200, {"a_predictions": 1})) == {"a_predictions": 1}
    assert _infere(mocker, _response(200, [{"a_predictions": 1}])) == [{"a_predictions": 1}]


def test_bentloy_400_detail_hides_addresses(mocker):
    _get(mocker, httpx.Response(
        400,
        json={"detail": "unknown route http://bentloy.private:3000/list_models on bentloy.private:3000, bad page"},
        request=httpx.Request("POST", "http://bentloy.private:3000/list_models"),
    ))
    with pytest.raises(BentloyError) as error:
        _run("m1")
    assert "bentloy.private" not in str(error.value)
    assert "bad page" in str(error.value)
