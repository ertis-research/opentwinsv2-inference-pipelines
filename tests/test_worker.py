"""Tests of worker/main.py. Things, Bentloy and Kafka are replaced by fakes: nothing leaves the process."""
import asyncio
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock

import pytest
from kafka.errors import KafkaTimeoutError

import worker.main as worker
from src.services.bentloy_service import BentloyError

BROKERS = "broker-one.private:9092,broker-two.private:9092"
THINGS_URL = "http://things.private"
BENTLOY_URL = "http://bentloy.private"
REPO_ROOT = Path(__file__).resolve().parent.parent

EVENTS = [
    {"topic": "alerts", "event_type": "io.test.anomaly"},
    {"topic": "history", "event_type": "io.test.history"},
]
MAPPINGS = {"urn:thing:1": [{"property": "temperature", "mapping_key": "t1"}]}
GOOD_PREDICTION = [{"anomaly_predictions": 1, "score_predictions": 0.5, "ignored": "x"}]


def make_env(**overrides: Optional[str]) -> Dict[str, str]:
    env = {
        "SOURCE_THINGS": json.dumps(MAPPINGS),
        "STATIC_INPUTS": json.dumps({"mode": "1", "enabled": True, "count": 1, "ratio": 1.5}),
        "ML_MODEL": "model-1",
        "TARGET_EVENTS": json.dumps(EVENTS),
        "KAFKA_BROKERS": BROKERS,
        "THINGS_SERVICE_URL": THINGS_URL,
        "BENTLOY_SERVICE_URL": BENTLOY_URL,
    }
    for name, value in overrides.items():
        if value is None:
            env.pop(name, None)
        else:
            env[name] = value
    return env


class FakeFuture:
    def __init__(self, error: Optional[Exception] = None):
        self.error = error
        self.timeouts: List[float] = []

    def get(self, timeout: Optional[float] = None) -> None:
        self.timeouts.append(timeout)
        if self.error is not None:
            raise self.error


class FakeProducer:
    """Records what was sent. `errors` maps a topic to the error of its future; `send_errors` to a send() error."""
    instances: List["FakeProducer"] = []
    errors: Dict[str, Exception] = {}
    send_errors: Dict[str, Exception] = {}
    create_error: Optional[Exception] = None

    def __init__(self, **kwargs: Any):
        if FakeProducer.create_error is not None:
            raise FakeProducer.create_error
        self.kwargs = kwargs
        self.sent: List[Dict[str, Any]] = []
        self.futures: List[FakeFuture] = []
        self.closed = False
        FakeProducer.instances.append(self)

    def send(self, topic: str, value: bytes, headers: list) -> FakeFuture:
        if topic in FakeProducer.send_errors:
            raise FakeProducer.send_errors[topic]
        self.sent.append({"topic": topic, "value": value, "headers": headers})
        future = FakeFuture(FakeProducer.errors.get(topic))
        self.futures.append(future)
        return future

    def close(self, timeout: Optional[float] = None) -> None:
        self.closed = True


class Env:
    """The faked services and the helper that runs the worker."""

    def __init__(self) -> None:
        self.state: Optional[Dict[str, Any]] = {"temperature": {"value": 21.5}}
        self.things_created: List[str] = []
        self.things_calls: List[str] = []
        self.bentloy_created: List[str] = []
        self.infere = AsyncMock(return_value=GOOD_PREDICTION)

    def run(self, env: Dict[str, str]) -> int:
        return asyncio.run(worker.main(env))

    @property
    def producer(self) -> FakeProducer:
        assert len(FakeProducer.instances) == 1
        return FakeProducer.instances[0]

    def messages(self) -> List[Dict[str, Any]]:
        return [json.loads(sent["value"]) for sent in self.producer.sent]


@pytest.fixture
def fakes(monkeypatch, caplog):
    FakeProducer.instances = []
    FakeProducer.errors = {}
    FakeProducer.send_errors = {}
    FakeProducer.create_error = None
    env = Env()

    class FakeWot:
        def __init__(self, url: str):
            env.things_created.append(url)

        async def get_thing_state(self, thing_id: str):
            env.things_calls.append(thing_id)
            return env.state

    class FakeBentloy:
        def __init__(self, url: str):
            env.bentloy_created.append(url)

        async def infere_with_model(self, model_name: str, input: Dict[str, Any]):
            return await env.infere(model_name=model_name, input=input)

    monkeypatch.setattr(worker, "WotService", FakeWot)
    monkeypatch.setattr(worker, "BentloyService", FakeBentloy)
    monkeypatch.setattr(worker, "KafkaProducer", FakeProducer)
    caplog.set_level(logging.INFO)
    return env


# --- importing -----------------------------------------------------------------------------

def test_importing_the_worker_needs_no_environment_and_runs_nothing():
    clean = {k: v for k, v in os.environ.items() if k not in make_env()}
    clean["PYTHONPATH"] = str(REPO_ROOT)
    result = subprocess.run(
        [sys.executable, "-c", "import worker.main"],
        cwd=REPO_ROOT, env=clean, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


# --- success ---------------------------------------------------------------------------------

def test_success_publishes_one_cloudevent_per_target_event(fakes, caplog):
    assert fakes.run(make_env()) == 0

    assert [s["topic"] for s in fakes.producer.sent] == ["alerts", "history"]
    first, second = fakes.messages()
    assert first["type"] == "io.test.anomaly"
    assert second["type"] == "io.test.history"
    assert first["id"] != second["id"]
    for message in (first, second):
        assert message["specversion"] == "1.0"
        assert message["source"] == "urn:model:model-1"
        assert message["datacontenttype"] == "application/json"
        assert message["time"].endswith("Z")
        assert message["data"] == {
            "outputs": {"anomaly": 1, "score": 0.5},
            "inputs": {"t1": 21.5, "mode": "1", "enabled": True, "count": 1, "ratio": 1.5},
        }
    # Structured mode: the content type header says the body is a CloudEvent
    headers = dict(fakes.producer.sent[0]["headers"])
    assert headers["content-type"] == b"application/cloudevents+json"
    assert fakes.producer.closed
    assert "Worker finished successfully." in caplog.text


def test_producer_is_created_with_the_brokers_and_waits_for_every_future(fakes):
    assert fakes.run(make_env()) == 0
    assert fakes.producer.kwargs["bootstrap_servers"] == ["broker-one.private:9092", "broker-two.private:9092"]
    assert fakes.producer.kwargs["acks"] == 1
    assert [f.timeouts for f in fakes.producer.futures] == [[worker.KAFKA_SEND_TIMEOUT_SECONDS]] * 2


def test_static_input_types_are_kept_exactly(fakes):
    assert fakes.run(make_env()) == 0
    sent = fakes.infere.await_args.kwargs["input"]
    assert sent == {"t1": 21.5, "mode": "1", "enabled": True, "count": 1, "ratio": 1.5}
    assert type(sent["mode"]) is str
    assert type(sent["enabled"]) is bool
    assert type(sent["count"]) is int
    assert type(sent["ratio"]) is float
    message = fakes.messages()[0]["data"]["inputs"]
    assert type(message["mode"]) is str and type(message["enabled"]) is bool and type(message["count"]) is int


def test_cronjob_made_before_static_inputs_still_works(fakes):
    assert fakes.run(make_env(STATIC_INPUTS=None)) == 0
    assert fakes.infere.await_args.kwargs["input"] == {"t1": 21.5}
    assert fakes.messages()[0]["data"]["inputs"] == {"t1": 21.5}


def test_static_inputs_only_never_calls_things(fakes):
    env = make_env(SOURCE_THINGS="{}", THINGS_SERVICE_URL=None)
    assert fakes.run(env) == 0
    assert fakes.things_created == [] and fakes.things_calls == []
    assert fakes.infere.await_args.kwargs["input"] == {"mode": "1", "enabled": True, "count": 1, "ratio": 1.5}


def test_things_without_properties_are_not_called(fakes):
    assert fakes.run(make_env(SOURCE_THINGS=json.dumps({"urn:thing:1": []}))) == 0
    assert fakes.things_calls == []


def test_no_inputs_calls_bentloy_with_an_empty_object(fakes):
    env = make_env(SOURCE_THINGS="{}", STATIC_INPUTS="{}")
    assert fakes.run(env) == 0
    assert fakes.infere.await_args.kwargs == {"model_name": "model-1", "input": {}}
    assert fakes.messages()[0]["data"]["inputs"] == {}


def test_zero_target_events_runs_inference_without_opening_kafka(fakes, caplog):
    env = make_env(TARGET_EVENTS="[]", KAFKA_BROKERS=None)
    assert fakes.run(env) == 0
    fakes.infere.assert_awaited_once()
    assert FakeProducer.instances == []
    assert "Worker finished successfully." in caplog.text


def test_zero_target_events_still_fails_when_inference_fails(fakes):
    fakes.infere.side_effect = BentloyError("down")
    assert fakes.run(make_env(TARGET_EVENTS="[]", KAFKA_BROKERS=None)) == 1


def test_missing_thing_values_are_sent_as_none_and_logged(fakes, caplog):
    fakes.state = {"other": {"value": 1}}
    assert fakes.run(make_env()) == 0
    assert fakes.infere.await_args.kwargs["input"]["t1"] is None
    assert fakes.messages()[0]["data"]["inputs"]["t1"] is None
    assert "Property temperature of urn:thing:1 has no value" in caplog.text


def test_unreadable_thing_state_sends_missing_values_and_logs(fakes, caplog):
    fakes.state = None
    assert fakes.run(make_env()) == 0
    assert fakes.infere.await_args.kwargs["input"]["t1"] is None
    assert "could not be read" in caplog.text


def test_logs_show_no_broker_or_service_address_and_no_state(fakes, caplog):
    fakes.state = {"temperature": {"value": 21.5}, "secret_field": {"value": "do-not-log"}}
    FakeProducer.errors = {"alerts": KafkaTimeoutError("Failed to update metadata for broker-one.private")}
    assert fakes.run(make_env()) == 1
    for private in ("private", "9092", "do-not-log"):
        assert private not in caplog.text


# --- Bentloy failures ------------------------------------------------------------------------

def test_bentloy_error_exits_1_and_publishes_nothing(fakes, caplog):
    fakes.infere.side_effect = BentloyError("Could not get a prediction from model-1: ReadTimeout")
    assert fakes.run(make_env()) == 1
    assert FakeProducer.instances == []
    assert "ReadTimeout" in caplog.text
    assert "Worker finished successfully." not in caplog.text


@pytest.mark.parametrize("prediction", [
    [],
    {},
    [{}],
    [{"anomaly": 1}],
    {"predictions": []},
    [1],
    "text",
    None,
    42,
    [{"_predictions": 1}],
])
def test_unusable_predictions_exit_1_and_publish_nothing(fakes, caplog, prediction):
    fakes.infere.return_value = prediction
    assert fakes.run(make_env()) == 1
    assert FakeProducer.instances == []
    assert "Worker finished successfully." not in caplog.text
    assert "Traceback" not in caplog.text


@pytest.mark.parametrize("prediction", [
    GOOD_PREDICTION,
    GOOD_PREDICTION[0],
    {"predictions": GOOD_PREDICTION},
])
def test_prediction_shapes_that_are_accepted(fakes, prediction):
    fakes.infere.return_value = prediction
    assert fakes.run(make_env()) == 0
    assert fakes.messages()[0]["data"]["outputs"] == {"anomaly": 1, "score": 0.5}


def test_only_the_suffix_is_stripped_from_output_names():
    outputs = worker.extract_outputs([{"a_predictions_x_predictions": 1, "b_predictions": 2, "c": 3}])
    assert outputs == {"a_predictions_x": 1, "b": 2}


def test_only_the_first_prediction_is_used_and_a_warning_is_logged(caplog):
    caplog.set_level(logging.WARNING)
    assert worker.extract_outputs([{"a_predictions": 1}, {"a_predictions": 2}]) == {"a": 1}
    assert "only the first" in caplog.text


# --- Kafka failures --------------------------------------------------------------------------

def test_partial_kafka_failure_tries_every_topic_and_exits_1(fakes, caplog):
    FakeProducer.errors = {"alerts": KafkaTimeoutError("timeout")}
    assert fakes.run(make_env()) == 1
    assert [s["topic"] for s in fakes.producer.sent] == ["alerts", "history"]
    assert all(f.timeouts for f in fakes.producer.futures)  # both confirmations were awaited
    assert fakes.producer.closed
    assert "topic [alerts]" in caplog.text and "KafkaTimeoutError" in caplog.text
    assert "Worker finished successfully." not in caplog.text


def test_send_error_on_one_topic_does_not_stop_the_others(fakes, caplog):
    FakeProducer.send_errors = {"alerts": RuntimeError("buffer full")}
    assert fakes.run(make_env()) == 1
    assert [s["topic"] for s in fakes.producer.sent] == ["history"]
    assert fakes.producer.closed
    assert "topic [alerts]" in caplog.text


def test_all_topics_failing_exits_1(fakes):
    FakeProducer.errors = {e["topic"]: KafkaTimeoutError("timeout") for e in EVENTS}
    assert fakes.run(make_env()) == 1
    assert fakes.producer.closed


def test_producer_creation_failure_exits_1(fakes, caplog):
    FakeProducer.create_error = RuntimeError("no brokers")
    assert fakes.run(make_env()) == 1
    assert "Could not connect to Kafka" in caplog.text
    assert "Worker finished successfully." not in caplog.text


def test_close_failure_is_logged_but_does_not_fail_a_confirmed_run(fakes, caplog, monkeypatch):
    def broken_close(self, timeout=None):
        raise RuntimeError("close failed")
    monkeypatch.setattr(FakeProducer, "close", broken_close)
    assert fakes.run(make_env()) == 0
    assert "Could not close the Kafka producer" in caplog.text


# --- configuration errors --------------------------------------------------------------------

def test_missing_brokers_exit_1_before_calling_anything(fakes):
    assert fakes.run(make_env(KAFKA_BROKERS=None)) == 1
    assert fakes.run(make_env(KAFKA_BROKERS=" , ")) == 1
    assert fakes.infere.await_count == 0 and fakes.things_calls == []


@pytest.mark.parametrize("name", ["SOURCE_THINGS", "STATIC_INPUTS", "TARGET_EVENTS"])
def test_invalid_json_exits_1(fakes, caplog, name):
    assert fakes.run(make_env(**{name: "{not json"})) == 1
    assert name in caplog.text
    assert fakes.infere.await_count == 0


@pytest.mark.parametrize("overrides", [
    {"SOURCE_THINGS": "[]"},
    {"STATIC_INPUTS": "[]"},
    {"TARGET_EVENTS": "{}"},
    {"SOURCE_THINGS": json.dumps({"urn:thing:1": [{"property": "p"}]})},
    {"SOURCE_THINGS": json.dumps({"urn:thing:1": "p"})},
    {"TARGET_EVENTS": json.dumps([{"topic": "only-topic"}])},
    {"STATIC_INPUTS": json.dumps({"t1": 1})},  # same name as the mapping_key of a Thing
    {"BENTLOY_SERVICE_URL": None},
    {"THINGS_SERVICE_URL": None},
])
def test_invalid_configuration_exits_1(fakes, overrides):
    assert fakes.run(make_env(**overrides)) == 1
    assert fakes.infere.await_count == 0
    assert FakeProducer.instances == []


def test_load_config_defaults_match_the_old_cronjobs():
    config = worker.load_config({"BENTLOY_SERVICE_URL": BENTLOY_URL})
    assert config.source_things == {} and config.static_inputs == {} and config.target_events == []
