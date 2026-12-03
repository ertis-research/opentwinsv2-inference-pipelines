"""One complete inference run: read the inputs, ask Bentloy for a prediction, publish it to Kafka, exit.

Exit code 0 means the run succeeded. Exit code 1 means it failed and Kubernetes may retry the Job.
Importing this module does nothing: the configuration is read from the environment by main().
"""
import asyncio
import json
import logging
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple

from cloudevents.v1.conversion import to_structured
from cloudevents.v1.http import from_dict
from kafka import KafkaProducer

from src.services.bentloy_service import BentloyError, BentloyService
from src.services.wot_service import WotService

logger = logging.getLogger(__name__)

PREDICTIONS_SUFFIX = "_predictions"
KAFKA_SEND_TIMEOUT_SECONDS = 60  # per message: wait for the broker to confirm it
KAFKA_CLOSE_TIMEOUT_SECONDS = 30


class WorkerConfigError(Exception):
    """The environment variables of the worker are missing or invalid."""


class PredictionError(Exception):
    """Bentloy answered, but the answer holds no usable prediction."""


@dataclass(frozen=True)
class WorkerConfig:
    source_things: Dict[str, List[Dict[str, str]]]  # Thing id -> [{"property", "mapping_key"}]
    static_inputs: Dict[str, Any]  # model input name -> value, sent as written
    ml_model: str
    target_events: List[Dict[str, str]]  # [{"topic", "event_type"}]
    kafka_brokers: List[str]
    things_service_url: str
    bentloy_service_url: str


def _load_json(env: Mapping[str, str], name: str, default: str, expected_type: type) -> Any:
    raw = env.get(name, default)
    try:
        value = json.loads(raw)
    except ValueError as e:
        raise WorkerConfigError(f"{name} is not valid JSON") from e
    if not isinstance(value, expected_type):
        raise WorkerConfigError(f"{name} must be a JSON {'object' if expected_type is dict else 'array'}")
    return value


def _check_source_things(source_things: Dict[str, Any]) -> None:
    for thing_id, mappings in source_things.items():
        if not isinstance(mappings, list) or not all(
            isinstance(m, dict) and isinstance(m.get("property"), str) and isinstance(m.get("mapping_key"), str)
            for m in mappings
        ):
            raise WorkerConfigError(f"SOURCE_THINGS: the mappings of {thing_id} need 'property' and 'mapping_key'")


def _check_target_events(target_events: List[Any]) -> None:
    for event in target_events:
        if not (
            isinstance(event, dict)
            and isinstance(event.get("topic"), str)
            and isinstance(event.get("event_type"), str)
        ):
            raise WorkerConfigError("TARGET_EVENTS: every event needs 'topic' and 'event_type'")


def load_config(env: Mapping[str, str]) -> WorkerConfig:
    """Read and check the configuration. Raises WorkerConfigError when it cannot be used.

    CronJobs made before static inputs existed have no STATIC_INPUTS: that means none.
    """
    source_things = _load_json(env, "SOURCE_THINGS", "{}", dict)
    static_inputs = _load_json(env, "STATIC_INPUTS", "{}", dict)
    target_events = _load_json(env, "TARGET_EVENTS", "[]", list)
    _check_source_things(source_things)
    _check_target_events(target_events)

    mapping_keys = {m["mapping_key"] for mappings in source_things.values() for m in mappings}
    repeated = sorted(mapping_keys & static_inputs.keys())
    if repeated:
        raise WorkerConfigError(f"STATIC_INPUTS repeats the mapping_key of a Thing: {', '.join(repeated)}")

    # Without target events nothing is published, so no brokers are needed.
    kafka_brokers = [b.strip() for b in env.get("KAFKA_BROKERS", "").split(",") if b.strip()]
    if target_events and not kafka_brokers:
        raise WorkerConfigError("KAFKA_BROKERS is not set")

    things_service_url = env.get("THINGS_SERVICE_URL", "")
    if any(mappings for mappings in source_things.values()) and not things_service_url:
        raise WorkerConfigError("THINGS_SERVICE_URL is not set")
    bentloy_service_url = env.get("BENTLOY_SERVICE_URL", "")
    if not bentloy_service_url:
        raise WorkerConfigError("BENTLOY_SERVICE_URL is not set")

    return WorkerConfig(
        source_things=source_things,
        static_inputs=static_inputs,
        ml_model=env.get("ML_MODEL", "default-model"),
        target_events=target_events,
        kafka_brokers=kafka_brokers,
        things_service_url=things_service_url,
        bentloy_service_url=bentloy_service_url,
    )


async def get_thing_state(wot_service: WotService, thing_id: str, properties: List[str]) -> Dict[str, Any]:
    """
    Fetches the wanted properties from the current state of the thing.

    Values are passed on as the Thing reports them (numbers, booleans, text, dates...): the model
    preprocessing converts each one according to its input feature type. A property that cannot be
    read is sent as a missing value (None), which the model fills in, instead of a made-up number.
    """
    try:
        state = await wot_service.get_thing_state(thing_id)
    except Exception as e:  # the Things service must not stop the run: missing values are sent instead
        logger.error("Error while retrieving the state of %s: %s", thing_id, type(e).__name__)
        state = None
    if state is None:
        logger.warning("The state of %s could not be read: its properties are sent as missing values", thing_id)
        return {prop: None for prop in properties}

    results = {}
    for prop in properties:
        prop_data = state.get(prop)
        if not isinstance(prop_data, dict) or prop_data.get("value") is None:
            logger.warning("Property %s of %s has no value: it is sent as a missing value", prop, thing_id)
            results[prop] = None
        else:
            results[prop] = prop_data["value"]
    return results


async def collect_inputs(config: WorkerConfig) -> Dict[str, Any]:
    """Model inputs: the Thing values by mapping_key, then the static inputs as they were written."""
    inputs_used: Dict[str, Any] = {}
    # Created only when there is something to read: a pipeline with static inputs only never calls Things.
    wot_service: Optional[WotService] = None
    for thing_id, mappings in config.source_things.items():
        if not mappings:
            continue
        if wot_service is None:
            wot_service = WotService(config.things_service_url)
        states = await get_thing_state(wot_service, thing_id, [m["property"] for m in mappings])
        for m in mappings:
            inputs_used[m["mapping_key"]] = states.get(m["property"])
    inputs_used.update(config.static_inputs)
    return inputs_used


def extract_outputs(prediction_response: Any) -> Dict[str, Any]:
    """Outputs of the first prediction: its keys ending in "_predictions", without that suffix.

    Raises PredictionError when the response is empty, malformed or has no such key.
    """
    if isinstance(prediction_response, dict) and "predictions" in prediction_response:
        prediction_response = prediction_response["predictions"]
    if isinstance(prediction_response, list):
        if not prediction_response:
            raise PredictionError("Bentloy returned no predictions")
        if len(prediction_response) > 1:
            logger.warning("Bentloy returned %d predictions: only the first one is used", len(prediction_response))
        prediction_response = prediction_response[0]
    if not isinstance(prediction_response, dict):
        raise PredictionError("Bentloy returned a prediction that is not an object")

    # Only the end of the key is removed: "a_predictions_x_predictions" becomes "a_predictions_x".
    outputs = {
        key[: -len(PREDICTIONS_SUFFIX)]: value
        for key, value in prediction_response.items()
        if key.endswith(PREDICTIONS_SUFFIX)
    }
    if not outputs:
        raise PredictionError(f"The prediction has no key ending in '{PREDICTIONS_SUFFIX}'")
    if "" in outputs:
        raise PredictionError(f"The prediction has a key that is only '{PREDICTIONS_SUFFIX}'")
    return outputs


async def run_inference(bentloy_service: BentloyService, inputs_used: Dict[str, Any], model_id: str) -> Dict[str, Any]:
    """Ask Bentloy for a prediction. Raises BentloyError or PredictionError when there is no usable one."""
    logger.info("Running inference with model %s and %d inputs", model_id, len(inputs_used))
    prediction_response = await bentloy_service.infere_with_model(model_name=model_id, input=inputs_used)
    return extract_outputs(prediction_response)


def build_event(
    ml_model: str, event_type: str, outputs: Dict[str, Any], inputs_used: Dict[str, Any]
) -> Tuple[List[Tuple[str, bytes]], bytes]:
    """CloudEvents v1.0, structured mode: the Kafka headers and the message body."""
    event_dict = {
        "type": event_type,
        "source": f"urn:model:{ml_model}",
        "datacontenttype": "application/json",
        "time": datetime.now(timezone.utc).replace(tzinfo=None).isoformat() + "Z",
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "data": {"outputs": outputs, "inputs": inputs_used},
    }
    headers, body = to_structured(from_dict(event_dict))
    # Convert CloudEvents headers (dict) to Kafka headers (list of tuples with bytes)
    kafka_headers = [(k, v.encode("utf-8") if isinstance(v, str) else v) for k, v in headers.items()]
    return kafka_headers, body


def publish_events(config: WorkerConfig, outputs: Dict[str, Any], inputs_used: Dict[str, Any]) -> bool:
    """Publish the result to every target event. Returns True only if every message was confirmed.

    A failure on one topic does not stop the others. Failures are logged without broker addresses.
    """
    try:
        producer = KafkaProducer(
            bootstrap_servers=config.kafka_brokers,
            acks=1,                       # the broker must confirm that it received the message
            retries=3,
            request_timeout_ms=30000,     # 30 seconds
            metadata_max_age_ms=300000,   # 5 minutes
            max_block_ms=30000            # 30 seconds
        )
    except Exception as e:  # kafka-python raises several exception types here
        logger.error("Could not connect to Kafka: %s", type(e).__name__)
        return False

    failed_topics: List[str] = []
    try:
        pending = []
        for event_cfg in config.target_events:
            topic = event_cfg["topic"]
            try:
                headers, body = build_event(config.ml_model, event_cfg["event_type"], outputs, inputs_used)
                pending.append((event_cfg, producer.send(topic, value=body, headers=headers)))
            except Exception as e:  # one topic failing must not stop the others
                logger.error("Could not send the result to topic [%s]: %s", topic, type(e).__name__)
                failed_topics.append(topic)

        for event_cfg, future in pending:
            try:
                future.get(timeout=KAFKA_SEND_TIMEOUT_SECONDS)
                logger.info("Result sent to topic [%s] with type [%s]", event_cfg["topic"], event_cfg["event_type"])
            except Exception as e:  # KafkaError, KafkaTimeoutError...
                logger.error("Kafka did not confirm the result for topic [%s]: %s", event_cfg["topic"], type(e).__name__)
                failed_topics.append(event_cfg["topic"])
    finally:
        try:
            producer.close(timeout=KAFKA_CLOSE_TIMEOUT_SECONDS)
        except Exception as e:  # the messages were already confirmed or failed above
            logger.warning("Could not close the Kafka producer cleanly: %s", type(e).__name__)

    if failed_topics:
        logger.error("The result was not published to %d of %d topics", len(failed_topics), len(config.target_events))
        return False
    return True


async def main(env: Optional[Mapping[str, str]] = None) -> int:
    """Run once. Returns the exit code: 0 on success, 1 on any failure."""
    logger.info("Worker starting...")
    try:
        config = load_config(os.environ if env is None else env)
    except WorkerConfigError as e:
        logger.error("Invalid worker configuration: %s", e)
        return 1

    inputs_used = await collect_inputs(config)

    try:
        outputs = await run_inference(BentloyService(config.bentloy_service_url), inputs_used, config.ml_model)
    except (BentloyError, PredictionError) as e:
        logger.error("Inference failed, nothing was published: %s", e)
        return 1

    if not config.target_events:
        logger.warning("There are no target events: the result was not published")
    elif not publish_events(config, outputs, inputs_used):
        return 1

    logger.info("Worker finished successfully.")
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(asyncio.run(main()))
