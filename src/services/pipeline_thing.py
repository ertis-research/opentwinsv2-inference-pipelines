"""Pure functions that map a pipeline (pipeline) to its Thing Description and back.

Used only by the API. The worker never needs it.
"""
import copy
from typing import Any, Dict, List, Optional, Tuple

from src.schemas.pipeline import (
    GENERATED_TOP_LEVEL_KEYS,
    PipelineCreate,
    PipelineThingRequest,
    PropertyMapping,
    StaticInputs,
    TargetEvent,
)

PIPELINE_THING_ID_PREFIX = "urn:inference-pipelines:"
TD_CONTEXT = "https://www.w3.org/2022/wot/td/v1.1"
TD_TYPE = "InferencePipeline"


def pipeline_k8s_name(name: str) -> str:
    """Name of the CronJob of a pipeline."""
    return name.lower().replace(" ", "-")


def pipeline_thing_id(name: str) -> str:
    """Id of the Thing of a pipeline. Derived from the name, so no database column is needed."""
    return f"{PIPELINE_THING_ID_PREFIX}{pipeline_k8s_name(name)}"


def pipeline_k8s_name_from_thing_id(thing_id: str) -> Optional[str]:
    """Inverse of pipeline_thing_id: the slug inside a pipeline Thing id, or None for any other id."""
    if not thing_id.startswith(PIPELINE_THING_ID_PREFIX):
        return None
    return thing_id[len(PIPELINE_THING_ID_PREFIX):]


def _const_property(value_type: str, value: Any) -> Dict[str, Any]:
    # "type" is required by the C# service that stores the TD; "forms" stays empty because
    # the Thing is informative only.
    return {"type": value_type, "readOnly": True, "const": value, "forms": []}


def _build_events(target_events: List[TargetEvent]) -> Dict[str, Dict[str, Any]]:
    topics_by_event_type: Dict[str, List[str]] = {}
    for target_event in target_events:
        topics_by_event_type.setdefault(target_event.event_type, []).append(target_event.topic)
    events: Dict[str, Dict[str, Any]] = {}
    for event_type, topics in topics_by_event_type.items():
        label = "topic" if len(topics) == 1 else "topics"
        events[event_type] = {
            "title": event_type,
            "description": f"Prediction published on Kafka {label} {', '.join(topics)}.",
            "forms": [],
        }
    return events


def build_pipeline_thing(
    name: str,
    cron_expression: str,
    source_things: Dict[str, List[PropertyMapping]],
    ml_model: str,
    target_events: List[TargetEvent],
    status: str,
    static_inputs: Optional[StaticInputs] = None,
) -> Dict[str, Any]:
    """Build the Thing Description that stores the full configuration as const properties.

    The Things service drops unknown top-level fields, so the configuration lives in
    properties. Broker and service addresses are deliberately left out: they are private
    and differ between environments.
    """
    return {
        "@context": TD_CONTEXT,
        "@type": TD_TYPE,
        "id": pipeline_thing_id(name),
        "title": name,
        "description": f"Runs the model {ml_model} on schedule {cron_expression}.",
        "properties": {
            "cron_expression": _const_property("string", cron_expression),
            "ml_model": _const_property("string", ml_model),
            "source_things": _const_property(
                "object",
                {
                    thing_id: [m.model_dump() for m in mappings]
                    for thing_id, mappings in source_things.items()
                },
            ),
            # Always written (empty object when there are none).
            "static_inputs": _const_property("object", dict(static_inputs or {})),
            "target_events": _const_property("array", [te.model_dump() for te in target_events]),
            "status": _const_property("string", status),
        },
        "actions": {
            "trigger": {
                "title": "Trigger",
                "description": "Run the pipeline once now, through the pipelines API.",
                "forms": [],
            },
            "pause": {
                "title": "Pause",
                "description": "Stop scheduled runs, through the pipelines API.",
                "forms": [],
            },
            "resume": {
                "title": "Resume",
                "description": "Restart scheduled runs, through the pipelines API.",
                "forms": [],
            },
        },
        "events": _build_events(target_events),
    }


def merge_thing(existing: Dict[str, Any], generated: Dict[str, Any]) -> Dict[str, Any]:
    """Copy of a stored pipeline Thing with only the keys of `generated` overwritten.

    Everything else (links, rules, subscriptions, properties added by people) is kept. Inside
    `properties`, each generated property updates the stored one key by key, so extra fields the Things
    service added to it survive. The original is not mutated.
    """
    merged = copy.deepcopy(existing)
    for key, value in generated.items():
        if key in ("@context", "@type"):
            # People may have added their own: keep them and only add ours if it is missing
            stored = merged.get(key) or []
            if stored == value:
                continue  # already exactly ours: keep the stored form
            stored = list(stored) if isinstance(stored, list) else [stored]
            merged[key] = stored if value in stored else stored + [value]
            continue
        if key != "properties":
            merged[key] = copy.deepcopy(value)
            continue
        properties = merged.get("properties")
        if not isinstance(properties, dict):
            properties = merged["properties"] = {}
        for name, generated_property in value.items():
            stored_property = properties.get(name)
            if isinstance(stored_property, dict):
                stored_property.update(copy.deepcopy(generated_property))
            else:
                properties[name] = copy.deepcopy(generated_property)
    return merged


def _as_list(value: Any) -> List[Any]:
    if value is None:
        return []
    return list(value) if isinstance(value, list) else [value]


def request_extras(td: PipelineThingRequest) -> Dict[str, Any]:
    """The content of a request body that the builder does not generate, as a partial Thing.

    Extra top-level keys (links, rules, subscriptions...), extra properties, and the @type and @context values
    other than ours. Generated keys, and extra fields inside the six generated properties, are not included.
    """
    body_extras = td.model_extra or {}
    extras: Dict[str, Any] = {
        key: copy.deepcopy(value) for key, value in body_extras.items() if key not in GENERATED_TOP_LEVEL_KEYS
    }
    for key, ours in (("@type", TD_TYPE), ("@context", TD_CONTEXT)):
        added = [value for value in _as_list(body_extras.get(key)) if value != ours]
        if added:
            extras[key] = copy.deepcopy(added)
    properties = {name: copy.deepcopy(value) for name, value in (td.properties.model_extra or {}).items()}
    if properties:
        extras["properties"] = properties
    return extras


def apply_extras(existing: Dict[str, Any], extras: Dict[str, Any]) -> Dict[str, Any]:
    """Copy of `existing` with the extras of a request on top.

    Extra top-level keys present in the body replace the stored ones (an empty list removes the links); absent
    ones are kept. Extra properties are added or replaced. @type and @context values are added to the stored ones.
    """
    result = copy.deepcopy(existing)
    for key, value in extras.items():
        if key in ("@type", "@context"):
            stored = _as_list(result.get(key))
            result[key] = stored + [item for item in copy.deepcopy(value) if item not in stored]
        elif key == "properties":
            properties = result.get("properties")
            if not isinstance(properties, dict):
                properties = result["properties"] = {}
            properties.update(copy.deepcopy(value))
        else:
            result[key] = copy.deepcopy(value)
    return result


def compose_thing(existing: Optional[Dict[str, Any]], extras: Dict[str, Any], generated: Dict[str, Any]) -> Dict[str, Any]:
    """The Thing to save: the stored one (if any), then the extras of the request, then the generated content."""
    base = apply_extras(existing or {}, extras)
    merged = merge_thing(base, generated)
    for key in ("@context", "@type"):
        if not base.get(key):
            merged[key] = generated[key]  # nothing of anybody's to keep: just ours, as plain text
    return merged


def with_status(thing: Dict[str, Any], status: str) -> Dict[str, Any]:
    """Copy of a stored pipeline Thing with only properties.status.const changed."""
    return merge_thing(thing, {"properties": {"status": _const_property("string", status)}})


def pipeline_from_thing(td: PipelineThingRequest) -> Tuple[PipelineCreate, str]:
    """Rebuild the pipeline configuration and its status from a received TD.

    Raises ValueError (pydantic's ValidationError is one) when the id does not match the
    title or the title is not a valid pipeline name.
    """
    expected_id = pipeline_thing_id(td.title)
    if td.id != expected_id:
        raise ValueError(
            f"Thing id '{td.id}' does not match title '{td.title}' (expected '{expected_id}'). "
            "To copy a pipeline, change both the id and the title."
        )
    config = PipelineCreate(
        name=td.title,
        cron_expression=td.properties.cron_expression.const,
        source_things=td.properties.source_things.const,
        static_inputs=td.properties.static_inputs.const,
        ml_model=td.properties.ml_model.const,
        target_events=td.properties.target_events.const,
    )
    return config, td.properties.status.const
