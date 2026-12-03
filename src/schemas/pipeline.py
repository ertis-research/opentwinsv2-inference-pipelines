import math
import re
from typing import Annotated, Any, Dict, List, Literal, Optional, Union

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    StringConstraints,
    field_validator,
    model_validator,
)

# Kubernetes CronJob names are DNS-1123 labels; 52 leaves room for the suffix Kubernetes
# appends to the Jobs it creates (11 characters of the 63 allowed).
K8S_NAME_PATTERN = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?")
K8S_NAME_MAX_LENGTH = 52


# A static input is sent to the model as it is written: "1" stays text, true stays a boolean, 1 stays an
# integer. Strict types stop pydantic from coercing between them; null, NaN and Infinity are not allowed.
StaticValue = Union[
    StrictStr,
    StrictBool,
    StrictInt,
    Annotated[float, Field(strict=True, allow_inf_nan=False)],
]
# Same namespace as PropertyMapping.mapping_key: the name of a model input.
StaticInputs = Dict[Annotated[str, StringConstraints(min_length=1)], StaticValue]


class PropertyMapping(BaseModel):
    property: str
    mapping_key: str

class TargetEvent(BaseModel):
    topic: str
    event_type: str

class PipelineCreate(BaseModel):
    """Validated configuration of a pipeline. Built from a Thing Description, never read from a request."""
    name: str
    cron_expression: str
    # Things to read. A pipeline may have Things, static inputs, both or neither.
    source_things: Dict[str, List[PropertyMapping]] = Field(default_factory=dict)
    # Fixed model inputs sent on every run, by model input name.
    static_inputs: StaticInputs = Field(default_factory=dict)
    ml_model: str
    target_events: List[TargetEvent]

    @model_validator(mode="after")
    def static_inputs_must_not_repeat_a_mapping_key(self) -> "PipelineCreate":
        """A model input gets its value from one place only (only on creation: old rows are not checked)."""
        mapping_keys = {m.mapping_key for mappings in self.source_things.values() for m in mappings}
        repeated = sorted(mapping_keys & self.static_inputs.keys())
        if repeated:
            raise ValueError(f"static_inputs repeats mapping_key of a Thing: {', '.join(repeated)}")
        return self

    @field_validator("name")
    @classmethod
    def name_must_be_valid_kubernetes_name(cls, name: str) -> str:
        """Reject names that cannot become a CronJob name (only on creation: old rows may differ)."""
        # Imported here because pipeline_thing imports this module.
        from src.services.pipeline_thing import pipeline_k8s_name

        k8s_name = pipeline_k8s_name(name)
        if len(k8s_name) > K8S_NAME_MAX_LENGTH or not K8S_NAME_PATTERN.fullmatch(k8s_name):
            raise ValueError(
                f"Name must become a valid Kubernetes name (lowercase letters, digits and '-', "
                f"starting and ending with a letter or digit, at most {K8S_NAME_MAX_LENGTH} "
                f"characters after lowercasing and replacing spaces with '-'); got '{k8s_name}'"
            )
        return name

class PipelineUpdate(BaseModel):
    status: Optional[str] = None

# --- Pipeline Thing Description request ---------------------------------------------------
# The Things service adds fields we do not model (e.g. "links": null, "security": null,
# "observable": false), so the models for the const properties ignore extras. The request model and its
# `properties` keep them (extra="allow"): they are the content people added to the Thing (links, rules,
# subscriptions, other properties), which the API saves with the generated content.

# Keys of the Thing that the API builds itself; the same keys in a body are ignored (the @context and @type
# values of a body are added to ours).
GENERATED_TOP_LEVEL_KEYS = frozenset(
    {"@context", "@type", "id", "title", "description", "properties", "actions", "events"}
)


def _is_text_or_list_of(value: Any, types: tuple) -> bool:
    items = value if isinstance(value, list) else [value]
    return all(isinstance(item, types) for item in items)


class _TdModel(BaseModel):
    model_config = ConfigDict(extra="ignore")


def _reject_non_finite(value: Any, where: str) -> None:
    """JSON cannot hold NaN or Infinity, at any depth."""
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{where} contains NaN or Infinity, which JSON cannot hold")
    if isinstance(value, dict):
        for item in value.values():
            _reject_non_finite(item, where)
    elif isinstance(value, list):
        for item in value:
            _reject_non_finite(item, where)


def _drop_null_extras(extras: Dict[str, Any]) -> None:
    """A null extra counts as absent (the Things service adds `"links": null` and similar)."""
    for name in [name for name, value in extras.items() if value is None]:
        del extras[name]

class _StringConst(_TdModel):
    const: StrictStr

class _StatusConst(_TdModel):
    const: Literal["active", "paused"]

class _SourceThingsConst(_TdModel):
    const: Dict[str, List[PropertyMapping]]

class _StaticInputsConst(_TdModel):
    const: StaticInputs

class _TargetEventsConst(_TdModel):
    const: List[TargetEvent]

class PipelineThingProperties(_TdModel):
    model_config = ConfigDict(extra="allow")

    cron_expression: _StringConst
    ml_model: _StringConst
    target_events: _TargetEventsConst
    # Optional when absent. A property that is present must be valid: an explicit null is rejected.
    source_things: _SourceThingsConst = Field(default_factory=lambda: _SourceThingsConst(const={}))
    static_inputs: _StaticInputsConst = Field(default_factory=lambda: _StaticInputsConst(const={}))
    status: _StatusConst = Field(default_factory=lambda: _StatusConst(const="active"))

    @model_validator(mode="after")
    def extra_properties_must_be_objects(self) -> "PipelineThingProperties":
        extras = self.model_extra if self.model_extra is not None else {}
        _drop_null_extras(extras)
        for name, value in extras.items():
            if not isinstance(value, dict):
                raise ValueError(f"Property '{name}' must be an object")
            _reject_non_finite(value, f"Property '{name}'")
        return self

class PipelineThingRequest(_TdModel):
    """Body of POST and PUT /pipelines: a pipeline Thing Description.

    Required: id, title and the const of cron_expression, ml_model and target_events. Extra top-level
    keys and extra properties are kept in `model_extra` (see request_extras).
    """
    model_config = ConfigDict(extra="allow")

    id: StrictStr
    title: StrictStr
    properties: PipelineThingProperties

    @model_validator(mode="after")
    def extras_must_be_valid_json_content(self) -> "PipelineThingRequest":
        extras = self.model_extra if self.model_extra is not None else {}
        _drop_null_extras(extras)
        for name, value in extras.items():
            if name in GENERATED_TOP_LEVEL_KEYS and name not in ("@type", "@context"):
                continue  # built by the API, whatever the body says
            _reject_non_finite(value, f"'{name}'")
        if "links" in extras and not isinstance(extras["links"], list):
            raise ValueError("'links' must be a list")
        if "@type" in extras and not _is_text_or_list_of(extras["@type"], (str,)):
            raise ValueError("'@type' must be text or a list of text")
        if "@context" in extras and not _is_text_or_list_of(extras["@context"], (str, dict)):
            raise ValueError("'@context' must be text, an object or a list of them")
        return self
