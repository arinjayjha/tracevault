"""The span event contract: one event = one completed span (see docs/project-plan.md §6).

Strict by design (`extra="forbid"`): unknown fields are rejected and land in the DLQ, so
contract drift is visible instead of silent. IDs follow W3C Trace Context.
"""

from __future__ import annotations

import uuid
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

MAX_PAYLOAD_CHARS = 8192
MAX_ERROR_MESSAGE_CHARS = 1024

TraceId = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]
SpanId = Annotated[str, Field(pattern=r"^[0-9a-f]{16}$")]
Name = Annotated[str, Field(min_length=1, max_length=128)]
NonNegInt = Annotated[int, Field(ge=0)]


class SpanType(StrEnum):
    AGENT_STEP = "AGENT_STEP"
    LLM_CALL = "LLM_CALL"
    TOOL_CALL = "TOOL_CALL"
    RETRIEVAL = "RETRIEVAL"


class SpanStatus(StrEnum):
    OK = "OK"
    ERROR = "ERROR"
    TIMEOUT = "TIMEOUT"


class SpanEventV1(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str
    schema_version: Literal[1] = 1
    trace_id: TraceId
    span_id: SpanId
    parent_span_id: SpanId | None = None
    session_id: Name | None = None
    agent_name: Name
    span_type: SpanType
    span_name: Name
    provider: Name | None = None
    model_name: Name | None = None
    tool_name: Name | None = None
    status: SpanStatus
    attempt: Annotated[int, Field(ge=1)] = 1
    error_type: Name | None = None
    error_message: Annotated[str, Field(max_length=MAX_ERROR_MESSAGE_CHARS)] | None = None
    input_tokens: NonNegInt | None = None
    output_tokens: NonNegInt | None = None
    start_time: AwareDatetime
    end_time: AwareDatetime
    input_payload: Annotated[str, Field(max_length=MAX_PAYLOAD_CHARS)] | None = None
    output_payload: Annotated[str, Field(max_length=MAX_PAYLOAD_CHARS)] | None = None
    payload_truncated: bool = False
    attributes: dict[str, str] = Field(default_factory=dict)
    environment: Name = "dev"
    sdk_version: Name

    @field_validator("event_id")
    @classmethod
    def _event_id_is_uuid(cls, v: str) -> str:
        return str(uuid.UUID(v))  # raises ValueError if not a UUID; normalizes case

    @model_validator(mode="after")
    def _consistency(self) -> SpanEventV1:
        if self.end_time < self.start_time:
            raise ValueError("end_time must be >= start_time")
        if self.parent_span_id is not None and self.parent_span_id == self.span_id:
            raise ValueError("parent_span_id must differ from span_id")
        if self.span_type is SpanType.LLM_CALL and not (self.provider and self.model_name):
            raise ValueError("LLM_CALL spans require provider and model_name")
        if self.span_type is SpanType.TOOL_CALL and not self.tool_name:
            raise ValueError("TOOL_CALL spans require tool_name")
        return self


class SpanEventV2(SpanEventV1):
    """v1 plus two optional token breakdowns, both *subsets* of an existing count:
    `cached_input_tokens` of `input_tokens` (prompt-cache reads, billed at the cached price)
    and `reasoning_tokens` of `output_tokens` (billed as output)."""

    schema_version: Literal[2] = 2  # type: ignore[assignment]
    cached_input_tokens: NonNegInt | None = None
    reasoning_tokens: NonNegInt | None = None

    @model_validator(mode="after")
    def _subsets(self) -> SpanEventV2:
        cached, inp = self.cached_input_tokens, self.input_tokens
        reasoning, out = self.reasoning_tokens, self.output_tokens
        if cached is not None and inp is not None and cached > inp:
            raise ValueError("cached_input_tokens must be <= input_tokens")
        if reasoning is not None and out is not None and reasoning > out:
            raise ValueError("reasoning_tokens must be <= output_tokens")
        return self


SpanEvent = SpanEventV1 | SpanEventV2
_BY_VERSION: dict[object, type[SpanEventV1]] = {2: SpanEventV2}


def parse_span_event(data: object) -> SpanEvent:
    """Validate one raw event, choosing the model by `schema_version` (default 1).

    A plain dispatch rather than a Pydantic tagged union, so error locations stay
    `input_tokens` instead of `2.input_tokens` (the DLQ groups rejections by location).
    An unknown or mistyped version is validated as v1, whose `Literal[1]` rejects it.
    """
    version = data.get("schema_version", 1) if isinstance(data, dict) else 1
    if isinstance(version, bool):  # True == 1 in Python; never a valid version
        version = None
    return _BY_VERSION.get(version, SpanEventV1).model_validate(data)
