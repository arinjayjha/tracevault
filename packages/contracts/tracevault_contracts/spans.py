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


# v2 (cached/reasoning tokens) arrives in Stage 4 as a discriminated union on schema_version.
SpanEvent = SpanEventV1
