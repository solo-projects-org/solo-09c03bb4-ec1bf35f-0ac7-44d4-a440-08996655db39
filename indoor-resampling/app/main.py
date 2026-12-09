"""FastAPI application exposing the systematic-resampling audit endpoint.

The ``POST /api/resampling/check`` handler decodes the request body through
:mod:`app.streaming`, a chunk-incremental JSON parser that never retains the
whole body or a generic JSON tree.  The wire contract (request fields,
response fields, 422 validation errors) is unchanged from the buffered
implementation; field order and arbitrary TCP chunk boundaries are tolerated.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Optional, Union

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from starlette.requests import ClientDisconnect

from .resampling import InvalidInput, analyze
from .streaming import CheckFrameParser, FrameParseError

app = FastAPI(
    title="Systematic Resampling Audit API",
    version="1.1.0",
    description=(
        "Audit one round of systematic resampling: replay an observed parent "
        "particle prefix, return the full feasible interval of the uniform "
        "offset u, and the probability that a queried corridor is never drawn. "
        "The check endpoint streams and incrementally decodes the request body "
        "so large (e.g. 50k-particle) frames keep a small receive/decode RSS."
    ),
)


class CheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    particle_ids: list[str] = Field(
        ..., description="Particle IDs in cumulative (resampling) order."
    )
    corridors: list[int] = Field(
        ..., description="Corridor number of each particle, same order."
    )
    log_weights: list[Union[str, int, float]] = Field(
        ...,
        description=(
            "Finite decimal natural-log weights, same order. Strings are "
            "parsed exactly; NaN and Infinity are rejected."
        ),
    )
    target_corridor: int = Field(..., description="Corridor to investigate.")
    n: int = Field(..., gt=0, description="Planned number of draws N.")
    observed_parent_prefix: list[str] = Field(
        default_factory=list,
        description="Actually observed parent particle IDs for the first K draws.",
    )

    @field_validator("n", "target_corridor", "corridors", mode="before")
    @classmethod
    def _reject_bool_ints(cls, v):
        # Runs before Pydantic's int coercion, which would silently turn
        # True/False into 1/0; resampling indices must be genuine integers.
        if isinstance(v, bool):
            raise ValueError("boolean is not a valid integer")
        if isinstance(v, list) and any(isinstance(x, bool) for x in v):
            raise ValueError("boolean is not a valid corridor number")
        return v

    @field_validator("log_weights", mode="before")
    @classmethod
    def _reject_bool_weights(cls, v):
        for item in v:
            if isinstance(item, bool):
                raise ValueError("boolean is not a valid log weight")
        return v


class CheckResponse(BaseModel):
    replayable: bool
    target_corridor: int
    n_draws: int
    prefix_length: int
    first_conflict_draw: Optional[int] = None
    feasible_u_interval: Optional[dict] = None
    miss_probability_before_prefix: Optional[float] = None
    miss_probability_given_prefix: Optional[float] = None
    target_corridor_weight: Optional[float] = None
    target_corridor_weight_exact: Optional[str] = None


@app.exception_handler(InvalidInput)
async def _invalid_input_handler(_request, exc: InvalidInput):
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.exception_handler(FrameParseError)
async def _frame_parse_error_handler(_request, exc: FrameParseError):
    # Determinate JSON grammar/framing errors are reported as 422 even when
    # the upload is still in flight (the parser raises mid-chunk).
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.get("/health")
async def health():
    return {"status": "ok"}


# The endpoint takes the raw ASGI request itself (no Pydantic body parameter,
# which would make FastAPI/Starlette buffer the entire body first).  The
# request schema is still advertised in /docs via openapi_extra.
_CHECK_BODY_SCHEMA = CheckRequest.model_json_schema()


@app.post(
    "/api/resampling/check",
    response_model=CheckResponse,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": _CHECK_BODY_SCHEMA}},
        }
    },
)
async def check(request: Request):
    parser = CheckFrameParser()
    try:
        # Chunks are handed to the parser as they arrive; the endpoint awaits
        # the network between chunks, so other requests (e.g. a small frame)
        # are served while a large upload is still being received.
        async for chunk in request.stream():
            parser.feed(chunk)
        data = parser.finish()
    except FrameParseError:
        raise
    except ClientDisconnect as exc:
        raise InvalidInput(
            "connection closed before the request body was complete"
        ) from exc

    parser.close()

    try:
        req = CheckRequest.model_validate(data)
    except ValidationError as exc:
        # Same 422 status class as the buffered/Pydantic path; the detailed
        # validator text is returned in the standard {"detail": ...} body.
        raise InvalidInput(f"request validation failed: {exc}") from exc
    finally:
        # The parser's accumulator lists are no longer needed once the model
        # has been built; drop the raw dict references before the (Decimal
        # heavy) analysis so the receive/decode RSS window stays small.
        del data

    result = analyze(
        particle_ids=req.particle_ids,
        corridors=req.corridors,
        log_weights_raw=list(req.log_weights),
        target_corridor=req.target_corridor,
        n=req.n,
        prefix=list(req.observed_parent_prefix),
    )

    return build_check_payload(result)


def build_check_payload(result) -> dict:
    """Build the exact response dict produced by the original handler."""
    payload: dict = {
        "replayable": result.replayable,
        "target_corridor": result.target_corridor,
        "n_draws": result.n_draws,
        "prefix_length": result.prefix_length,
    }

    if not result.replayable:
        payload["first_conflict_draw"] = result.first_conflict_draw
        payload["feasible_u_interval"] = None
        payload["miss_probability_before_prefix"] = None
        payload["miss_probability_given_prefix"] = None
        payload["target_corridor_weight"] = _as_float(result.target_corridor_weight)
        payload["target_corridor_weight_exact"] = (
            str(result.target_corridor_weight)
            if result.target_corridor_weight is not None
            else None
        )
        return payload

    payload["first_conflict_draw"] = None
    payload["feasible_u_interval"] = {
        "lower_inclusive": _as_float(result.feasible_lo),
        "upper_exclusive": _as_float(result.feasible_hi),
        "lower_inclusive_exact": result.feasible_lo_str,
        "upper_exclusive_exact": result.feasible_hi_str,
        "notation": "[lower, upper)",
        "u_domain": "[0, 1/N)",
    }
    payload["miss_probability_before_prefix"] = _as_float(
        result.miss_probability_before_prefix
    )
    payload["miss_probability_given_prefix"] = _as_float(
        result.miss_probability_given_prefix
    )
    payload["target_corridor_weight"] = _as_float(result.target_corridor_weight)
    payload["target_corridor_weight_exact"] = str(result.target_corridor_weight)
    return payload


def _as_float(value: Optional[Decimal]) -> Optional[float]:
    if value is None:
        return None
    return float(value)
