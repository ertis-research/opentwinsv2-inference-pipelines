import math
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from src.api.v1 import pipelines
from src.database import engine, Base, ensure_columns
from src.models import pipeline # Ensure models are registered

Base.metadata.create_all(bind=engine)
ensure_columns(engine)  # create_all does not add new columns to tables that already exist

app = FastAPI(title="OpenTwinsV2 Inference Pipelines API")

def _without_non_finite_floats(value: Any) -> Any:
    """Copy of the value where NaN and Infinity (which JSON cannot hold) are replaced by their text."""
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: _without_non_finite_floats(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_without_non_finite_floats(item) for item in value]
    return value

@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    """Same 422 body as FastAPI's own, except that it can be written when the input held NaN or Infinity.

    The default handler echoes the input; a NaN in it made the response fail with a 500.
    """
    errors = [{**error, "input": _without_non_finite_floats(error.get("input"))} for error in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": jsonable_encoder(errors)})

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(pipelines.router, prefix="/api/v1/pipelines", tags=["pipelines"])

@app.get("/")
async def root():
    return {"message": "Welcome to OpenTwinsV2 Inference Pipelines API"}
