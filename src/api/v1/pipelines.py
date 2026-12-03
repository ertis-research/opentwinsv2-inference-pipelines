import json
import logging
import math
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from kubernetes.client.exceptions import ApiException
from sqlalchemy import func
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from src.config import settings
from src.database import get_db
from src.models.pipeline import Pipeline
from src.schemas import pipeline as schemas
from src.schemas.pagination import PaginatedResponse, PaginationMeta
from src.services.bentloy_service import BentloyError, BentloyService
from src.services.k8s_service import k8s_service
from src.services.kafka_service import kafka_service
from src.services.pipeline_thing import (
    build_pipeline_thing,
    compose_thing,
    merge_thing,
    pipeline_from_thing,
    pipeline_k8s_name,
    pipeline_k8s_name_from_thing_id,
    pipeline_thing_id,
    request_extras,
    with_status,
)
from src.services.wot_service import WotError, WotRejectedError, WotService

logger = logging.getLogger(__name__)

router = APIRouter()
bentloy_service = BentloyService(settings.BENTLOY_SERVICE_URL)
wot_service = WotService(settings.THINGS_SERVICE_URL)

def _stored_static_inputs(db_item: Pipeline) -> Dict[str, Any]:
    """Static inputs of a row. Rows made before the column existed hold NULL, which means none."""
    return json.loads(db_item.static_inputs) if db_item.static_inputs else {}

def _find_pipeline(db: Session, thing_id: str) -> Optional[Pipeline]:
    """Load the row of a pipeline from its Thing id, or None.

    The row is found by name with the same rule as pipeline_k8s_name (lowercase, spaces become '-').
    """
    slug = pipeline_k8s_name_from_thing_id(thing_id)
    row: Optional[Pipeline] = None
    if slug is not None and slug.isascii():
        # lower() in SQLite only handles ASCII, so this shortcut is used only for ASCII slugs
        row = (
            db.query(Pipeline)
            .filter(func.lower(func.replace(Pipeline.name, " ", "-")) == slug)
            .order_by(Pipeline.id)
            .first()
        )
    elif slug is not None:
        row = next(
            (r for r in db.query(Pipeline).order_by(Pipeline.id) if pipeline_k8s_name(r.name) == slug),
            None,
        )
    return row

def _get_pipeline_or_404(db: Session, thing_id: str) -> Pipeline:
    row = _find_pipeline(db, thing_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Pipeline not found")
    return row

def _thing_for_row(db_item: Pipeline, status: Optional[str] = None) -> Dict[str, Any]:
    """Thing Description built from a stored row (no Things service call). The status defaults to the row's."""
    return build_pipeline_thing(
        name=db_item.name,
        cron_expression=db_item.cron_expression,
        source_things={
            thing_id: [schemas.PropertyMapping(**m) for m in mappings]
            for thing_id, mappings in json.loads(db_item.source_things).items()
        },
        ml_model=db_item.ml_model,
        target_events=[schemas.TargetEvent(**te) for te in json.loads(db_item.target_events)],
        status=status or db_item.status,
        static_inputs=_stored_static_inputs(db_item),
    )

def _save_failure(error: WotError) -> HTTPException:
    """422 when the Things service refused the content, 502 for any other failure."""
    return HTTPException(status_code=422 if isinstance(error, WotRejectedError) else 502, detail=str(error))

async def _current_thing(db_item: Pipeline) -> Dict[str, Any]:
    """The stored Thing with the configuration of the row on top, so what people added (links...) is included.

    A pipeline without a stored Thing (made before pipeline Things existed) gives the Thing built from the row.
    """
    try:
        stored = await wot_service.get_thing(pipeline_thing_id(db_item.name))
    except WotError as e:
        raise HTTPException(status_code=502, detail=str(e))
    row_thing = _thing_for_row(db_item)
    return row_thing if stored is None else merge_thing(stored, row_thing)

async def _discard_thing(thing_id: str) -> None:
    """Best-effort compensation: a failure is logged and must not mask the original error."""
    try:
        await wot_service.delete_thing(thing_id)
    except WotError:
        logger.exception("Compensation failed: could not delete Thing %s", thing_id)

def _discard_cronjob(k8s_name: str) -> None:
    try:
        k8s_service.delete_cronjob(k8s_name)
    except Exception:  # K8s client raises several exception types; never mask the original error
        logger.exception("Compensation failed: could not delete CronJob %s", k8s_name)

def _restore_cronjob_suspend(k8s_name: str, suspend: bool) -> None:
    try:
        k8s_service.suspend_cronjob(k8s_name, suspend=suspend)
    except Exception:  # best effort, see _discard_cronjob
        logger.exception("Compensation failed: could not restore CronJob %s", k8s_name)

async def _restore_thing(td: Dict[str, Any]) -> None:
    try:
        await wot_service.save_thing(td)
    except WotError:
        logger.exception("Compensation failed: could not restore Thing %s", td.get("id"))

def _config_as_json_values(config: schemas.PipelineCreate) -> Dict[str, Any]:
    return {
        "source_things": {
            thing_id: [m.model_dump() for m in mappings]
            for thing_id, mappings in config.source_things.items()
        },
        "target_events": [te.model_dump() for te in config.target_events],
    }

def _generated_thing(config: schemas.PipelineCreate, status: str) -> Dict[str, Any]:
    return build_pipeline_thing(
        name=config.name,
        cron_expression=config.cron_expression,
        source_things=config.source_things,
        ml_model=config.ml_model,
        target_events=config.target_events,
        status=status,
        static_inputs=config.static_inputs,
    )

def _worker_env_vars(config: schemas.PipelineCreate) -> Dict[str, str]:
    """Environment of the worker. The service addresses and brokers come from the current settings."""
    values = _config_as_json_values(config)
    return {
        "SOURCE_THINGS": json.dumps(values["source_things"]),
        # Keeps the type of each value (text, boolean, integer, decimal). Old CronJobs have no STATIC_INPUTS.
        "STATIC_INPUTS": json.dumps(config.static_inputs),
        "ML_MODEL": config.ml_model,
        "TARGET_EVENTS": json.dumps(values["target_events"]),
        "KAFKA_BROKERS": settings.KAFKA_BROKERS,
        "THINGS_SERVICE_URL": settings.THINGS_SERVICE_URL,
        "BENTLOY_SERVICE_URL": settings.BENTLOY_SERVICE_URL
    }

async def _check_sources_and_model(config: schemas.PipelineCreate) -> None:
    """Raise 404 (missing Thing or model) or 502 (service failure) before anything is changed."""
    for thing_id in config.source_things:
        try:
            thing = await wot_service.get_thing(thing_id)
        except WotError as e:
            raise HTTPException(status_code=502, detail=str(e))
        if thing is None:
            raise HTTPException(status_code=404, detail=f"Thing {thing_id} not found")

    try:
        model = await bentloy_service.get_model(model_name=config.ml_model)
    except BentloyError as e:
        raise HTTPException(status_code=502, detail=str(e))
    if model is None:
        raise HTTPException(status_code=404, detail=f"Model {config.ml_model} not found")

async def _create_pipeline(
    config: schemas.PipelineCreate, status: str, extras: Dict[str, Any], db: Session
) -> Dict[str, Any]:
    """Create CronJob, pipeline Thing and database row, undoing what this request created on failure.

    Returns the Thing that was saved: the extras of the request plus the generated content."""
    source_things_dict = _config_as_json_values(config)["source_things"]
    await _check_sources_and_model(config)

    # The pipeline Thing id comes from the name; PUT would silently overwrite an existing Thing
    pipeline_id = pipeline_thing_id(config.name)
    try:
        existing_thing = await wot_service.get_thing(pipeline_id)
    except WotError as e:
        raise HTTPException(status_code=502, detail=str(e))
    if existing_thing is not None:
        raise HTTPException(status_code=409, detail=f"Thing {pipeline_id} already exists")

    env_vars = _worker_env_vars(config)

    # 2. Create CronJob in K8s (nothing to undo if this fails: this request created nothing yet)
    k8s_name = pipeline_k8s_name(config.name)
    try:
        k8s_service.create_cronjob(
            name=k8s_name,
            schedule=config.cron_expression,
            image=settings.WORKER_IMAGE,
            env_vars=env_vars,
            suspend=(status == "paused"),
        )
    except ApiException as e:
        if e.status == 409:
            raise HTTPException(status_code=409, detail=f"CronJob {k8s_name} already exists")
        raise HTTPException(status_code=500, detail=f"K8s Error: {str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"K8s Error: {str(e)}")

    # 3. Save the pipeline Thing. A timeout may still have saved it, so it is discarded too.
    td = compose_thing(None, extras, _generated_thing(config, status))
    try:
        await wot_service.save_thing(td)
    except WotError as e:
        await _discard_thing(pipeline_id)
        _discard_cronjob(k8s_name)
        raise _save_failure(e)

    # 4. Save to DB
    db_pipeline = Pipeline(
        name=config.name,
        cron_expression=config.cron_expression,
        source_things=json.dumps(source_things_dict),
        static_inputs=json.dumps(config.static_inputs),
        ml_model=config.ml_model,
        target_events=json.dumps([te.model_dump() for te in config.target_events]),
        status=status
    )
    try:
        db.add(db_pipeline)
        db.commit()
        db.refresh(db_pipeline)
    except SQLAlchemyError as e:
        db.rollback()
        await _discard_thing(pipeline_id)
        _discard_cronjob(k8s_name)
        logger.exception("Could not save pipeline %s", config.name)
        raise HTTPException(status_code=500, detail=f"Database Error: {str(e)}")
    return td

@router.post("")
async def create_pipeline(td: schemas.PipelineThingRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    """Create a pipeline from its Thing Description and return the Thing Description that was saved."""
    try:
        config, status = pipeline_from_thing(td)
    except ValueError as e:  # includes pydantic's ValidationError (invalid name)
        raise HTTPException(status_code=422, detail=str(e))
    return await _create_pipeline(config, status, request_extras(td), db)

@router.put("/{thing_id}")
async def put_pipeline(thing_id: str, td: schemas.PipelineThingRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    """Create the pipeline, or replace its configuration if it exists (like PUT /connections/{thingId})."""
    if td.id != thing_id:
        raise HTTPException(status_code=400, detail=f"Thing id in the body ('{td.id}') does not match the path ('{thing_id}')")
    try:
        config, status = pipeline_from_thing(td)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))

    db_pipeline = _find_pipeline(db, thing_id)
    if db_pipeline is None:
        return await _create_pipeline(config, status, request_extras(td), db)

    # An absent status keeps the current one; a present status is applied
    if "status" not in td.properties.model_fields_set:
        status = db_pipeline.status
    await _check_sources_and_model(config)

    pipeline_id = pipeline_thing_id(db_pipeline.name)
    try:
        previous_thing = await wot_service.get_thing(pipeline_id)
    except WotError as e:
        raise HTTPException(status_code=502, detail=str(e))
    # The stored Thing, then the extras of the body (links, rules...), then the generated content on top
    new_thing = compose_thing(previous_thing, request_extras(td), _generated_thing(config, status))

    k8s_name = pipeline_k8s_name(db_pipeline.name)
    try:
        previous_spec = k8s_service.replace_cronjob(
            name=k8s_name,
            schedule=config.cron_expression,
            image=settings.WORKER_IMAGE,
            env_vars=_worker_env_vars(config),
            suspend=(status == "paused"),
        )
    except ApiException as e:
        if e.status == 404:
            raise HTTPException(
                status_code=502,
                detail=f"CronJob {k8s_name} does not exist; delete the pipeline and create it again",
            )
        if e.status in (400, 422):
            raise HTTPException(status_code=422, detail=f"Kubernetes rejected the configuration: {e.reason or e.status}")
        raise HTTPException(status_code=502, detail=f"K8s Error: {str(e)}")
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"K8s Error: {str(e)}")

    async def undo_all() -> None:
        # CronJob first, then the Thing exactly as it was read (or deleted if there was none)
        try:
            k8s_service.restore_cronjob(k8s_name, previous_spec)
        except Exception:  # best effort, see _discard_cronjob
            logger.exception("Compensation failed: could not restore CronJob %s", k8s_name)
        if previous_thing is not None:
            await _restore_thing(previous_thing)
        else:
            await _discard_thing(pipeline_id)

    try:
        await wot_service.save_thing(new_thing)
    except WotError as e:
        await undo_all()
        raise _save_failure(e)

    values = _config_as_json_values(config)
    try:
        db_pipeline.name = config.name
        db_pipeline.cron_expression = config.cron_expression
        db_pipeline.source_things = json.dumps(values["source_things"])
        db_pipeline.static_inputs = json.dumps(config.static_inputs)
        db_pipeline.ml_model = config.ml_model
        db_pipeline.target_events = json.dumps(values["target_events"])
        db_pipeline.status = status
        db.commit()
    except SQLAlchemyError as e:
        db.rollback()
        await undo_all()
        logger.exception("Could not save pipeline %s", pipeline_id)
        raise HTTPException(status_code=500, detail=f"Database Error: {str(e)}")
    return new_thing

@router.get("", response_model=PaginatedResponse[Dict[str, Any]])
async def list_pipelines(
    page: int = Query(1, ge=1),
    pageSize: int = Query(10, ge=1, le=100),
    search: Optional[str] = None,
    db: Session = Depends(get_db)
):
    query = db.query(Pipeline)
    if search:
        query = query.filter(Pipeline.name.icontains(search))
    
    total_items = query.count()
    total_pages = math.ceil(total_items / pageSize) if total_items else 0
    items = query.order_by(Pipeline.id).offset((page - 1) * pageSize).limit(pageSize).all()
    return PaginatedResponse(
        results=[_thing_for_row(item) for item in items],
        pagination=PaginationMeta(
            total_items=total_items,
            total_pages=total_pages,
            current_page=page,
            page_size=pageSize,
            has_next=page < total_pages,
            has_prev=page > 1,
        ),
    )

@router.get("/{thing_id}")
async def get_pipeline(thing_id: str, db: Session = Depends(get_db)) -> Dict[str, Any]:
    return await _current_thing(_get_pipeline_or_404(db, thing_id))

@router.delete("/{thing_id}", status_code=204)
async def delete_pipeline(thing_id: str, db: Session = Depends(get_db)) -> Response:
    db_pipeline = _get_pipeline_or_404(db, thing_id)

    # CronJob, then Thing, then row: if a step fails the row stays so the delete can be retried
    try:
        k8s_service.delete_cronjob(pipeline_k8s_name(db_pipeline.name))
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"K8s Error: {str(e)}")
    try:
        await wot_service.delete_thing(pipeline_thing_id(db_pipeline.name))
    except WotError as e:
        raise HTTPException(status_code=502, detail=str(e))

    try:
        db.delete(db_pipeline)
        db.commit()
    except SQLAlchemyError as e:
        db.rollback()
        logger.exception("Could not delete the row of pipeline %s", thing_id)
        raise HTTPException(status_code=500, detail=f"Database Error: {str(e)}")
    return Response(status_code=204)

@router.patch("/{thing_id}")
async def update_status(thing_id: str, status_update: schemas.PipelineUpdate, db: Session = Depends(get_db)) -> Dict[str, Any]:
    db_pipeline = _get_pipeline_or_404(db, thing_id)

    if status_update.status not in ["active", "paused"]:
        raise HTTPException(status_code=400, detail="Status must be 'active' or 'paused'")

    # Read the stored Thing first: it may hold links, rules or subscriptions that must survive the update
    pipeline_id = pipeline_thing_id(db_pipeline.name)
    try:
        previous_thing = await wot_service.get_thing(pipeline_id)
    except WotError as e:
        raise HTTPException(status_code=502, detail=str(e))
    # Old pipelines have no Thing yet: the save_thing upsert gives them the one built from the row
    new_thing = (
        with_status(previous_thing, status_update.status)
        if previous_thing is not None
        else _thing_for_row(db_pipeline, status_update.status)
    )

    # CronJob, then Thing, then row
    k8s_name = pipeline_k8s_name(db_pipeline.name)
    previous_suspend = db_pipeline.status == "paused"

    async def undo_thing() -> None:
        if previous_thing is not None:
            await _restore_thing(previous_thing)
        else:
            await _discard_thing(pipeline_id)

    try:
        k8s_service.suspend_cronjob(k8s_name, suspend=(status_update.status == "paused"))
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"K8s Error: {str(e)}")

    try:
        await wot_service.save_thing(new_thing)
    except WotError as e:
        # A timeout may still have saved the new status, so the Thing is restored too
        _restore_cronjob_suspend(k8s_name, previous_suspend)
        await undo_thing()
        raise HTTPException(status_code=502, detail=str(e))

    try:
        db_pipeline.status = status_update.status
        db.commit()
    except SQLAlchemyError as e:
        db.rollback()
        _restore_cronjob_suspend(k8s_name, previous_suspend)
        await undo_thing()
        logger.exception("Could not save status of pipeline %s", pipeline_id)
        raise HTTPException(status_code=500, detail=f"Database Error: {str(e)}")
    return merge_thing(new_thing, _thing_for_row(db_pipeline))

@router.post("/{thing_id}/runs")
async def start_run(thing_id: str, db: Session = Depends(get_db)):
    db_pipeline = _get_pipeline_or_404(db, thing_id)

    k8s_name = pipeline_k8s_name(db_pipeline.name)
    try:
        job = k8s_service.trigger_job(k8s_name)
        return {"message": "Job triggered", "job_name": job.metadata.name}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/{thing_id}/runs")
async def list_runs(thing_id: str, db: Session = Depends(get_db)):
    db_pipeline = _get_pipeline_or_404(db, thing_id)

    k8s_name = pipeline_k8s_name(db_pipeline.name)
    try:
        return k8s_service.get_job_executions(k8s_name)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"K8s Error: {str(e)}")
