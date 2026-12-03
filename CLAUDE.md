# CLAUDE.md

## 1. What this project does

This is the inference pipelines service of OpenTwinsV2.
It runs machine learning models on live device data, on a schedule.

A **pipeline** says which inputs the model gets, which model to use, when to run, and which Kafka topics get the result. Inputs are Thing properties read live, **static inputs** (fixed values), both, or none.

1. A client creates a pipeline through the API.
2. The API checks that the Things and the model exist.
3. The API creates a Kubernetes CronJob, then the Thing of the pipeline, then saves the pipeline in the database (SQLite or PostgreSQL).
4. On each run, the CronJob starts a worker container.
5. The worker reads the Things (if any), adds the static inputs, asks Bentloy for a prediction, publishes it to Kafka and exits. It exits with code 1 on any failure.

| Path | Purpose |
|------|---------|
| `src/main.py` | Starts FastAPI, creates the tables and adds missing columns |
| `src/database.py` | Engine (SQLite or PostgreSQL) and `ensure_columns`, the startup step for new columns |
| `src/config.py` | Settings read from `.env` (including the database settings) |
| `src/api/v1/pipelines.py` | All endpoints and the creation flow |
| `src/models/` | Database tables |
| `src/schemas/` | Request and response formats |
| `src/services/k8s_service.py` | CronJobs and Jobs |
| `src/services/wot_service.py` | Reads, saves and deletes Things (shared with the worker) |
| `src/services/pipeline_thing.py` | Pure functions: pipeline <-> its Thing Description (API only) |
| `src/services/bentloy_service.py` | Finds and calls models (shared with the worker) |
| `src/services/kafka_service.py` | Placeholder: always accepts a topic |
| `worker/main.py` | One complete inference run (functions; importing it runs nothing) |
| `tests/` | pytest tests (`test_worker.py` covers the worker) |
| `README.md` | The single complete documentation (there is no `docs/` folder) |
| `requirements.txt`, `requirements-dev.txt` | API packages; dev adds the worker packages and pytest |
| `k8s/deployment.yaml`, `k8s/rbac.yaml` | Kubernetes deployment and permissions |
| `.dockerignore`, `worker/Dockerfile.dockerignore` | What each image build leaves out; the worker one is an allowlist |

Main tools: Python 3.12 (API image) and 3.11 (worker image), FastAPI, SQLAlchemy, Pydantic v2, httpx, Kubernetes client, kafka-python, CloudEvents.

## 2. Main design decisions

Reasons marked **(inferred)** come from reading the code, not from a written source.

* **API and worker are separate.** The API manages pipelines; short-lived workers run them. No worker uses resources between runs.
* **Kubernetes is the scheduler.** There is no scheduler inside the API. Schedules keep running if the API is down **(inferred)**.
* **Runs of the same CronJob never overlap.** It uses `concurrencyPolicy: Forbid`. Manual triggers are separate Jobs and can overlap.
* **A manual run copies the CronJob's job template.** It therefore uses the same configuration as a scheduled run.
* **Worker configuration is fixed in the CronJob until the pipeline is replaced.** It travels in environment variables inside the CronJob (`SOURCE_THINGS`, `STATIC_INPUTS`, `ML_MODEL`, `TARGET_EVENTS`, `KAFKA_BROKERS`, `THINGS_SERVICE_URL`, `BENTLOY_SERVICE_URL`). Later `.env` changes (and a new `WORKER_IMAGE`) do not reach existing pipelines until `PUT /pipelines/{thing_id}` rebuilds the CronJob. CronJobs made before static inputs existed have no `STATIC_INPUTS`: the worker treats that as `{}`.
* **Static inputs keep their JSON type.** `static_inputs` maps a model input name (same namespace as `mapping_key`) to text, boolean, integer or decimal. No coercion, no null, NaN or Infinity (422). A static key equal to a `mapping_key` is rejected on POST and PUT. They are stored in the table (`static_inputs`, NULL means `{}`), in the CronJob and in the pipeline Thing (`static_inputs` const property, optional in the request). A pipeline may have only Things, only static inputs, both or none.
* **A new column needs a startup step.** `create_all` does not add columns to existing tables: `ensure_columns` in `src/database.py` does, safely on every start.
* **The worker has no database access.** It only needs its environment variables.
* **Kubernetes holds the execution history.** Finished Jobs are deleted after 60 seconds, so history is short.
* **Shared services receive their URL in the constructor.** From `src/`, `worker/Dockerfile` copies only `wot_service.py` and `bentloy_service.py` (plus the package `__init__.py` files). They must never import `src.config` or other API code.
* **Thing values reach the model unconverted.** Model preprocessing converts them. Missing values are sent as `None`, never as invented numbers.
* **Model names must match exactly.** Bentloy searches by partial name, so `get_model` checks every page for the exact name.
* **Bentloy errors are not "not found".** `get_model` returns `None` only when discovery works and no model has the exact name; every other problem (network, timeout, non-2xx, invalid JSON, unexpected shape, pages exhausted) raises `BentloyError`, and so does a failed prediction. In the API `BentloyError` becomes HTTP 502 (addresses in the text of Bentloy are replaced); a missing model becomes 404.
* **A failed run exits with code 1 and is never reported as success.** Bentloy failures, empty or malformed predictions, no `*_predictions` key, invalid configuration, missing brokers (when there are target events) and any Kafka failure exit 1. For Kafka the worker tries every topic, waits for every send, closes the producer and logs each failure. Zero target events is allowed: the worker runs the inference and succeeds without opening Kafka. Kubernetes retries a failed Job (`backoffLimit` 4), which can republish to topics that already got the result with a new event id.
* **Workers do not log addresses.** No broker or service URLs, and no full Thing state.
* **Results are CloudEvents v1.0 in structured mode.** `data` contains `outputs` and `inputs`.
* **Lists are paginated.** They return `results` and `pagination`, the same format as dflow. Pages start at 1. `results` are TDs.
* **The API speaks Thing Descriptions, like OpenTwins `/connections`.** `POST /pipelines` takes a TD (required: `id`, `title`, and the `const` of `cron_expression`, `ml_model`, `target_events`; the id must match the title) and returns the TD that was saved. The body may carry extra content (links, rules, subscriptions, other properties, extra `@type`/`@context` values): it is saved with the Thing, never in the database, and returned. GET one and the PATCH response are the stored Thing with the row's configuration merged on top (`merge_thing`; 502 if the Things service fails; the Thing built from the row if none is stored). The list is built from rows only (no Things call, no extra content). A 400 from Things on save is `WotRejectedError` and becomes 422 on POST/PUT. DELETE answers 204. `PipelineCreate` is only the internal validated configuration. There is no `/import`, no `cron` alias and no numeric id or `thing_id` field.
* **The path id is the Thing id.** `{thing_id}` is `urn:inference-pipelines:<k8s_name>`, plain or percent-encoded. `_get_pipeline_or_404` finds the row by name with the `pipeline_k8s_name` rule; anything else (including an old numeric id) is 404.
* **`PUT /pipelines/{thing_id}` creates or replaces.** No row: the POST flow. Row: check Things and model, read the Thing, `replace_cronjob`, save the Thing (merged into the stored one), save the row; a later failure restores the CronJob (`restore_cronjob`) and the Thing exactly as read. A replace refreshes the worker image and service addresses from the current settings, so PUT is how an existing pipeline gets new settings. K8s 400/422 is 422; other K8s failures and a missing CronJob are 502.
* **Pausing keeps what people added to the Thing.** PATCH reads the stored Thing first (502 on failure, before any change) and saves a copy with only `properties.status.const` changed. Rollback restores exactly the Thing that was read, or deletes it if there was none.
* **Every pipeline has a Thing `urn:inference-pipelines:<k8s_name>`.** The id is derived from the name, so no column is needed. The TD holds the full configuration as `const` properties because the Things service drops unknown top-level fields. It never contains broker or service addresses. `POST /pipelines` receives such a TD.
* **Order of operations, with rollback.** Create: check the Thing id is free, CronJob, Thing, row (a failure deletes only what this request created). Pause/resume: CronJob, Thing, row (a failure restores the previous state). Delete: CronJob, Thing, row (a failure keeps the row so it can be retried). A 404 on Thing deletion is checked with `get_thing`, because Things also answers 404 on internal failures.
* **The database is SQLite on a persistent disk by default, PostgreSQL optionally.** `DB_BACKEND` (`sqlite` or `postgres`) picks it, with the same setting names as kmlops (`SQLITE_PATH`, `POSTGRES_*`). SQLite allows one API pod, so the Deployment uses `Recreate`, one replica and the `inference-pipelines-data` volume at `/data`. Nothing migrates between the two backends. `DATABASE_URL` no longer exists and is ignored with a warning.
* **Nested pipeline fields are JSON text columns.** This keeps a single table that works the same on SQLite and PostgreSQL **(inferred)**.

## 3. Development and Code Guidelines (Strict Rules)

### Documentation and Clarity
* **Self-Explanatory Code:** Names must reveal intent and use project terms (`fetch_thing_state`, not `get_data`).
* **Strategic Comments:** Explain the "why" of complex logic, not the "what".
* **Docstrings:** Use them for public classes, shared functions and non-obvious schemas.
* **Language:** Code, comments and documentation are in English.

### Best Practices (Clean Code)
* **Strong Typing:** Every new or changed function has type hints for parameters and return value. Use Pydantic models for API data instead of plain `dict`.
* **Robust Error Handling:** Handle timeouts, network failures and bad responses. Never use a bare `except`, and never hide a failure as success or as "not found".
* **Clear HTTP Errors:** 404 for missing items, 400/422 for bad input, 502 for failures of external services.
* **No Invented Data:** A missing input stays missing and is logged.
* **No Secrets:** Never hardcode or print credentials, private addresses or `.env` values. Add new settings to `src/config.py`, `.env.example` and the README.

### Coherent Separation of Concerns
* **Thin Endpoints:** Routers handle HTTP; calls to external systems belong in `src/services/`.
* **Logical Reuse (Not Forced):** Extract code only when it is reused or the file is too large to maintain.
* **Avoid Over-Engineering:** Do not create a file for every small function. A simple flow should be readable in one place.
* **Shared Code:** A new module used by the worker must also be copied in `worker/Dockerfile`, allowed in `worker/Dockerfile.dockerignore`, and its packages added to `worker/requirements.txt`.

### Compatibility
* Call out any change to API responses, worker environment variables, worker exit codes or Kafka messages. Other systems depend on them.
* Existing CronJobs keep their old environment variables, so a new worker must still accept them.

## 4. Testing and Commands

```powershell
pip install -r requirements-dev.txt   # API + worker packages + pytest (requirements.txt is the API only)
$env:PYTHONPATH = "."
pytest tests/
uvicorn src.main:app --port 8000 --reload
docker build -f worker/Dockerfile -t inference-pipelines-worker:latest .
```

* Build the worker from the repository root: its Dockerfile copies files from `src/`.
* Importing the API needs the required settings and a Kubernetes config, even in tests. `tests/conftest.py` sets the test environment (in-memory SQLite, no Postgres) before importing `src`.
* Every behaviour change needs a test. Mock Kubernetes, Things, Bentloy and Kafka.
* Patch the objects imported by the router, as `tests/conftest.py` does.
* pytest does not collect `dry_run_api.py` or `verify_logic.py`. They copy the logic, so they prove nothing about the real code.
* **Never touch real services without the user's explicit permission.** This covers state-changing API calls, `kubectl` changes, image pushes and Kafka messages. `.env` may point to a shared environment.

## 5. Working Agreement for Claude (Strict Rules)

### Working model: you are the lead

Every Claude session in this repository acts as the **lead**. You plan, decide and review; you delegate the hands-on work to the three project agents defined in `.claude/agents/`:

| Agent | Model | Use it for | Can modify files |
|-------|-------|-----------|------------------|
| `explorer` | Haiku | Searching code, usages and config; answering "where/how is X done?" | No (read-only) |
| `coder` | Sonnet | Features, fixes, refactors and tests, following sections 2, 3 and 4 | Yes |
| `tester` | Haiku | Running pytest and checking API or worker behaviour with mocked services | No project files (only temporary scripts) |

- Use **`explorer` instead of the built-in `Explore` agent** for any exploration that goes beyond reading one or two already-known files.
- Use **`coder`** for implementation work. Give it a precise brief: goal, files involved, expected behaviour, and constraints from this file.
- Use **`tester`** after any API or worker behaviour change, without asking first. Tell it what to check and what "correct" looks like.
- As the lead, **review what the agents return** (read the diff, check it respects sections 2, 3 and 4, check the test output) before reporting to the user. Agents' reports are not shown to the user: relay what matters.
- Small, trivial edits (a typo, one line) can be done directly without delegating.
- **Every agent must always read this `CLAUDE.md` before starting any task**, including `explorer`, `coder` and `tester`.

### Commits
* **Claude never commits** (nor pushes). The user makes every commit; Claude may only propose the commit message when asked.
* Commit messages must follow **Conventional Commits** and be written **in English** (e.g. `feat: add execution logs endpoint`, `fix: ...`, `refactor: ...`).
