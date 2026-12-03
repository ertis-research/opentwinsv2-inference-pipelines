# OpenTwinsV2 Inference Pipelines

The inference pipelines service of OpenTwinsV2. It runs machine learning models on live device data, on a schedule, and publishes each result to Kafka.

A **pipeline** says:

* which inputs the model gets: properties of Things (read live when the pipeline runs), fixed **static inputs**, both, or none;
* which model to use (a model deployed in Bentloy);
* when to run (a cron expression);
* which Kafka topics get the result.

Pipelines can also be run on demand, paused, resumed, deleted and copied through their Thing Description.

## Contents

* [Architecture](#architecture)
* [Requirements](#requirements)
* [Configuration](#configuration)
* [Pipeline store](#pipeline-store)
* [Run the API locally](#run-the-api-locally)
* [Tests](#tests)
* [Build the images](#build-the-images)
* [Deploy to Kubernetes](#deploy-to-kubernetes)
* [API reference](#api-reference)
* [Pipeline Thing and Copy a pipeline](#pipeline-thing-and-copy-a-pipeline)
* [What the worker does](#what-the-worker-does)
* [Kafka message format](#kafka-message-format)
* [Failures and retries](#failures-and-retries)
* [Troubleshooting](#troubleshooting)
* [Known limits](#known-limits)
* [Upgrading](#upgrading)

## Architecture

```
client --> API (FastAPI) --> Kubernetes CronJob --starts--> worker container
              |   |                                           |   |   |
              |   +--> Things service (pipeline Thing)        |   |   +--> Kafka (CloudEvents)
              +--> SQLite / PostgreSQL                        |   +------> Bentloy (prediction)
                                                              +----------> Things service (live values)
```

1. A client creates a pipeline through the API.
2. The API checks that the source Things and the model exist, creates the Kubernetes CronJob, saves the pipeline Thing in the Things service and saves the pipeline in its database.
3. On each run the CronJob starts a worker container. The worker reads the Things, asks Bentloy for a prediction, publishes it to Kafka and exits.

Design decisions:

* **API and worker are separate.** The API manages pipelines. Short-lived workers run them and use no resources between runs.
* **Kubernetes is the scheduler.** There is no scheduler inside the API.
* **Scheduled runs of the same pipeline never overlap** (`concurrencyPolicy: Forbid`). Manual runs are separate Jobs and can overlap with scheduled runs and with each other.
* **A manual run copies the job template of the CronJob**, so it uses the same configuration as a scheduled run.
* **The worker has no database access.** It only needs its environment variables.
* **Thing values reach the model unconverted.** Model preprocessing converts them. A missing value is sent as `null` (and logged), never as an invented number.
* **Model names must match exactly.** Bentloy searches by partial name, so the API checks every page of results for the exact name.
* **Results are CloudEvents v1.0** in structured mode.

Source layout:

| Path | Purpose |
|------|---------|
| `src/main.py` | Starts FastAPI, creates the tables and adds missing columns |
| `src/config.py` | Settings read from `.env` |
| `src/database.py` | Engine (SQLite or PostgreSQL) and the startup step that adds new columns |
| `src/api/v1/pipelines.py` | All endpoints and the creation flow |
| `src/models/` | Database table |
| `src/schemas/` | Thing Description request format and other API schemas |
| `src/services/k8s_service.py` | CronJobs and Jobs |
| `src/services/wot_service.py` | Things service client (shared with the worker) |
| `src/services/bentloy_service.py` | Bentloy client (shared with the worker; it never imports `src.config`) |
| `src/services/pipeline_thing.py` | Maps a pipeline to its Thing Description and back; finds the Thing id in paths |
| `src/services/kafka_service.py` | Placeholder: always accepts a topic |
| `worker/main.py` | One complete inference run |
| `k8s/` | `rbac.yaml` and `deployment.yaml` |
| `tests/` | pytest tests |

## Requirements

* Python 3.12 for the API image and 3.11 for the worker image (the Docker images). Local development works with Python 3.12.
* Docker, to build the two images.
* A Kubernetes cluster and `kubectl`. The API needs access to it even in local development (it reads your kubeconfig, or the in-cluster configuration when it runs in a pod).
* Apache Kafka brokers reachable from the worker pods.
* The Things service and Bentloy, reachable from both the API and the worker pods.
* Optional: a PostgreSQL server (see [Pipeline store](#pipeline-store)).

## Configuration

Settings are read from environment variables and from a `.env` file in the working directory. Copy `.env.example` to `.env` and edit it. Never commit `.env`.

| Variable | Description | Default |
| :--- | :--- | :--- |
| `KUBERNETES_NAMESPACE` | Namespace where the CronJobs and Jobs are created | (required) |
| `KAFKA_BROKERS` | Comma-separated Kafka brokers, handed to every worker | (required) |
| `THINGS_SERVICE_URL` | Base URL of the Things service | (required) |
| `BENTLOY_SERVICE_URL` | Base URL of Bentloy | (required) |
| `WORKER_IMAGE` | Image of the workers. In a cluster it must be a full registry path | `inference-pipelines-worker:latest` |
| `DB_BACKEND` | `sqlite` or `postgres` (case-insensitive) | `sqlite` |
| `SQLITE_PATH` | SQLite file (when `DB_BACKEND=sqlite`). `:memory:` keeps it in memory | `/data/inference-pipelines.db` |
| `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | PostgreSQL connection (required when `DB_BACKEND=postgres`) | |
| `POSTGRES_PORT` | PostgreSQL port (1-65535) | `5432` |

Blank values count as unset. `DATABASE_URL` no longer exists: if it is still set, the API logs a warning and ignores it. Unknown keys in `.env` are ignored. An invalid `DB_BACKEND` or a missing `POSTGRES_*` setting stops the startup with a message naming the setting (values are never printed).

**The worker configuration is fixed in the CronJob.** The API copies `WORKER_IMAGE`, `KAFKA_BROKERS`, `THINGS_SERVICE_URL` and `BENTLOY_SERVICE_URL` into the CronJob, together with the pipeline settings, when a pipeline is created or replaced. Changing `.env` later does not reach existing pipelines until you `PUT` them again (see [Create or modify a pipeline](#create-or-modify-a-pipeline)).

Environment variables of a worker (set by the API in the CronJob):

| Variable | Content |
| :--- | :--- |
| `SOURCE_THINGS` | JSON object: Thing id -> list of `{"property", "mapping_key"}` |
| `STATIC_INPUTS` | JSON object: model input name -> value (text, boolean, integer or decimal). Missing in CronJobs created before static inputs existed: it then means `{}` |
| `ML_MODEL` | Exact model name |
| `TARGET_EVENTS` | JSON array of `{"topic", "event_type"}` |
| `KAFKA_BROKERS` | Comma-separated brokers. Needed only when there is at least one target event |
| `THINGS_SERVICE_URL` | Needed only when at least one Thing property is read |
| `BENTLOY_SERVICE_URL` | Always needed |

## Pipeline store

The API keeps its pipelines in a SQL database, so they survive restarts. Choose the backend with `DB_BACKEND`:

* **`sqlite`** (default): a file at `SQLITE_PATH`. Locally, `.env.example` uses `./data/inference-pipelines.db` (the folder is created at startup and git-ignored). In Kubernetes, `k8s/deployment.yaml` mounts the `inference-pipelines-data` volume at `/data`. Without a volume (for example `docker run` without `-v`) the data is lost when the container is removed. Only one API replica can be used. SQLite waits up to 30 s for a lock.
* **`postgres`**: an external PostgreSQL server (the database must exist; the API creates its tables at startup). Use it to share the store or to run several replicas. In Kubernetes, create the optional `inference-pipelines-postgres` Secret, which the deployment loads automatically:

```bash
kubectl -n <YOUR_K8S_NAMESPACE> create secret generic inference-pipelines-postgres \
  --from-literal=DB_BACKEND=postgres \
  --from-literal=POSTGRES_HOST=<host> --from-literal=POSTGRES_DB=<db> \
  --from-literal=POSTGRES_USER=<user> --from-literal=POSTGRES_PASSWORD=<password>
```

Tables are created at startup with `create_all`. That does not add columns to a table that already exists, so a small startup step adds the columns introduced later (today only `static_inputs`, a nullable text column) when they are missing. It works on SQLite and PostgreSQL, can run on every start, and tolerates another replica adding the column at the same time. Rows created before the column existed have `NULL` there, which means "no static inputs". There are no other schema migrations. Nothing is copied automatically between SQLite and PostgreSQL: copy the rows yourself if you need to. The worker never touches the database.

## Run the API locally

```powershell
cp .env.example .env            # then edit it
pip install -r requirements.txt
$env:PYTHONPATH = "."
uvicorn src.main:app --port 8000 --reload
```

(In bash, use `export PYTHONPATH=.`.) The API needs a reachable Kubernetes configuration to start. The interactive documentation is at `http://localhost:8000/docs`.

Careful: with a real `.env` the API talks to the real cluster, Things service and Bentloy. Creating, pausing, triggering or deleting a pipeline changes them.

## Tests

```powershell
pip install -r requirements-dev.txt
$env:PYTHONPATH = "."
pytest tests/
```

`requirements-dev.txt` includes `requirements.txt`, `worker/requirements.txt` (the worker tests need `kafka-python` and `cloudevents`), `pytest` and `pytest-mock`. The tests mock Kubernetes, the Things service, Bentloy and Kafka, use an in-memory database and never contact the services in your `.env`. `tests/dry_run_api.py` and `tests/verify_logic.py` are not collected by pytest: they copy the logic instead of calling the real code.

## Build the images

Both images are built from the repository root, because the worker image copies files from `src/`.

```bash
# Worker image (python:3.11-slim). It contains worker/main.py and, from src/, only the Bentloy and Things clients.
docker build -f worker/Dockerfile -t <YOUR_REGISTRY>/<YOUR_PROJECT>/inference-pipelines-worker:latest .
docker push <YOUR_REGISTRY>/<YOUR_PROJECT>/inference-pipelines-worker:latest

# API image (python:3.12-slim, serves on port 8000)
docker build -t <YOUR_REGISTRY>/<YOUR_PROJECT>/inference-pipelines:latest .
docker push <YOUR_REGISTRY>/<YOUR_PROJECT>/inference-pipelines:latest
```

Set `WORKER_IMAGE` in `.env` to the full path of the worker image. The CronJobs use `imagePullPolicy: Always`, so the cluster must be able to pull the worker image from a registry: an image that exists only on your machine is not enough. A new module used by the worker must also be copied in `worker/Dockerfile`, allowed in `worker/Dockerfile.dockerignore` (it excludes everything else) and its packages added to `worker/requirements.txt`.

## Deploy to Kubernetes

Replace every `YOUR_...` value in `k8s/rbac.yaml` and `k8s/deployment.yaml` first. The namespace must be the same as `KUBERNETES_NAMESPACE` in `.env`. Apply in this order:

1. **Namespace and RBAC.** `k8s/rbac.yaml` creates the namespace, the `inference-pipelines-sa` service account and a binding that lets it manage CronJobs and Jobs (and read pods) in that namespace.

   ```bash
   kubectl apply -f k8s/rbac.yaml
   ```

2. **Secrets.**

   * The image pull secret `model-registry-creds`, which `k8s/deployment.yaml` uses to pull the API image:

     ```bash
     kubectl create secret docker-registry model-registry-creds \
       --docker-server=<YOUR_REGISTRY> --docker-username=<user> --docker-password=<password> \
       -n <YOUR_K8S_NAMESPACE>
     ```

   * The settings secret `inference-pipelines-config`, made from your `.env`:

     ```bash
     kubectl create secret generic inference-pipelines-config --from-env-file=.env -n <YOUR_K8S_NAMESPACE>
     ```

   * Optional: `inference-pipelines-postgres` (see [Pipeline store](#pipeline-store)).

   The workers are created by the API without any `imagePullSecrets` and run under the default service account of the namespace. If the worker image is in a private registry, attach the pull secret to that service account:

   ```bash
   kubectl patch serviceaccount default -n <YOUR_K8S_NAMESPACE> \
     -p '{"imagePullSecrets":[{"name":"model-registry-creds"}]}'
   ```

3. **Deployment.**

   ```bash
   kubectl apply -f k8s/deployment.yaml -n <YOUR_K8S_NAMESPACE>
   ```

   It creates the `inference-pipelines-data` volume claim (1 Gi), the `inference-pipelines` (one replica, `Recreate` strategy because the volume can be mounted by one pod only) and the `inference-pipelines-service` service (type `LoadBalancer`, port 8000). The deployment sets `SQLITE_PATH=/data/inference-pipelines.db` itself, whatever the secret says. Deleting the volume claim can delete the database.

4. **Check.**

   ```bash
   kubectl get pods -n <YOUR_K8S_NAMESPACE>
   kubectl get svc -n <YOUR_K8S_NAMESPACE>
   ```

## API reference

Base path: `/api/v1/pipelines`. There is no authentication. The API speaks **Thing Descriptions (TD)**, like OpenTwins `/connections`: you send a TD to create a pipeline and the responses with one pipeline are TDs (lists and runs have their own formats, below). Errors have the form `{"detail": ...}`. The interactive documentation (`/docs`) shows the exact schemas.

The id in the paths is the **Thing id** of the pipeline, `urn:inference-pipelines:<name>`, plain or percent-encoded (`urn%3Ainference-pipelines%3Amachine-temperature-monitor`, as `encodeURIComponent` writes it). There are no numeric ids: an unknown id, a Thing id of another service or an old numeric id answers 404.

| Method and path | Purpose |
|-----------------|---------|
| `POST /api/v1/pipelines` | Create a pipeline from a TD; answers with the saved TD |
| `GET /api/v1/pipelines` | List pipelines as TDs (paginated) |
| `GET /api/v1/pipelines/{thing_id}` | Get one pipeline as a TD (the stored Thing, links included) |
| `PUT /api/v1/pipelines/{thing_id}` | Create the pipeline, or replace its configuration if it exists |
| `DELETE /api/v1/pipelines/{thing_id}` | Delete a pipeline (204) |
| `PATCH /api/v1/pipelines/{thing_id}` | Pause or resume; answers with the TD |
| `POST /api/v1/pipelines/{thing_id}/runs` | Run once now |
| `GET /api/v1/pipelines/{thing_id}/runs` | Recent Jobs of the pipeline |
| `GET /` | Welcome message |

### Pipeline fields

A pipeline is a TD whose configuration is in `const` properties (see [Pipeline Thing and Copy a pipeline](#pipeline-thing-and-copy-a-pipeline)).

| Field of the TD | In requests | Notes |
|-----------------|-------------|-------|
| `id` | required | Must be `urn:inference-pipelines:<name>` for the `title` (422 otherwise) |
| `title` | required | The pipeline name. See name rules below |
| `properties.cron_expression.const` | required | Cron expression |
| `properties.ml_model.const` | required | Exact model name in Bentloy |
| `properties.target_events.const` | required (may be `[]`) | List of `{"topic", "event_type"}` |
| `properties.source_things.const` | optional, default `{}` | Thing id -> list of `{"property", "mapping_key"}`. `mapping_key` is the model input that gets the property value |
| `properties.static_inputs.const` | optional, default `{}` | Model input name -> fixed value |
| `properties.status.const` | optional, default `"active"` | `active` or `paused` |

Each property needs only its `const`. A property that is present must be valid: an explicit `null`, or a property without `const`, answers 422. Extra fields inside the six generated properties (`type`, `forms`, `observable`...) are ignored, and so are `description`, `actions` and `events`: the API builds them. **Everything else in the body is extra content and is saved** with the Thing (see [Extra content](#extra-content-links-rules-subscriptions)). Responses carry what was saved. Every malformed body (a plain configuration object, missing fields, wrong types, invalid JSON) answers 422; JSON nested too deeply to parse answers 400.

A pipeline may have Things, static inputs, both, or no inputs at all (the model is then called with `{}`). A pipeline with no target events runs the inference but publishes nothing.

**Static inputs.** The value is sent to the model exactly as written, with its JSON type: `"1"` stays text, `true` stays a boolean, `1` stays an integer, `1.5` a decimal. Allowed values are text, boolean, integer and decimal. `null`, `NaN`, `Infinity`, arrays and objects are rejected, and keys must not be empty (422). A static input name must not be the `mapping_key` of a Thing (422): a model input gets its value from one place only. The API does not check the names against the model.

**Names.** After lowercasing and replacing spaces with `-`, the title must be a valid Kubernetes name: lowercase letters, digits and `-`, starting and ending with a letter or digit, at most 52 characters. Otherwise 422. That name is the CronJob name, and the pipeline Thing id is `urn:inference-pipelines:<that name>`.

### Create a pipeline

`POST /api/v1/pipelines`

Checks, in order: every source Thing exists; the model exists (exact name); no Thing with the pipeline id exists; the CronJob can be created; the pipeline Thing is saved; the row is saved. If a later step fails, what the request created is deleted again. The answer is 200 with the full TD that was saved.

Minimal request (Things, static inputs and status are optional):

```json
{
  "id": "urn:inference-pipelines:daily-forecast",
  "title": "Daily Forecast",
  "properties": {
    "cron_expression": { "const": "0 6 * * *" },
    "ml_model": { "const": "forecast-v2" },
    "target_events": { "const": [ { "topic": "forecasts", "event_type": "io.example.forecast" } ] },
    "static_inputs": { "const": { "region": "north", "horizon_days": 7, "include_holidays": true, "confidence": 0.95 } }
  }
}
```

With Things and static inputs, paused:

```json
{
  "id": "urn:inference-pipelines:machine-temperature-monitor",
  "title": "Machine Temperature Monitor",
  "properties": {
    "cron_expression": { "const": "*/5 * * * *" },
    "ml_model": { "const": "temp-anomaly-v1" },
    "source_things": { "const": { "urn:dev:ops:sensor-01": [ { "property": "temperature", "mapping_key": "t1" } ] } },
    "static_inputs": { "const": { "shift": "night", "limit": 80 } },
    "target_events": { "const": [ { "topic": "alerts.temperature", "event_type": "io.example.anomaly" } ] },
    "status": { "const": "paused" }
  }
}
```

The response is the full TD (see the example in [Pipeline Thing and Copy a pipeline](#pipeline-thing-and-copy-a-pipeline)), with `id` `urn:inference-pipelines:machine-temperature-monitor`.

| Status | Meaning |
|--------|---------|
| 200 | Created; the body is the saved TD |
| 404 | A source Thing or the model does not exist |
| 409 | The pipeline Thing or the CronJob already exists |
| 422 | Invalid body: not a TD, invalid extra content (`links` not a list, extra property not an object, `NaN`), refused by the Things service (HTTP 400), missing or null required property, id that does not match the title, bad name, bad static input, a static input that repeats a `mapping_key` |
| 500 | Kubernetes error (for example an invalid cron expression, which the API does not check itself) or database error |
| 502 | The Things service or Bentloy failed (network error, timeout, error status, unusable answer) |

### Create or modify a pipeline

`PUT /api/v1/pipelines/{thing_id}`

Like `PUT /connections/{thingId}`. The body is the same TD as for `POST`, with the same validation (422). If the `id` in the body differs from the id in the path, the answer is 400.

* **No pipeline with that id:** exactly the creation flow of `POST` (same checks, compensation and status codes). The answer is 200 with the saved TD.
* **The pipeline exists:** its configuration is replaced. Source Things and the model are checked first, as for `POST`. An absent `source_things` or `static_inputs` means `{}`. An absent `status` keeps the current status; a present one is applied. The title may change only in ways that keep the same id (for example capitals); the new title is saved. The answer is 200 with exactly the Thing that was saved.

Order for an existing pipeline: check Things and model, read the stored Thing (502 if the Things service fails, nothing changed), replace the CronJob, save the Thing, save the row. The Thing saved is the stored one, then the extra content of the body (an extra top-level key in the body replaces the stored one, so `"links": []` removes the links; keys absent from the body are kept; extra properties are added or replaced; extra `@type` and `@context` values are added), then the generated content on top. Nothing else of the stored Thing is lost. A running Job is not touched; the next run uses the new configuration.

**PUT is how an existing pipeline gets new settings.** The CronJob is rebuilt from the current settings, so the worker image (`WORKER_IMAGE`) and the Kafka, Things and Bentloy addresses are refreshed too. To pick up a changed `.env`, `PUT` the pipeline again with its own TD.

| Status | Meaning |
|--------|---------|
| 200 | Created or replaced; the body is the TD |
| 400 | The id in the body differs from the path |
| 404, 409 | As for `POST` (when creating), and 404 for a missing source Thing or model |
| 422 | Invalid body, refused by the Things service (HTTP 400, after restoring the CronJob and the Thing), or Kubernetes rejected the configuration (for example an invalid cron expression); nothing was changed |
| 500 | Database error (the CronJob and the Thing are restored) |
| 502 | The Things service, Bentloy or Kubernetes failed (the CronJob and the Thing are restored). Also when the CronJob is missing: delete the pipeline and create it again |

If the Things service or the database fails after the CronJob was replaced, the old CronJob spec is put back and the Thing is saved back exactly as it was read (or deleted if there was none). These steps are best effort and logged.

### List pipelines

`GET /api/v1/pipelines?page=1&pageSize=10&search=temp`

* `page` starts at 1 (default 1).
* `pageSize` is 1 to 100 (default 10).
* `search` is a case-insensitive part of the name.
* Order is by creation. `results` are TDs built from the database rows, so the Things service is not called and they do not include `links` or other extra content (use `GET /{thing_id}` for the complete Thing). Out-of-range or invalid `page` and `pageSize` values answer 422; a page beyond the last returns empty `results`.

```json
{
  "results": [ { "id": "urn:inference-pipelines:machine-temperature-monitor", "title": "Machine Temperature Monitor", "...": "..." } ],
  "pagination": {
    "total_items": 1, "total_pages": 1, "current_page": 1,
    "page_size": 10, "has_next": false, "has_prev": false
  }
}
```

### Get, delete, pause, run and list runs

| Request | Success response | Other statuses |
|---------|------------------|----------------|
| `GET /{thing_id}` | 200, the stored Thing with the row's configuration on top, so links, rules and subscriptions are included; the Thing built from the row if none is stored | 404; 502 when the Things service fails (never a silently incomplete Thing) |
| `DELETE /{thing_id}` | 204, empty body | 404; 502 when Kubernetes or the Things service fails (the row is kept, so you can retry; the CronJob may already be gone); 500 database failure (the CronJob and the Thing are already gone; retry) |
| `PATCH /{thing_id}` with `{"status": "paused"}` or `{"status": "active"}` | 200, the updated TD | 400 invalid status; 404; 422 bad body; 502 Kubernetes or Things failure (changes are rolled back); 500 database failure (rolled back) |
| `POST /{thing_id}/runs` | 200, `{"message": "Job triggered", "job_name": "machine-temperature-monitor-manual-a1b2c3"}` | 404; 500 when the Job cannot be created |
| `GET /{thing_id}/runs` | 200, list of `{"name", "status", "start_time", "completion_time"}`, newest first (a Job that has not started goes first) | 404; 502 Kubernetes failure |

* Deleting removes the CronJob, then the pipeline Thing, then the row. A Thing that is already gone counts as deleted.
* Pausing first reads the stored pipeline Thing (502 if the Things service fails, before any change), then suspends the CronJob (no new scheduled runs), then saves a copy of the stored Thing with only `properties.status.const` changed, so links, rules and subscriptions added to the Thing are kept, then updates the row. If a step fails, the CronJob is restored and the Thing that was read is saved back exactly (or deleted if there was none). Resuming does the reverse. The response is the stored Thing with the row's configuration on top (links included). A run that has already started is not stopped. A pipeline made before pipeline Things existed gets its Thing the first time its status is changed.
* A manual trigger works whether the pipeline is active or paused. It creates a Job named `<cronjob name>-manual-<6 hex characters>` from the CronJob's job template. It does not wait for the run to finish.
* Runs are the Jobs in the namespace that belong to the pipeline (manual Jobs and Jobs created by the CronJob). `status` is `succeeded` if the Job reports a success, `failed` if it reports a failure, otherwise `running`. There is no endpoint for logs: use `kubectl logs`.

## Pipeline Thing and Copy a pipeline

Every pipeline has a Thing in the Things service, with id `urn:inference-pipelines:<name>` (the name lowercased, spaces replaced by `-`). Its Thing Description holds the full configuration as read-only `const` properties: `cron_expression`, `ml_model`, `source_things`, `static_inputs`, `target_events` and `status`. `static_inputs` is always written (an empty object when there are none). The Things service drops unknown top-level fields, which is why the configuration lives in `properties`. Broker and service addresses are never stored in it. `actions` (`trigger`, `pause`, `resume`) and `events` (one per `event_type`) are informative only and have no forms.

```json
{
  "@context": "https://www.w3.org/2022/wot/td/v1.1",
  "@type": "InferencePipeline",
  "id": "urn:inference-pipelines:machine-temperature-monitor",
  "title": "Machine Temperature Monitor",
  "description": "Runs the model temp-anomaly-v1 on schedule */5 * * * *.",
  "properties": {
    "cron_expression": { "type": "string", "readOnly": true, "const": "*/5 * * * *", "forms": [] },
    "ml_model": { "type": "string", "readOnly": true, "const": "temp-anomaly-v1", "forms": [] },
    "source_things": { "type": "object", "readOnly": true, "forms": [],
      "const": { "urn:dev:ops:sensor-01": [ { "property": "temperature", "mapping_key": "t1" } ] } },
    "static_inputs": { "type": "object", "readOnly": true, "const": { "shift": "night", "limit": 80 }, "forms": [] },
    "target_events": { "type": "array", "readOnly": true, "forms": [],
      "const": [ { "topic": "alerts.temperature", "event_type": "io.example.anomaly" } ] },
    "status": { "type": "string", "readOnly": true, "const": "active", "forms": [] }
  },
  "actions": { "trigger": {}, "pause": {}, "resume": {} },
  "events": { "io.example.anomaly": {} }
}
```

(`actions` and `events` are shortened here; each entry has a `title`, a `description` and empty `forms`.)

**Copy a pipeline.** The TD returned by `GET /{thing_id}` can be posted to `POST /api/v1/pipelines` as it is, for example to recreate a deleted pipeline: the result is the same pipeline, with the same status. To duplicate a pipeline, change both the `id` and the `title`. Rules:

* `id`, `title` and the properties `cron_expression`, `ml_model` and `target_events` (each with a `const`) are required. `source_things`, `static_inputs` and `status` are optional (`{}`, `{}` and `active`).
* The `id` must be `urn:inference-pipelines:<name>` for the `title`. Otherwise 422.
* Extra content is kept (see [Extra content](#extra-content-links-rules-subscriptions)), so a copy made from `GET /{thing_id}` is complete. A `null` extra, such as `"links": null` added by the Things service, counts as absent.
* Static input types survive the round trip (text, boolean, integer, decimal).

### Extra content (links, rules, subscriptions)

Everything in a posted TD that the API does not generate is saved with the Thing: extra top-level keys (`links`, `forms`, `security`, `otv2:rules`, `otv2:subscribedEvents`, `version`, `support`...), extra properties (any name other than the six generated ones), and extra `@type` and `@context` values (added to ours). A `null` extra counts as absent. The API generates `id`, `title`, `description`, `actions`, `events`, the six properties and our `@type` and `@context`; the same keys in a body are ignored. Rules:

* `links` must be a list, and an extra property must be an object (422 otherwise). `NaN` and `Infinity` at any depth of extra content are 422, because JSON cannot hold them.
* `POST` saves the extras plus the generated content and answers with what it saved (the Things service may add fields such as `"security": null`, which a later GET shows). `PUT` on an existing pipeline starts from the stored Thing (see [Create or modify a pipeline](#create-or-modify-a-pipeline)).
* If the Things service refuses the saved Thing (HTTP 400), `POST` and `PUT` answer 422 after the usual compensation. The message names no address and repeats no body of the Things service. Other Things failures stay 502.
* Extra content lives only in the Things service. The database row holds the configuration, so `GET /{thing_id}` reads the stored Thing, and the list (rows only) has no extra content.

Lifecycle: creating makes the CronJob, then the Thing, then the row (502 if the Things service fails, 500 if the database fails; the request's own changes are then deleted). If the Things service is unreachable, creating, pausing and deleting answer 502. Pausing or resuming takes about 11 seconds because the Things service is slow to update an existing Thing; the API waits up to 60 seconds for it.

## What the worker does

One run of `worker/main.py`:

1. Reads and checks its environment variables. Invalid JSON, a wrong shape, a static input that repeats a `mapping_key`, missing brokers (when there are target events) or a missing Bentloy URL: log the problem and exit with code 1, before calling anything.
2. Collects the inputs. For each Thing it reads the state once and takes each mapped property's `value`. A property or state that cannot be read is sent as `null` and logged. Then it adds the static inputs unchanged. With no source Things it does not call the Things service at all.
3. Asks Bentloy for a prediction (the model is looked up by exact name, then called). With no inputs, Bentloy is called with `{}`.
4. Takes the first prediction and keeps only the keys that end in `_predictions`, with that suffix removed from the end of the name (`anomaly_predictions` becomes `anomaly`). If the prediction is empty, is not an object, or has no such key, the run fails.
5. Publishes one CloudEvent per target event. With no target events it does not open Kafka and the run succeeds.
6. Logs "Worker finished successfully." and exits with code 0 only if everything succeeded.

The worker logs no broker or service addresses and not the full Thing state. Timeouts: Bentloy model list 30 s, prediction 60 s; Kafka confirmation 60 s per message.

## Kafka message format

Structured-mode CloudEvents v1.0: the Kafka header `content-type` is `application/cloudevents+json` and the body is the whole event as JSON. There is no message key. A real message built by the worker code:

```json
{
  "specversion": "1.0",
  "id": "0555066b-4994-4754-81c5-6d7884dacc60",
  "source": "urn:model:temp-anomaly-v1",
  "type": "io.example.anomaly",
  "datacontenttype": "application/json",
  "time": "2026-12-03T11:31:09.440720Z",
  "data": {
    "outputs": { "anomaly": 1, "score": 0.93 },
    "inputs": { "t1": 71.2, "shift": "night", "limit": 80 }
  }
}
```

* `type` is the `event_type` of the target event, `source` is `urn:model:<model name>`, `id` is new for every message.
* `data.outputs` are the prediction keys without the `_predictions` suffix; `data.inputs` are the exact inputs sent to the model (a missing Thing value is `null`).
* Every target event gets its own message on its topic.

## Failures and retries

The worker exits with code 1, and publishes nothing, when:

* the configuration is invalid (see above);
* Bentloy fails in any way: network error, timeout, an error status, invalid JSON, an unexpected answer, or the model is not found;
* the prediction is empty, malformed or has no `*_predictions` key.

For Kafka it tries every topic, waits for the broker to confirm each message, closes the producer, logs each failure (the topic and the error class) and exits with code 1 if any topic failed or Kafka could not be reached.

What Kubernetes does with a failed run (set in `src/services/k8s_service.py`):

* The pod uses `restartPolicy: OnFailure` and the Job has `backoffLimit: 4`: the failed container is restarted, with growing delays, up to 4 times. After that the Job is failed.
* **A retry repeats the whole run.** It reads the Things again, asks Bentloy again and publishes again to every topic, including the topics that already received the result in the failed attempt. The repeated message has a new event `id` and may hold different values. Consumers must tolerate duplicates.
* A scheduled run is not started while the previous run of the same CronJob is still running (`concurrencyPolicy: Forbid`). Manual runs are separate Jobs and can overlap.
* Finished Jobs are deleted after 60 seconds (`ttlSecondsAfterFinished: 60`), so Job history and pod logs of finished runs are short-lived.

## Troubleshooting

**Worker logs.** While a run is active or within 60 seconds after it ends:

```bash
kubectl logs -n <YOUR_K8S_NAMESPACE> -l pipeline=<cronjob name>
```

The CronJob name is the pipeline name lowercased with spaces replaced by `-`. Useful messages: `Invalid worker configuration: ...`, `Inference failed, nothing was published: ...`, `Could not connect to Kafka`, `Kafka did not confirm the result for topic [...]`, `The result was not published to N of M topics`.

| Problem | What to check |
|---------|---------------|
| `ImagePullBackOff` on a worker pod | The CronJob uses `imagePullPolicy: Always`: the worker image (`WORKER_IMAGE`) must be in a registry the cluster can pull from. For a private registry see the `imagePullSecrets` note in [Deploy to Kubernetes](#deploy-to-kubernetes) |
| `Kafka did not confirm ...` or `Could not connect to Kafka` | The brokers must be reachable from the worker pods. Test from a temporary pod, for example `kubectl run net-test -it --rm --image=busybox -n <YOUR_K8S_NAMESPACE> -- nc -zv <broker host> <port>`. Remember that the brokers were fixed when the pipeline was created or last replaced with `PUT` |
| `Inference failed ...` | The message names the cause (Bentloy unreachable, timeout, error status, model not found, empty prediction, no `*_predictions` key) |
| Create answers 502 | The Things service or Bentloy failed; the detail gives the cause without addresses |
| Create answers 404 | A source Thing or the model does not exist (the model name must match exactly) |
| Create answers 409 | A Thing `urn:inference-pipelines:<name>` or a CronJob with that name already exists |
| Create answers 500 `K8s Error` | The API's Kubernetes access or the CronJob spec (for example an invalid cron expression); see the API log |
| Pause (PATCH) or delete answers 502 | Kubernetes or the Things service failed. The row is kept; retry |
| API does not start | A required setting is missing (the error names it), or no Kubernetes configuration was found |
| SQLite `database is locked` | Run only one API replica on a SQLite file. Use PostgreSQL for more |

**Reset a pipeline store.** Delete the CronJobs of the pipelines (`kubectl delete cronjob <name> -n <YOUR_K8S_NAMESPACE>`), delete their `urn:inference-pipelines:<name>` Things in the Things service, then delete the SQLite file or empty the PostgreSQL table. Restart the API.

## Known limits

* **No authentication or authorization.** Anyone who can reach the API can create, run and delete pipelines. CORS allows every origin.
* **History is short.** Finished Jobs and their pods (and logs) are deleted 60 seconds after they end. There is no log endpoint and no stored execution history.
* **Pausing or resuming takes about 11 seconds** because the Things service is slow to update an existing Thing.
* **The worker configuration is fixed until the pipeline is replaced.** Pipeline settings and the Kafka and service addresses are copied into the CronJob. To change a pipeline, `PUT` its TD (see [Create or modify a pipeline](#create-or-modify-a-pipeline)); `PATCH` changes only the status.
* **Deleting the pipeline Thing by hand does not delete the pipeline.** The CronJob keeps running and the row stays. Delete pipelines through the API. The Thing is only recreated when the status is changed. GET answers from the database, so it does not show changes made to the Thing by hand (links, rules); they are kept when the status changes.
* **Retries can duplicate messages** (see [Failures and retries](#failures-and-retries)).
* **Topics, Thing properties and static input names are not checked.** The API checks that the Things and the model exist, but not that a property exists, that a Kafka topic exists (`kafka_service` always accepts) or that the model has an input with that name.
* **SQLite means one API replica.**
* **The cron expression is not checked by the API.** Kubernetes rejects an invalid one and the API answers 500. The CronJob sets no time zone.

## Upgrading

* **The API speaks Thing Descriptions.** `POST /api/v1/pipelines` now takes a TD (see [Create a pipeline](#create-a-pipeline)) and the plain configuration body (`name`, `cron`, `cron_expression`...) answers 422. `POST /api/v1/pipelines/import` and the `cron` alias are removed. Responses are TDs: the fields `name`, `cron`, `id` (a number) and `thing_id` no longer exist; the TD `id` is the Thing id. A TD from an earlier `/import` can be posted to `POST /api/v1/pipelines` unchanged.
* **Paths use the Thing id.** `/{thing_id}` replaces the numeric `/{id}` in every path (`GET`, `DELETE`, `PATCH`, `/runs`). Old numeric ids answer 404. `DELETE` answers 204 with an empty body instead of `{"message": "Pipeline deleted"}`; `PATCH` answers with the TD instead of `{"status": ...}`. The list keeps `results` and `pagination`, but each result is a TD. The database table is unchanged.
* **New `PUT` endpoint.** `PUT /{thing_id}` creates or replaces a pipeline, and it is how existing pipelines get a new worker image or new addresses. The API needs the RBAC permissions to get and update CronJobs (`k8s/rbac.yaml` already allows them).
* **Extra content is saved and returned.** Fields that earlier versions ignored (`links`, rules, subscriptions, other properties) are now saved with the Thing. `GET /{thing_id}` and the `PATCH` response read the stored Thing (an extra Things call; 502 if it fails), so they include that content; the list does not. A copy made from `GET /{thing_id}` is complete.
* **Status changes keep the stored Thing.** Links, rules and subscriptions added to a pipeline Thing are no longer lost when pausing or resuming.
* **Static inputs.** The API adds the nullable `static_inputs` column to an existing database at startup. Existing pipelines list with `static_inputs` `{}` in their TD.
* **Existing CronJobs** keep their old environment variables and have no `STATIC_INPUTS`: the new worker treats that as none. Only CronJobs created after the upgrade carry `STATIC_INPUTS`, so pipelines with static inputs need the new worker image.
* **Worker exit codes changed.** Earlier workers could log "finished successfully" and exit with 0 after a Bentloy or Kafka failure. Now those runs exit with 1 and Kubernetes retries them.
* **Pipeline Thing Descriptions** made before static inputs existed can still be posted (they do not have the property).
