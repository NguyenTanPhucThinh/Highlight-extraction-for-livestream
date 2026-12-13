# Livestream Highlight Serving

The serving stack processes recorded livestream uploads in parallel.
MinIO stores video, audio chunks, and clips, while Kafka carries only claim-check JSON references to those objects.
Spark processes chunks through the speech-to-text and model inference interfaces, and PostgreSQL stores job state, highlights, clips, and metrics.
The clip cutter produces unedited clips for playback or download through the FastAPI and React workspace.

- `common/` contains shared settings, event and inference models, and database, storage, and messaging helpers.
- `db/schema.sql` defines the PostgreSQL schema used by Docker and Python callers.
- `docker-compose.yml` declares the core infrastructure and opt-in application profiles.
- `requirements.txt` and `requirements-dev.txt` pin the lightweight Python 3.11 runtime and test tools.

## Start Core Infrastructure

Run these commands from the repository root with Docker Compose 2.24 or newer.
Reserve at least 8 GiB of free RAM for the eventual full stack, per the [laptop sizing runbook](../docs/runbooks/local-docker-setup.md).

```sh
cp -n .env.example .env
docker compose --env-file .env -f serving/docker-compose.yml up -d
docker compose --env-file .env -f serving/docker-compose.yml ps -a
```

PostgreSQL, MinIO, the Kafka KRaft broker, and one Spark master and worker start without an application build.
Expect `minio-init` and `kafka-init` to exit successfully after configuring the bucket and creating the five topics.
Local connections use `localhost:5432` for PostgreSQL, `localhost:9000` for MinIO S3, `localhost:9001` for the MinIO console, `127.0.0.1:29092` for Kafka, and `localhost:8080` for the Spark master UI.
Containers use the internal service names instead.
For direct browser uploads, keep `MINIO_PUBLIC_ENDPOINT` set to the browser-reachable URL and include the web page's origin in `CORS_ORIGINS`.
The bundled MinIO server uses `MINIO_API_CORS_ALLOW_ORIGIN` for browser CORS, while the S3 helper also supports bucket-level CORS on compatible endpoints.
Keep `.env` private and use the example credentials only for local development.
Stop infrastructure with `docker compose --env-file .env -f serving/docker-compose.yml down` to retain its data volumes.

## Direct Upload Lifecycle (Task 02)

Bootstrap manages the `expire-unconfirmed-uploads` rule without replacing unrelated bucket rules.
It expires objects under `uploads/` after one day only when they have the `upload_state=unconfirmed` tag.
The storage server applies expiration asynchronously, not at an exact wall-clock deadline.
When issuing an upload URL, the API must sign `PutObject` with `Tagging=unconfirmed_upload_tagging()` and `IfNoneMatch="*"`.
Return both signed headers to the browser, which must send `x-amz-tagging: upload_state=unconfirmed` and `If-None-Match: *` on its PUT.
The conditional PUT prevents a reused upload URL from overwriting or re-tagging a confirmed original.
The API completion handler owns confirmation: verify the stored object and its size, call `mark_upload_confirmed()` to remove the marker, and only then acknowledge completion and publish the upload event.
Marker removal is retry-safe, preserves other tags, and must succeed before the upload is treated as confirmed.
Confirmed originals are outside the one-day rule and follow their separate retention policy.

## Application Profiles

The `app` profile declares API, ingest, model service, Spark streaming, and cutter build targets.
The `web` profile declares the React workspace build target.
To run the implemented API and ingest targets with their dependencies, use `docker compose --env-file .env -f serving/docker-compose.yml up -d --build api ingest`.
Set `INGEST_MAX_WORKERS` in the Compose environment to change the default of two concurrent ingest jobs.
The example configuration uses mock speech-to-text and inference and does not require commercial credentials or model weights.
Start every service with `docker compose --env-file .env -f serving/docker-compose.yml --profile app --profile web up -d --build`.

Host bindings are loopback-only and configurable independently of container ports.
Set these variables in the shell or the Compose `--env-file` when defaults conflict with another project:

| Variable | Default |
| --- | --- |
| `POSTGRES_HOST_PORT` | `5432` |
| `MINIO_HOST_PORT` | `9000` |
| `MINIO_CONSOLE_HOST_PORT` | `9001` |
| `KAFKA_HOST_PORT` | `29092` |
| `SPARK_UI_HOST_PORT` | `8080` |
| `MODEL_SERVICE_HOST_PORT` | `8001` |
| `API_HOST_PORT` | `8000` |
| `WEB_HOST_PORT` | `5173` |

Keep `MINIO_PUBLIC_ENDPOINT` aligned with `MINIO_HOST_PORT`, `VITE_API_BASE_URL` aligned with `API_HOST_PORT`, and `CORS_ORIGINS` aligned with the browser's web origin.
Kafka's host advertised listener follows `KAFKA_HOST_PORT` automatically.
Internal service addresses continue to use container ports.
The Spark worker and streaming driver share the checkpoint volume so state survives worker container recreation.

For an isolated mock-STT run that exercises Spark's HTTP model-service boundary, use:

```sh
export COMPOSE_PROJECT_NAME=highlight-e2e-task07
export MINIO_HOST_PORT=19000 MINIO_CONSOLE_HOST_PORT=19001 SPARK_UI_HOST_PORT=18080
export MINIO_PUBLIC_ENDPOINT=http://localhost:19000
export STT_PROVIDER=mock MODEL_INFERENCE_MODE=http MODEL_SERVICE_URL=http://model-service:8001
docker compose --env-file .env.example -f serving/docker-compose.yml --profile app --profile web up -d --build
python scripts/e2e_docker_smoke.py --video-path /path/to/recorded.mp4
RUN_DOCKER_E2E=1 pytest -v tests/e2e/test_docker_stack.py
docker compose --env-file .env.example -f serving/docker-compose.yml --profile app --profile web down --volumes --remove-orphans
```

`MODEL_INFERENCE_MODE=http` in the shell selects HTTP inference for Spark, while the model service reads its predictor configuration from `.env.example` and optional `.env`.
Leave the model service in mock mode for this credential-free check.
The smoke runner checks health, signed direct upload, live SSE completion, highlights, ranged playback, FFprobe-verified downloads, stage telemetry, and web route HTTP responses.
Override endpoints with `--api-url`, `--model-url`, and `--web-url`, or `E2E_API_URL`, `E2E_MODEL_URL`, and `E2E_WEB_URL`.
Set `E2E_VIDEO_PATH` to reuse a local video; otherwise the opt-in pytest test generates a temporary 45-second synthetic MP4.
The standalone runner requires `--video-path` or `E2E_VIDEO_PATH` and accepts health/job deadlines and a polling interval in seconds.
An empty `--web-url` skips web checks when only the app profile is running.
FFmpeg and FFprobe must be available on the host for live verification.
The smoke runner creates jobs in the selected workspace; use an isolated Compose project and tear it down afterward to remove test data.
Ordinary `pytest` skips the Docker test unless `RUN_DOCKER_E2E=1`.

## Verify Locally

Use a Python 3.11 virtual environment and run the checks from the repository root.

```sh
uv pip install --python python -r serving/requirements.txt -r serving/requirements-dev.txt
python -m compileall -q scripts tests crawler serving
ruff check --select E9,F63,F7,F82 .
ruff check scripts tests serving
python -m unittest -v scripts/test_check_guardrails.py
python scripts/check_guardrails.py
yamllint .
pytest -v
docker compose --env-file .env.example -f serving/docker-compose.yml config --quiet
```
