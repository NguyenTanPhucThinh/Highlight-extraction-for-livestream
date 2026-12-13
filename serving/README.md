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
Enable the full `app` and `web` profiles only after the remaining Dockerfiles land.
The example configuration uses mock speech-to-text and inference and does not require commercial credentials or model weights.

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
