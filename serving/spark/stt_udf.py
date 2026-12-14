"""Download claim-checked chunks and transcribe them in bounded worker pools."""

import json
import logging
from collections.abc import Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from serving.common.config import Settings
from serving.common.events import AudioChunkEvent
from serving.common.storage import create_s3_client, parse_s3_uri
from serving.common.stt import STTProvider, STTRequest
from serving.stt.contracts import STTError, STTRetryableError
from serving.stt.factory import RetryingSTTProvider, create_stt_provider

from .transcript_merger import ChunkTranscript, align_chunk_segments

LOGGER = logging.getLogger(__name__)
MAX_EVENT_BYTES = 64 * 1024


def _parse_event(record: Mapping[str, Any] | str | bytes | None) -> AudioChunkEvent | None:
    try:
        if isinstance(record, Mapping):
            event = AudioChunkEvent.model_validate(record)
            if len(event.model_dump_json().encode()) <= MAX_EVENT_BYTES:
                return event
        elif isinstance(record, (str, bytes)):
            if len(record.encode() if isinstance(record, str) else record) <= MAX_EVENT_BYTES:
                return AudioChunkEvent.model_validate_json(record)
    except ValidationError:
        pass
    LOGGER.warning("Discarding invalid or oversized audio chunk event")
    return None


def _transcribe(event: AudioChunkEvent, settings: Settings, provider: STTProvider, storage: Any) -> ChunkTranscript:
    row = ChunkTranscript(
        event.job_id, event.chunk_index, event.total_chunks, event.is_last_chunk, event.chunk_start_sec,
        event.chunk_end_sec, event.overlap_sec, audio_minio_uri=event.audio_minio_uri,
    )
    bucket, key = parse_s3_uri(event.audio_minio_uri)
    try:
        with storage.get_object(Bucket=bucket, Key=key)["Body"] as body:
            media = body.read()
    except (ClientError, BotoCoreError, OSError):
        return replace(row, failed=True, error_code="CHUNK_DOWNLOAD_FAILED", error_message="Audio chunk unavailable")
    try:
        result = provider.transcribe(STTRequest(
            job_id=event.job_id, chunk_index=event.chunk_index, audio_bytes=media, language=settings.stt_language,
        ))
    except STTError as error:
        code = "STT_RETRIES_EXHAUSTED" if isinstance(error, STTRetryableError) else "STT_REJECTED"
        return replace(row, failed=True, error_code=code, error_message="Speech transcription failed")
    return replace(row, stt_latency_ms=result.latency_ms, segments=tuple(align_chunk_segments(
        event.job_id, event.chunk_index, event.chunk_start_sec, event.chunk_end_sec, result.segments,
    )))


def transcribe_chunk_records(
    records: Iterable[Mapping[str, Any]], *, settings: Settings, stt_provider: STTProvider | None = None,
    s3_client: Any | None = None, max_workers: int = 4,
) -> list[dict[str, Any]]:
    provider = (
        RetryingSTTProvider(stt_provider, max_retries=settings.stt_max_retries)
        if stt_provider is not None else create_stt_provider(settings)
    )
    storage = s3_client if s3_client is not None else create_s3_client(settings)
    try:
        events = (event for record in records if (event := _parse_event(record)) is not None)
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            results = pool.map(lambda event: _transcribe(event, settings, provider, storage), events)
            return [asdict(row) for row in results]
    finally:
        if s3_client is None:
            storage.close()


def make_stt_pandas_udf(settings_dict: Mapping[str, Any], max_workers: int = 4) -> Any:
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    @pandas_udf("string")
    def transcribe(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        settings = Settings.model_validate(settings_dict)
        provider = create_stt_provider(settings)
        storage = create_s3_client(settings)

        def process(record: str | bytes | None) -> str | None:
            event = _parse_event(record)
            if event is None:
                return None
            return json.dumps(asdict(_transcribe(event, settings, provider, storage)), ensure_ascii=False)

        try:
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                for batch in batches:
                    yield pd.Series(list(pool.map(process, batch)), dtype="object")
        finally:
            storage.close()

    return transcribe
