import type { Health, JobDetail, Telemetry } from '../shared/api/types';

export const jobId = '36ba57d8-c2d6-4331-8095-d070a56420b6';
const timestamp = '2026-12-06T10:00:00Z';
const clipPath = '/api/v1/clips/5867182b-b2ad-439f-8c73-3080fe04a188';

export const job: JobDetail = {
  job_id: jobId, source_filename: 'Livestream offers.mp4', status: 'STREAMING', duration_sec: 145,
  created_at: timestamp, updated_at: timestamp, completed_at: null, file_size_bytes: 100_000, error_message: null,
  total_chunks: 5, processed_chunks: 2, clip_count: 1, highlights_finalized: false,
  highlights: [
    { highlight_id: 'first', rank: 1, start_sec: 12, end_sec: 25, confidence: 0.93, label: 'Limited-time offer',
      model_version: 'demo-1', batch_seq: 1, clip: { clip_id: clipPath.split('/').at(-1)!, cut_mode: 'stream_copy',
        actual_start_sec: 10, actual_end_sec: 25, duration_sec: 15, file_size_bytes: 125_000, cut_latency_ms: 90,
        stream_url: `${clipPath}/stream`, download_url: `${clipPath}/download` } },
    { highlight_id: 'second', rank: 2, start_sec: 83, end_sec: 96, confidence: 0.85, label: 'Product demonstration',
      model_version: 'demo-1', batch_seq: 2, clip: null },
  ],
  transcript_segments: [
    { segment_index: 0, chunk_index: 0, start_sec: 13, end_sec: 18, text: 'Ưu đãi hôm nay dành cho mọi người.', confidence: 0.99 },
    { segment_index: 1, chunk_index: 2, start_sec: 88, end_sec: 93, text: 'Let me demonstrate the product.', confidence: null },
  ],
};

const stages = {
  ingest_chunk: { p50: 140, p95: 220, avg: 160, count: 8 }, stt_api: { p50: 420, p95: 630, avg: 475, count: 8 },
  model_predict: { p50: 65, p95: 102, avg: 77, count: 8 }, spark_microbatch: { p50: 730, p95: 990, avg: 800, count: 8 },
  clip_cut: { p50: 115, p95: 160, avg: 125, count: 8 }, end_to_end: { p50: 1330, p95: 1840, avg: 1620, count: 8 },
};

export const telemetry: Telemetry = {
  window_minutes: 60, active_jobs: 2, completed_jobs: 3, failed_jobs: 0, kafka_consumer_lag: 4,
  kafka_lag_source: 'metrics_fallback', throughput_audio_min_per_wall_min: 2.7, generated_at: timestamp,
  stage_latency_ms: stages, deployment_mode_breakdown: {
    served_ai: { total_samples: 48, stage_latency_ms: stages },
    embedded_ai: { total_samples: 48, stage_latency_ms: Object.fromEntries(Object.entries(stages).map(([stage, stats]) =>
      [stage, { ...stats, avg: stats.avg * 1.2 }])) },
  },
};

const online = { status: 'ok', latency_ms: 5, detail: null } as const;
export const health: Health = {
  status: 'degraded', dependencies: { postgres: online, minio: online, model_service: online,
    kafka: { status: 'error', latency_ms: 12, detail: 'Unavailable' } },
};
