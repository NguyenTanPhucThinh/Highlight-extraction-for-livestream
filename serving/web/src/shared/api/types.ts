export type JobStatus = 'UPLOADED' | 'CHUNKING' | 'STREAMING' | 'CUTTING' | 'READY' | 'FAILED';

export interface JobSummary {
  job_id: string; source_filename: string; status: JobStatus; created_at: string; updated_at: string;
  completed_at: string | null; duration_sec: number | null; file_size_bytes: number; error_message: string | null;
  total_chunks: number; processed_chunks: number; clip_count: number; highlights_finalized: boolean;
}

export interface Clip {
  clip_id: string; cut_mode: string; actual_start_sec: number; actual_end_sec: number; duration_sec: number;
  file_size_bytes: number; cut_latency_ms: number; stream_url: string; download_url: string;
}

export interface Highlight {
  highlight_id: string; rank: number; start_sec: number; end_sec: number; confidence: number;
  label: string; model_version: string; batch_seq: number; clip: Clip | null;
}

export interface Segment {
  segment_index: number; chunk_index: number; start_sec: number; end_sec: number; text: string; confidence: number | null;
}

export interface JobDetail extends JobSummary { highlights: Highlight[]; transcript_segments: Segment[] }

export interface UploadInstructions { job_id: string; upload_url: string; method: 'PUT'; required_headers: Record<string, string> }

export interface StageStats { p50: number; p95: number; avg: number; count: number }
export interface ModeStats { total_samples: number; stage_latency_ms: Record<string, StageStats> }
export interface Telemetry {
  window_minutes: number; active_jobs: number; completed_jobs: number; failed_jobs: number;
  kafka_consumer_lag: number | null; kafka_lag_source: 'broker' | 'metrics_fallback' | 'unavailable';
  edge_consumer_lag?: number | null;
  throughput_audio_min_per_wall_min: number; stage_latency_ms: Record<string, StageStats>;
  deployment_mode_breakdown: Record<string, ModeStats>; generated_at: string;
}

export interface DependencyCheck { status: 'ok' | 'error'; latency_ms: number | null; detail: string | null }
export interface Health { status: 'ok' | 'degraded'; dependencies: Record<string, DependencyCheck> }
