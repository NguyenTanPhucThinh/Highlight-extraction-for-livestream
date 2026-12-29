export type ChannelLiveStatus = 'OFFLINE' | 'LIVE' | 'RECORDING' | 'ERROR';
export type SessionSourceMode = 'live' | 'replay';
export type SessionStatus = 'RECORDING' | 'STREAMING' | 'FINALIZING' | 'READY' | 'PARTIAL' | 'FAILED';
export type WsStatus = 'CONNECTED' | 'DEGRADED' | 'REPLAY' | 'DISCONNECTED';
export type SeedStatus = 'PENDING' | 'EXPANDED' | 'SKIPPED_COVERED' | 'DROPPED_SHORT';
export type ExpansionMode = 'learned' | 'fixed';
export type ClipCutStatus = 'READY' | 'FAILED';
export type ClipVlmStatus = 'PENDING' | 'READY' | 'FAILED';

export interface ChannelSummary {
  channel_id: string;
  unique_id: string;
  display_name: string | null;
  enabled: boolean;
  live_status: ChannelLiveStatus;
  poll_interval_sec: number;
  active_session_id: string | null;
  lease_owner: string | null;
  lease_expires_at: string | null;
  last_checked_at: string | null;
  last_live_at: string | null;
  last_error: string | null;
  created_at: string;
  updated_at: string;
}

export interface ChannelCreatePayload {
  unique_id: string;
  display_name?: string;
  poll_interval_sec?: number;
  enabled?: boolean;
}

export interface ChannelUpdatePayload {
  display_name?: string | null;
  enabled?: boolean;
  poll_interval_sec?: number;
}

export interface SessionSummary {
  session_id: string;
  channel_id: string | null;
  unique_id: string | null;
  source_mode: SessionSourceMode;
  room_id: string | null;
  room_title: string | null;
  replay_source_ref: string | null;
  replay_speed: number | null;
  status: SessionStatus;
  ws_status: WsStatus;
  total_segments: number;
  processed_segments: number;
  processed_minutes: number;
  duration_sec: number | null;
  highlights_finalized: boolean;
  expected_clips: number | null;
  clip_count: number;
  seed_count: number;
  error_message: string | null;
  started_at: string;
  ended_at: string | null;
  updated_at: string;
  completed_at: string | null;
}

export interface TimelineFrame5s {
  frame_index: number;
  segment_index: number;
  start_sec: number;
  end_sec: number;
  has_image: boolean;
  has_chat: boolean;
  comments_count: number;
  sales_keywords_count: number;
  likes_count: number;
  gift_diamonds: number;
  shares_count: number;
  follows_count: number;
  joins_count: number;
  viewer_count: number;
  shopping_events_count: number;
  model2_score: number | null;
  is_positive: boolean;
}

export interface HighlightSeed {
  seed_id: string;
  run_start_frame: number;
  run_end_frame: number;
  seed_frame: number;
  seed_sec: number;
  run_frame_count: number;
  confidence: number;
  model_version: string;
  status: SeedStatus;
  created_at: string;
}

export interface ClipProductInfo {
  product_name: string | null;
  price_text: string | null;
  promo_text: string | null;
  product_confidence: number | null;
  best_frame_index: number | null;
  image_url: string | null;
}

export interface ClipSummary {
  clip_id: string;
  cut_status: ClipCutStatus;
  cut_error: string | null;
  cut_mode: string | null;
  actual_start_sec: number | null;
  actual_end_sec: number | null;
  duration_sec: number | null;
  file_size_bytes: number | null;
  cut_latency_ms: number | null;
  stream_url: string | null;
  download_url: string | null;
  vlm_status: ClipVlmStatus;
  vlm_model: string | null;
  vlm_latency_ms: number | null;
  vlm_error: string | null;
  product: ClipProductInfo | null;
}

export interface HighlightWithClip {
  highlight_id: string;
  rank: number;
  source_seed_id: string | null;
  start_sec: number;
  end_sec: number;
  confidence: number;
  expansion_mode: ExpansionMode;
  head_version: string;
  batch_seq: number;
  clip: ClipSummary | null;
}

export interface SessionDetail extends SessionSummary {
  frames_5s: TimelineFrame5s[];
  seeds: HighlightSeed[];
  highlights: HighlightWithClip[];
}

export interface ReplayPayload {
  source_path: string;
  events_path?: string;
  speed: '1x' | '4x' | 'max';
}

export interface ReplayLaunchResponse {
  session_id: string;
  channel_id: string | null;
  source_mode: 'replay';
  replay_source_ref: string;
  replay_speed: number | null;
  status: SessionStatus;
  ws_status: WsStatus;
  started_at: string;
}

export interface StageStats {
  p50: number;
  p95: number;
  avg: number;
  count: number;
}

export interface ModeStats {
  total_samples: number;
  stage_latency_ms: Record<string, StageStats>;
}

export interface Telemetry {
  window_minutes: number;
  active_sessions: number;
  completed_sessions: number;
  failed_sessions: number;
  watched_channels: number;
  live_channels: number;
  kafka_consumer_lag: number | null;
  kafka_lag_source: 'broker' | 'metrics_fallback' | 'unavailable';
  throughput_live_min_per_wall_min: number;
  stage_latency_ms: Record<string, StageStats>;
  deployment_mode_breakdown: Record<string, ModeStats>;
  generated_at: string;
}

export interface DependencyCheck {
  status: 'ok' | 'error';
  latency_ms: number | null;
  detail: string | null;
  mode?: string | null;
  model_version?: string | null;
}

export interface Health {
  status: 'ok' | 'degraded';
  dependencies: Record<string, DependencyCheck>;
}
