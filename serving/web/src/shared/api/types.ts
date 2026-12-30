export type ChannelPriority = 'high' | 'normal' | 'low';
export type ChannelLiveStatus = 'OFFLINE' | 'LIVE' | 'RECORDING' | 'ERROR';
export type SessionSourceMode = 'live' | 'replay';
export type SessionStatus = 'RECORDING' | 'STREAMING' | 'FINALIZING' | 'READY' | 'PARTIAL' | 'FAILED';
export type WsStatus = 'CONNECTED' | 'DEGRADED' | 'REPLAY' | 'DISCONNECTED';
export type SeedStatus = 'PENDING' | 'EXPANDED' | 'SKIPPED_COVERED' | 'DROPPED_SHORT';
export type ExpansionMode = 'learned' | 'fixed';
export type ClipCutStatus = 'READY' | 'FAILED';
export type ClipVlmStatus = 'PENDING' | 'READY' | 'FAILED';
export type ClipReviewStatus = 'UNREVIEWED' | 'APPROVED' | 'REJECTED';
export type BulkConflictMode = 'skip' | 'update';
export type UploadFileRole = 'video' | 'events' | 'transcript' | 'metadata';
export type UploadStatus = 'INITIATED' | 'UPLOADING' | 'VALIDATING' | 'COMPLETED' | 'ABORTED' | 'FAILED' | 'EXPIRED';
export type ExportScope = 'selected' | 'session' | 'channel';
export type ExportStatus = 'PENDING' | 'BUILDING' | 'READY' | 'FAILED' | 'EXPIRED';
export type LibrarySortOrder = 'newest' | 'confidence' | 'duration' | 'rank';

export interface ChannelSummary {
  channel_id: string;
  unique_id: string;
  display_name: string | null;
  enabled: boolean;
  priority: ChannelPriority;
  group_name: string | null;
  skip_reason: string | null;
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
  priority?: ChannelPriority;
  group_name?: string | null;
  poll_interval_sec?: number;
  enabled?: boolean;
}

export interface ChannelUpdatePayload {
  display_name?: string | null;
  priority?: ChannelPriority;
  group_name?: string | null;
  enabled?: boolean;
  poll_interval_sec?: number;
}

export interface BulkChannelItem {
  unique_id: string;
  display_name?: string | null;
  priority?: ChannelPriority;
  group_name?: string | null;
  poll_interval_sec?: number;
  enabled?: boolean;
}

export interface BulkChannelsPayload {
  items: BulkChannelItem[];
  priority?: ChannelPriority;
  group_name?: string | null;
  poll_interval_sec?: number;
  enabled?: boolean;
  on_conflict?: BulkConflictMode;
}

export interface BulkChannelResult {
  input: string;
  unique_id: string | null;
  status: 'created' | 'updated' | 'skipped' | 'invalid';
  channel: ChannelSummary | null;
  error: string | null;
}

export interface BulkChannelsResponse {
  created_count: number;
  updated_count: number;
  skipped_count: number;
  invalid_count: number;
  results: BulkChannelResult[];
}

export interface CollectorSettings {
  max_concurrent_recordings: number;
  source: 'database' | 'env_default';
  updated_at: string | null;
}

export interface CollectorSettingsUpdatePayload {
  max_concurrent_recordings: number;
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

export interface HighlightEvidenceItem {
  source_type: string;
  timestamp_sec: number;
  quote: string;
  label: string | null;
}

export interface HighlightExplanation {
  highlight_type: string;
  summary: string;
  special_reason: string;
  call_to_action: string | null;
  evidence: HighlightEvidenceItem[];
  boundary_reason_start: string | null;
  boundary_reason_end: string | null;
  uncertainties: string[];
  confidence: number;
}

export interface ClipConfidenceBreakdown {
  seed_peak_score: number | null;
  seed_threshold: number;
  expansion_mode: ExpansionMode;
  product_confidence: number | null;
  rank: number;
  rank_reason: string;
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
  review_status: ClipReviewStatus;
  review_note: string | null;
  reviewed_at: string | null;
  product: ClipProductInfo | null;
  explanation: HighlightExplanation | null;
  confidence_breakdown?: ClipConfidenceBreakdown | null;
}

export interface ClipReviewPayload {
  review_status: ClipReviewStatus;
  review_note?: string | null;
}

export interface ClipReviewResponse {
  clip_id: string;
  review_status: ClipReviewStatus;
  review_note: string | null;
  reviewed_at: string;
}

export interface ClipRetryVlmResponse {
  clip_id: string;
  vlm_status: 'PENDING';
  queued: boolean;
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

export interface StageProgressCounts {
  completed: number;
  total: number;
  failed: number;
}

export interface SessionEngagementSummary {
  viewer_peak: number | null;
  likes_total: number | null;
  comments_total: number | null;
  gifts_total: number | null;
  shopping_events_total: number | null;
}

export interface RetryableItem {
  target_type: 'clip_vlm' | 'clip_cut' | 'dlq_item' | 'segment_stage';
  target_id: string;
  stage: string;
  error: string | null;
}

export interface SessionProgressResponse {
  session_id: string;
  status: SessionStatus;
  stages: Record<string, StageProgressCounts>;
  live_edge_lag_sec: number | null;
  throughput_live_min_per_wall_min: number;
  eta_sec: number | null;
  engagement_summary: SessionEngagementSummary;
  latest_error: string | null;
  retryable_items: RetryableItem[];
}

export interface UploadFilesSpec {
  video_filename: string;
  events_filename?: string | null;
  transcript_filename?: string | null;
  metadata_filename?: string | null;
}

export interface UploadInitPayload {
  channel_id?: string | null;
  total_bytes: number;
  chunk_size_bytes: number;
  files: UploadFilesSpec;
}

export interface UploadInitResponse {
  upload_id: string;
  channel_id: string | null;
  status: UploadStatus;
  chunk_size_bytes: number;
  total_parts: number;
  total_bytes: number;
  bytes_received: number;
  minio_prefix: string;
  expires_at: string;
}

export interface UploadPartResponse {
  upload_id: string;
  file_role: UploadFileRole;
  part_number: number;
  part_bytes: number;
  etag: string;
  bytes_received: number;
  total_bytes: number;
  status: UploadStatus;
}

export interface UploadStatusResponse {
  upload_id: string;
  channel_id: string | null;
  status: UploadStatus;
  bytes_received: number;
  total_bytes: number;
  received_parts: number[];
  sidecars_received: UploadFileRole[];
  session_id: string | null;
  error_message: string | null;
  expires_at: string;
  created_at: string;
  updated_at: string;
}

export interface UploadCompleteResponse {
  upload_id: string;
  status: UploadStatus;
  session_id: string;
}

export interface UploadAbortResponse {
  upload_id: string;
  status: UploadStatus;
  deleted_objects: number;
}

export interface ExportFilter {
  review_status?: ClipReviewStatus[] | null;
  vlm_status?: ClipVlmStatus[] | null;
  highlight_type?: string | null;
  min_confidence?: number | null;
  date_from?: string | null;
  date_to?: string | null;
}

export interface ExportCreatePayload {
  scope: ExportScope;
  session_id?: string | null;
  channel_id?: string | null;
  clip_ids?: string[];
  filter?: ExportFilter | null;
  include_thumbnails?: boolean;
  include_rejected?: boolean;
}

export interface ExportJobSummary {
  job_id: string;
  scope: ExportScope;
  status: ExportStatus;
  total_clips: number;
  processed_clips: number;
  file_size_bytes: number | null;
  include_thumbnails: boolean;
  include_rejected: boolean;
  download_url: string | null;
  error_message: string | null;
  expires_at: string | null;
  created_at: string;
}

export interface ExportDeleteResponse {
  job_id: string;
  deleted: boolean;
}

export interface LibraryChannelSummary {
  channel_id: string;
  unique_id: string;
  display_name: string | null;
  priority: ChannelPriority;
  group_name: string | null;
  live_status: ChannelLiveStatus;
  session_count: number;
  clip_count: number;
  approved_count: number;
  latest_session_id: string | null;
  latest_session_at: string | null;
}

export interface LibrarySessionSummary {
  session_id: string;
  channel_id: string | null;
  source_mode: SessionSourceMode;
  room_title: string | null;
  status: SessionStatus;
  started_at: string;
  duration_sec: number | null;
  clip_count: number;
  approved_count: number;
  cover_thumbnail_url: string | null;
  top_product_name: string | null;
}

export interface LibraryClipItem {
  clip_id: string;
  highlight_id: string;
  session_id: string;
  channel_id: string | null;
  unique_id: string | null;
  rank: number;
  start_sec: number;
  end_sec: number;
  duration_sec: number | null;
  confidence: number;
  expansion_mode: ExpansionMode;
  cut_status: ClipCutStatus;
  vlm_status: ClipVlmStatus;
  review_status: ClipReviewStatus;
  review_note: string | null;
  reviewed_at: string | null;
  stream_url: string | null;
  download_url: string | null;
  product: ClipProductInfo | null;
  explanation: HighlightExplanation | null;
  created_at: string;
}

export interface LibraryClipsPage {
  items: LibraryClipItem[];
  total: number;
  limit: number;
  offset: number;
}

export interface LibraryClipsQuery {
  channel_id?: string;
  session_id?: string;
  q?: string;
  review_status?: ClipReviewStatus;
  vlm_status?: ClipVlmStatus;
  highlight_type?: string;
  min_confidence?: number;
  date_from?: string;
  date_to?: string;
  sort?: LibrarySortOrder;
  limit?: number;
  offset?: number;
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

export interface ThroughputScope {
  window_minutes: number;
  active_sessions: number;
  completed_sessions: number;
  live_minutes_processed: number;
  unit: 'live_min_per_wall_min';
  explanation: string;
}

export interface StageLatencyGroups {
  per_stage_ms: Record<string, StageStats>;
  end_to_end_ms: Record<string, StageStats>;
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
  kafka_lag_reason?: string | null;
  throughput_live_min_per_wall_min: number;
  throughput_scope?: ThroughputScope | null;
  stage_latency_ms: Record<string, StageStats>;
  stage_latency_groups?: StageLatencyGroups | null;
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

export type OperatorHealthStatus = 'ok' | 'degraded' | 'error' | 'idle';
export type TraceEntityType = 'segment' | 'seed' | 'clip' | 'session';
export type TraceStatus = 'QUEUED' | 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'RETRYING' | 'SKIPPED';
export type OperatorLogLevel = 'info' | 'warn' | 'error';
export type OperatorRetryTargetType = 'clip_vlm' | 'clip_cut' | 'dlq_item' | 'segment_stage';

export interface DurationPercentiles {
  avg: number;
  p50: number;
  p95: number;
}

export interface DataflowNode {
  node_id: string;
  label: string;
  stage: string;
  status: OperatorHealthStatus;
  in_count: number;
  out_count: number;
  queue_depth: number;
  error_count: number;
  retry_count: number;
  wait_ms: DurationPercentiles;
  processing_ms: DurationPercentiles;
  p50_ms: number;
  p95_ms: number;
  last_item_at: string | null;
  worker_ids: string[];
  model_version: string | null;
}

export interface DataflowEdge {
  from: string;
  to: string;
  topic: string;
  lag: number | null;
}

export interface OperatorDataflowResponse {
  scope: 'global' | 'session';
  session_id: string | null;
  window_minutes: number;
  nodes: DataflowNode[];
  edges: DataflowEdge[];
  generated_at: string;
}

export interface OperatorDataflowQuery {
  session_id?: string;
  window_minutes?: number;
}

export interface TraceSpanItem {
  trace_id: number;
  session_id: string;
  entity_type: TraceEntityType;
  entity_id: string;
  stage: string;
  service_name: string;
  worker_id: string | null;
  status: TraceStatus;
  queued_at: string | null;
  started_at: string | null;
  finished_at: string | null;
  wait_ms: number | null;
  processing_ms: number | null;
  total_ms: number;
  retry_count: number;
  metadata_json: Record<string, unknown>;
  error_message: string | null;
}

export type LineageStepStatus =
  | 'SUCCEEDED'
  | 'FAILED'
  | 'RETRYING'
  | 'RUNNING'
  | 'PENDING'
  | 'SKIPPED'
  | 'MISSING';

export interface SessionsListQuery {
  status?: SessionStatus;
  limit?: number;
  offset?: number;
}

export interface SessionTraceResponse {
  session_id: string;
  has_trace_data: boolean;
  total: number;
  spans: TraceSpanItem[];
  has_more: boolean;
  limit: number;
  offset: number;
}

export interface SessionTraceStageSummary {
  stage: string;
  label: string;
  service_name: string;
  total_count: number;
  succeeded_count: number;
  failed_count: number;
  retrying_count: number;
  skipped_count: number;
  p50_ms: number;
  p95_ms: number;
  avg_ms: number;
  avg_wait_ms: number;
}

export interface SessionTraceHighlightSummary {
  highlight_id: string;
  clip_id: string | null;
  source_seed_id: string | null;
  rank: number;
  start_sec: number;
  end_sec: number;
  duration_sec: number;
  confidence: number;
  expansion_mode: ExpansionMode;
  cut_status: ClipCutStatus | null;
  vlm_status: ClipVlmStatus | null;
  product_name: string | null;
  price_text: string | null;
  promo_text: string | null;
  covered_segment_count: number;
  has_trace_data: boolean;
  failed_stage_count: number;
  total_processing_ms: number;
}

export interface SessionTraceSummaryResponse {
  session_id: string;
  has_trace_data: boolean;
  total_spans: number;
  stages: SessionTraceStageSummary[];
  highlights: SessionTraceHighlightSummary[];
}

export interface HighlightLineageSummary {
  highlight_id: string;
  clip_id: string;
  session_id: string;
  source_seed_id: string | null;
  rank: number;
  start_sec: number;
  end_sec: number;
  duration_sec: number;
  confidence: number;
  expansion_mode: ExpansionMode;
  head_version: string;
  cut_status: ClipCutStatus;
  vlm_status: ClipVlmStatus;
  product_name: string | null;
  price_text: string | null;
  promo_text: string | null;
  covered_segment_count: number;
  covered_segment_indices: number[];
  seed_frame: number | null;
  seed_sec: number | null;
}

export interface HighlightLineageStep {
  step_number: number;
  stage: string;
  label: string;
  service_name: string;
  entity_type: TraceEntityType;
  is_grouped: boolean;
  status: LineageStepStatus;
  total_spans: number;
  succeeded_count: number;
  failed_count: number;
  retrying_count: number;
  skipped_count: number;
  total_wait_ms: number;
  total_processing_ms: number;
  avg_processing_ms: number;
  p95_processing_ms: number;
  started_at: string | null;
  finished_at: string | null;
  worker_ids: string[];
  business_context: string;
  error_message: string | null;
  spans: TraceSpanItem[];
  has_more_spans: boolean;
}

export interface HighlightLineageResponse {
  session_id: string;
  clip_id: string;
  highlight_id: string;
  has_trace_data: boolean;
  segment_offset: number;
  segment_limit: number;
  highlight_summary: HighlightLineageSummary;
  steps: HighlightLineageStep[];
}

export interface OperatorTraceQuery {
  entity_type?: TraceEntityType;
  entity_id?: string;
  stage?: string;
  status?: TraceStatus;
  only_slow_or_failed?: boolean;
  q?: string;
  limit?: number;
  offset?: number;
}

export interface KafkaPartitionInfo {
  partition: number;
  low_offset: number;
  high_offset: number;
  message_count: number;
}

export interface KafkaConsumerGroupInfo {
  group_id: string;
  committed_offset: number | null;
  lag: number | null;
}

export interface KafkaTopicInfo {
  topic: string;
  status_reason: string;
  partitions: KafkaPartitionInfo[];
  total_messages: number;
  consumer_groups: KafkaConsumerGroupInfo[];
}

export interface SparkCheckpointLagInfo {
  source_topic: string;
  latest_batch_id: number | null;
  committed_offsets: Record<string, number>;
  estimated_lag: number | null;
  per_partition_lag: Record<string, number>;
  last_batch_at: string | null;
}

export interface DlqPreviewItem {
  topic: string;
  partition: number;
  offset: number;
  timestamp: string | null;
  source_stage: string | null;
  error_code: string | null;
  error_message: string | null;
  session_id: string | null;
  entity_id: string | null;
}

export interface OperatorKafkaResponse {
  probe_status: 'ok' | 'unavailable';
  status_reason: string;
  topics: KafkaTopicInfo[];
  spark_checkpoint_lag: SparkCheckpointLagInfo | null;
  dlq_count: number;
  dlq_preview: DlqPreviewItem[];
  generated_at: string;
}

export interface OperatorServiceStatus {
  service_name: string;
  status: OperatorHealthStatus;
  latency_ms: number | null;
  deployment_mode: string;
  model_version: string | null;
  queue_depth: number;
  recent_error_count: number;
  last_error: string | null;
  last_activity_at: string | null;
  config_summary: Record<string, unknown>;
}

export interface OperatorServicesResponse {
  services: OperatorServiceStatus[];
  generated_at: string;
}

export interface OperatorLogItem {
  id: string;
  timestamp: string;
  level: OperatorLogLevel;
  service: string;
  stage: string | null;
  session_id: string | null;
  entity_type: string | null;
  entity_id: string | null;
  status: string | null;
  message: string;
}

export interface OperatorLogsResponse {
  items: OperatorLogItem[];
  total: number;
  has_more: boolean;
}

export interface OperatorLogsQuery {
  level?: OperatorLogLevel;
  service?: string;
  session_id?: string;
  q?: string;
  limit?: number;
  offset?: number;
}

export interface OperatorRetryRequest {
  target_type: OperatorRetryTargetType;
  target_id: string;
  session_id?: string | null;
}

export interface OperatorRetryResponse {
  accepted: boolean;
  target_type: OperatorRetryTargetType;
  target_id: string;
  retry_queued_at: string;
}

export interface OperatorAlertSseEvent {
  severity: OperatorLogLevel;
  session_id?: string | null;
  stage?: string | null;
  service_name?: string | null;
  entity_type?: string | null;
  entity_id?: string | null;
  message: string;
  timestamp: string;
}

export interface OperatorResyncSseEvent {
  reason?: string;
  last_event_id?: string;
}
