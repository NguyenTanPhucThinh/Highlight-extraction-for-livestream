# Highlight Extraction cho Livestream bán hàng tiếng Việt

Đồ án môn Phát triển ứng dụng cho nền tảng dữ liệu lớn (SE363).
Hệ thống runtime (`serving/`) được xây dựng theo kiến trúc **4 tầng / 3 pipeline** gồm Kafka (KRaft), MinIO Feature Store, Spark Structured Streaming (RocksDB State Store), Served AI (`model-service`), Zero-Edit FFmpeg Cutter, VLM & Explanation LLM bất đồng bộ, PostgreSQL 16, FastAPI và giao diện React 19 + Vite.

- **Tier 0A - Live Collector, Live Replay & Upload (`serving/collector/`, `serving/api/`):** Theo dõi tự động danh sách kênh TikTok LIVE (khóa phân tán PostgreSQL `SKIP LOCKED`), hỗ trợ Live Replay xác định (deterministic) và upload video chia nhỏ (chunked upload), cắt rolling 10s MPEG-TS, audio FLAC 16 kHz có chồng lấp 12s, frame tar 5s (`IMAGES_PER_FRAME=1`) và đếm tương tác ẩn danh mỗi 5s.
- **Tier 0B - Stateless Feature Fanout (`serving/spark/feature_fanout.py`, `serving/stt/`, `serving/model_service/`):** Trích đặc trưng đa phương thức đúng 1 lần theo phân vùng `session_id:seg_bucket` gồm STT tiếng Việt kèm bộ lọc ảo giác và `/v1/encode` (SigLIP ảnh + PhoBERT văn bản) rồi lưu bất biến vào MinIO Feature Store (`features/<session_id>/`).
- **Tier 1 & 2 - Spark Stateful Pipeline 1 & 2 + Zero-Edit Cutter (`serving/spark/`, `serving/model_service/`, `serving/cutter/`):** Giữ trạng thái chạy `O(1)` (`img_sum`, `img_count`, `df_count`) trong RocksDB State Store theo `session_id`, chạy `model2` 5s qua `/v1/model2/predict`, gom `group_runs` lấy khung cuối làm seed, mở rộng `-120s..+180s` qua `/v1/expand`, và cắt clip sạch zero-edit (`ffmpeg concat -c copy`) phát ngay trên `livestream.clips.cut`.
- **Tier 3 - Async Post-Clip VLM & Explanation LLM (`serving/vlm_worker/`):** Đọc `livestream.clips.cut` độc lập để chọn keyframe bằng SigLIP, gọi VLM trích thông tin sản phẩm/giá/khuyến mãi và gọi LLM giải thích tiếng Việt, sau đó phát `livestream.clips.ready` mà không làm nghẽn luồng cắt clip.
- **API, Dashboard & Library (`serving/api/`, `serving/web/`):** Cung cấp REST + SSE 2 pha, quản lý kênh theo dõi, phiên live, timeline 5s, Pure-Archive Shorts Library, xuất file ZIP bất đồng bộ và Operator Console quan sát 10 giai đoạn pipeline, Kafka lag, Spark checkpoint và trace từng phiên.

Chi tiết tầm nhìn, quy tắc kỹ thuật và tài liệu thiết kế xem tại [`VISION.md`](VISION.md), [`AGENTS.md`](AGENTS.md) và [`docs/README.md`](docs/README.md).

## Cấu trúc thư mục và phân công nhóm

| Thư mục / Tệp | Phụ trách | Nội dung |
|---|---|---|
| `serving/collector/` | Hoàng Thái | Theo dõi tự động TikTok LIVE (`SKIP LOCKED`), Live Replay, đồng bộ 5s và media proxy |
| `serving/stt/` | Hoàng Thái | `STTProvider` cắm rút (`mock`, `deepgram`, `google`, `azure`) và bộ lọc hallucination dùng chung |
| `serving/model_service/` | Hoàng Thái | Dịch vụ FastAPI Served AI (`/health`, `/v1/encode`, `/v1/model2/predict`, `/v1/expand`) |
| `serving/spark/` | Hoàng Thái | `feature_fanout.py` (stateless Tier 0B) và `streaming_job.py` (stateful RocksDB Pipeline 1 & 2) |
| `serving/cutter/` | Hoàng Thái | Cắt clip zero-edit bằng FFmpeg `concat -c copy`, kiểm tra lệch A/V và cache cục bộ |
| `serving/vlm_worker/` | Hoàng Thái | Worker bất đồng bộ tách 2 bước: VLM trích sản phẩm và Explanation LLM giải thích tiếng Việt |
| `serving/api/` | Hoàng Thái | Backend FastAPI (REST + SSE), upload chunked, xuất ZIP, replay manager và operator routes |
| `serving/web/` | Hoàng Thái | Giao diện React 19 + Vite + Tailwind CSS v4 (workspace, channels, sessions, library, telemetry, operator) |
| `serving/common/` | Hoàng Thái | Hợp đồng Pydantic v2 dùng chung, cấu hình `Settings`, Kafka, MinIO S3, PostgreSQL và tracing |
| `serving/db/schema.sql` | Hoàng Thái | DDL PostgreSQL 16 (12 bảng: channels, sessions, media_segments, timeline_frames_5s, highlight_seeds, highlights, clips, pipeline_metrics, pipeline_trace_events, upload_sessions, export_jobs, system_settings) |
| `serving/docker-compose*.yml` | Hoàng Thái | Stack Docker Compose chính, overlay `demo` (ONNX) và overlay `m95` (đánh giá model thử nghiệm) |
| `crawler/` | Phúc Thịnh | Công cụ CLI thu thập dữ liệu TikTok LIVE offline phục vụ xây dựng dataset |
| `labeling/` | Phúc Thịnh | Hướng dẫn cấu hình Label Studio và quy trình chuẩn hóa nhãn `labels/<live_id>.json` |
| `training/` | Đức Tài | Huấn luyện offline: chuẩn bị dữ liệu, rà soát nhãn, huấn luyện `model2` 5s và xuất artifact |
| `scripts/` | Cả nhóm | Kiểm tra guardrail kiến trúc, export ONNX (`encoders`, `model2`), smoke test E2E và benchmark M9.5 |
| `tests/` | Cả nhóm | Bộ kiểm thử tự động cho hợp đồng, collector, STT, model service, Spark, cutter, VLM, API và E2E |
| `docs/` | Cả nhóm | Kiến trúc, hợp đồng SSoT, ADRs (001-012), runbook vận hành và hướng dẫn gán nhãn |
| `data/`, `outputs/` | Chỉ trên máy cá nhân | Dữ liệu livestream thô và model đã export (**không commit, không đóng gói ZIP**) |

## Yêu cầu hệ thống (Prerequisites)

- Docker Engine và Docker Compose v2 (`docker compose version`).
- Tối thiểu **8.5 GiB RAM trống** khi chạy toàn bộ stack (được tối ưu cho laptop 4-core CPU / 15 GiB RAM không cần GPU; chi tiết định mức bộ nhớ ở [`docs/runbooks/local-docker-setup.md`](docs/runbooks/local-docker-setup.md)).
- Công cụ tùy chọn khi phát triển/kiểm thử trực tiếp trên máy host: Python 3.11+, Node.js 22+, và FFmpeg.

## Hướng dẫn chạy nhanh bằng Docker Compose (Chế độ Mock 0 chi phí)

Cấu hình mặc định trong `.env.example` chạy hoàn toàn ở chế độ `mock` (không cần GPU, không cần API key bên ngoài).

### Bước 1: Tạo file `.env` từ template

Chạy tại thư mục gốc của repository:

```bash
cp .env.example .env
```

### Bước 2: Khởi động toàn bộ hệ thống

Luôn truyền `--env-file .env` khi gọi `-f serving/docker-compose.yml` từ thư mục gốc để Docker Compose đọc đúng biến môi trường thay vì bỏ sót file ở root:

```bash
docker compose --env-file .env -f serving/docker-compose.yml --profile app --profile web up -d --build
```

Ý nghĩa các profile trong `serving/docker-compose.yml`:
- Không có `--profile`: chỉ bật hạ tầng nền (`postgres`, `minio`, `minio-init`, `kafka`, `kafka-init`, `spark-master`, `spark-worker`).
- `--profile app`: bật thêm các dịch vụ pipeline và backend (`model-service`, `api`, `collector`, `feature-fanout`, `spark-streaming`, `cutter`, `vlm-worker`).
- `--profile web`: bật giao diện web React/Nginx (`web`).

Kiểm tra trạng thái container:

```bash
docker compose --env-file .env -f serving/docker-compose.yml --profile app --profile web ps
```

### Bước 3: Danh sách địa chỉ dịch vụ

| Dịch vụ | URL | Ghi chú |
|---|---|---|
| Web Dashboard | `http://localhost:5173` | Các route chính: `/`, `/channels`, `/sessions`, `/library`, `/telemetry`, `/operator`, `/operator/dataflow`, `/operator/trace`, `/operator/kafka`, `/operator/services`, `/operator/logs` |
| FastAPI Backend / Swagger | `http://localhost:8000` / `http://localhost:8000/docs` | Health check tại `http://localhost:8000/health` |
| Model Service | `http://localhost:8001/health` | Endpoints: `/v1/encode`, `/v1/model2/predict`, `/v1/expand` |
| MinIO Console | `http://localhost:9001` | Mặc định local: `minioadmin` / `minioadmin_dev_password` |
| Spark Master UI | `http://localhost:8080` | Giám sát worker và streaming job |

### Bước 4: Chạy thử luồng End-to-End ngay lập tức

Sau khi các container ở trạng thái `healthy`, bạn có thể thử 1 trong 3 cách sau:

1. **Upload video MP4 trên Web UI hoặc chạy Live Replay:**
   Mở `http://localhost:5173` và tải lên một video `.mp4` qua Upload Drawer, hoặc gọi API `POST http://localhost:8000/api/v1/sessions/replay` (đặt file vào volume `replay-data` hoặc mount thư mục `./data/replay` bằng `serving/docker-compose.demo.yml`).
2. **Chạy script E2E smoke test tự động:**
   ```bash
   python3 scripts/e2e_docker_smoke.py
   ```
   Có thể truyền thêm `--source-path <path-to-video.mp4>` hoặc `--speed max` để kiểm chứng nhanh toàn luồng đến khi clip sẵn sàng.
3. **Theo dõi kênh TikTok LIVE thật:**
   Vào trang `http://localhost:5173/channels` và thêm kênh dạng `@username` đang live (khuyến nghị cấu hình thêm `SIGN_API_KEY` nếu gặp giới hạn kết nối từ TikTok).

### Bước 5: Dừng hoặc reset dữ liệu

```bash
# Dừng container nhưng giữ nguyên dữ liệu PostgreSQL, MinIO, Kafka và checkpoint Spark
docker compose --env-file .env -f serving/docker-compose.yml --profile app --profile web down

# Dừng và xóa toàn bộ volume dữ liệu local (reset sạch môi trường)
docker compose --env-file .env -f serving/docker-compose.yml --profile app --profile web down -v
```

## Cấu hình chạy AI thật (STT, ONNX Models, VLM, Explanation LLM & TikTok Live)

Tất cả khóa bí mật trong `.env.example` đều được để trống có chủ đích (không nằm trong Git hay bản ZIP).
Bạn chỉ cần điền các biến tương ứng trong file `.env` cục bộ khi muốn tắt chế độ `mock`:

- **STT tiếng Việt (`serving/stt/`):**
  Đặt `STT_PROVIDER=deepgram` (kèm `DEEPGRAM_API_KEY`, `DEEPGRAM_MODEL=nova-3`), `google` (kèm `GOOGLE_APPLICATION_CREDENTIALS`), hoặc `azure` (kèm `AZURE_SPEECH_KEY`, `AZURE_SPEECH_REGION`).
- **VLM trích thông tin sản phẩm (`serving/vlm_worker/`):**
  Đặt `VLM_PROVIDER=gemini` (kèm `VLM_API_KEY`, `VLM_MODEL=gemini-2.5-flash`) hoặc `openai_compatible` (kèm `VLM_API_KEY`, `VLM_BASE_URL`, `VLM_MODEL`).
- **Explanation LLM giải thích tiếng Việt (`serving/vlm_worker/`):**
  Đặt `EXPLANATION_LLM_PROVIDER=gemini` hoặc `openai_compatible` (kèm `EXPLANATION_LLM_API_KEY`, `EXPLANATION_LLM_BASE_URL`, `EXPLANATION_LLM_MODEL`), hoặc đặt `disabled` để bỏ qua bước sinh giải thích.
- **Ổn định kết nối TikTok LIVE (`serving/collector/`):**
  Điền tùy chọn `SIGN_API_KEY` (EulerStream) và `TIKTOK_SESSIONID`.

### Chạy model ONNX thật bằng `serving/docker-compose.demo.yml`

Nếu bạn chạy từ bản ZIP đóng gói sẵn, thư mục `outputs/demo_models/` (gồm SigLIP, PhoBERT kèm tokenizer, `model2.onnx`, `expansion_head.json`) và file `.env` sạch (không chứa secret, đã cấu hình sẵn chế độ `onnx`) đều đã có sẵn.
Trong trường hợp đó, bạn có thể bỏ qua bước 1-3 bên dưới và chạy thẳng lệnh ở bước 4.

Nếu clone trực tiếp từ Git (không kèm trọng số model), hãy làm theo 4 bước sau:

1. Xuất encoder SigLIP, PhoBERT và `expansion_head.json` ra `outputs/demo_models`:
   ```bash
   python3 scripts/export_encoders_onnx.py --out-dir outputs/demo_models
   ```
2. Xuất checkpoint `model2` PyTorch (nếu có) sang ONNX:
   ```bash
   python3 scripts/export_model2_onnx.py --checkpoint <path-to-checkpoint.pt> --out-dir outputs/demo_models/model2
   ```
3. Cập nhật các biến sau trong `.env` để trỏ đúng tới đường dẫn mount `/models/...` trong container:
   ```env
   ENCODER_MODE=onnx
   ENCODER_MODEL_VERSION=siglip-base-patch16-224
   ENCODER_ARTIFACT_URI=/models/encoder/siglip.onnx
   TEXT_ENCODER_MODE=onnx
   TEXT_ENCODER_MODEL_VERSION=phobert-base-v1
   TEXT_ENCODER_ARTIFACT_URI=/models/text_encoder/phobert.onnx
   MODEL2_MODE=onnx
   MODEL2_MODEL_VERSION=model2-dim64-events-v1
   MODEL2_ARTIFACT_URI=/models/model2/model2.onnx
   EXPANSION_HEAD_PATH=/models/expansion/expansion_head.json
   ```
4. Khởi động kèm overlay demo (tự động mount `../outputs/demo_models:/models:ro` và `../data/replay:/data/replay`):
   ```bash
   docker compose --env-file .env -f serving/docker-compose.yml -f serving/docker-compose.demo.yml --profile app --profile web up -d --build
   ```

Nếu cần kiểm thử model M9.5 thử nghiệm, xem thêm `serving/docker-compose.m95.yml` (cần biến `M95_MODEL_DIR`) và [`docs/runbooks/m95-development.md`](docs/runbooks/m95-development.md).

## Phát triển cục bộ và kiểm thử

### Môi trường Python & Guardrails

```bash
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements-dev.txt -r serving/requirements.txt -r serving/requirements-dev.txt

.venv/bin/python -m unittest -v scripts/test_check_guardrails.py
.venv/bin/python scripts/check_guardrails.py
.venv/bin/ruff check scripts tests serving
.venv/bin/pytest -v
```

### Giao diện Web (`serving/web/`)

```bash
npm --prefix serving/web ci
npm --prefix serving/web run dev        # Chạy dev server tại http://localhost:5173
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
npm --prefix serving/web run build
```

### Kiểm tra cú pháp Docker Compose

```bash
docker compose --env-file .env.example -f serving/docker-compose.yml config --quiet
docker compose --env-file .env.example -f serving/docker-compose.yml -f serving/docker-compose.demo.yml config --quiet
```

## Các module ngoại tuyến (Offline)

Ba thư mục dưới đây tách biệt hoàn toàn với `serving/` (được kiểm tra tự động bởi `scripts/check_guardrails.py`):
- **Thu thập dữ liệu:** Xem [`crawler/README.md`](crawler/README.md) để ghi video livestream và sự kiện TikTok Shop phục vụ tạo dataset.
- **Gán nhãn dữ liệu:** Xem [`labeling/README.md`](labeling/README.md) và [`docs/HUONG_DAN_GAN_NHAN.md`](docs/HUONG_DAN_GAN_NHAN.md).
- **Huấn luyện mô hình:** Xem [`training/README.md`](training/README.md) cho quy trình chuẩn bị dữ liệu, rà soát nhãn và huấn luyện `model2`.

## Xử lý sự cố thường gặp

- **Compose không nhận biến trong `.env`:** Luôn thêm cờ `--env-file .env` khi chạy `docker compose` từ thư mục gốc với `-f serving/docker-compose.yml`.
- **Trùng cổng (port already in use):** Bỏ comment và đổi các biến `*_HOST_PORT` ở cuối file `.env` (ví dụ `API_HOST_PORT`, `WEB_HOST_PORT`, `POSTGRES_HOST_PORT`, `MINIO_HOST_PORT`, `KAFKA_HOST_PORT`, `SPARK_UI_HOST_PORT`, `MODEL_SERVICE_HOST_PORT`).
- **Máy bị thiếu RAM khi chạy CPU:** Giữ `IMAGES_PER_FRAME=1` và `COLLECTOR_MAX_CONCURRENT_CHANNELS=2` trong `.env`, hoặc tạm dừng các ứng dụng nặng trước khi bật `--profile app --profile web`.
- **Thiếu dữ liệu video hoặc trọng số model:** Kho Git không lưu dữ liệu livestream thô (`data/`), trọng số model (`outputs/`, `*.onnx`, `*.pt`) hay file secret (`.env`).
  Bản ZIP phân phối sẵn có đính kèm bộ model ONNX hoạt động trong `outputs/demo_models/` và file `.env` sạch không chứa secret, nhưng vẫn loại bỏ video livestream thô và toàn bộ API key.

## Tài liệu kiến trúc chi tiết

- [`VISION.md`](VISION.md) - Tầm nhìn sản phẩm, phạm vi và các đánh đổi ưu tiên.
- [`AGENTS.md`](AGENTS.md) - Ma trận điều hướng tài liệu và các guardrail bắt buộc.
- [`serving/README.md`](serving/README.md) - Tổng quan kiến trúc runtime và hướng dẫn vận hành dịch vụ `serving/`.
- [`docs/README.md`](docs/README.md) - Bản đồ toàn bộ tài liệu kiến trúc, spec và ADRs (001-012).
- [`docs/contracts/README.md`](docs/contracts/README.md) - Bộ hợp đồng SSoT (Kafka, MinIO, PostgreSQL, STT/VLM, Model Inference, REST/SSE API).
- [`docs/runbooks/local-docker-setup.md`](docs/runbooks/local-docker-setup.md) - Phân bổ RAM trên laptop 15 GiB và hướng dẫn scale-out.
- [`docs/runbooks/se363-benchmark-runbook.md`](docs/runbooks/se363-benchmark-runbook.md) - Quy trình benchmark và đánh giá SE363.
