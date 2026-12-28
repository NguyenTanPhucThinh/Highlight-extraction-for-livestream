# Highlight extraction cho livestream bán hàng tiếng Việt

Đồ án môn Phát triển ứng dụng cho nền tảng dữ liệu lớn (SE363).
Hệ thống runtime (`serving/`) theo dõi tự động các kênh TikTok LIVE (kèm Live Replay), trích đặc trưng đa phương thức đúng 1 lần vào MinIO Feature Store, chạy **Pipeline 1** (model 5s `model2` + `group_runs` lấy khung cuối làm mốc), **Pipeline 2** (mở rộng `O(1)` 6 đặc trưng `-120s..+180s` qua `/v1/expand` + cắt clip sạch zero-edit), và **Pipeline 3** (VLM bất đồng bộ trích tên sản phẩm, giá, khuyến mãi và ảnh đại diện).

Tài liệu kiến trúc đã chốt tại [`VISION.md`](VISION.md), [`AGENTS.md`](AGENTS.md) và [`docs/README.md`](docs/README.md) (Spark RocksDB State Store + MinIO Parquet + PostgreSQL 16).
Mã nguồn `serving/` sẽ được refactor theo lộ trình trong [`docs/specs/delivery-plan.md`](docs/specs/delivery-plan.md).

## Cấu trúc và người phụ trách

| Thư mục | Người | Nội dung |
|---|---|---|
| `crawler/` | Phúc Thịnh | Công cụ thu thập dữ liệu livestream TikTok offline phục vụ xây dựng dataset |
| `labeling/` | Phúc Thịnh | Cấu hình Label Studio, script đổi mã live, chuyển export sang `labels/<live_id>.json`, kiểm tra file nhãn |
| `training/` | Đức Tài | Huấn luyện offline: ASR, tạo dataset PySpark, huấn luyện `model2` 5s và xuất `expansion_head.json` |
| `serving/` | Hoàng Thái | Hệ thống Big Data runtime 4 tầng / 3 pipeline: `collector/`, `stt/`, `model_service/` (`/v1/encode`, `/v1/model2/predict`, `/v1/expand`), `spark/` (RocksDB `O(1)`), `cutter/`, `vlm_worker/`, FastAPI + React/Vite |
| `docs/` | Cả nhóm | Kiến trúc, hợp đồng SSoT, ADRs (001-011), runbook và hướng dẫn gán nhãn |
| `data/` | Chỉ trên máy cá nhân | **Không đưa lên GitHub** (đã chặn trong `.gitignore`) |
