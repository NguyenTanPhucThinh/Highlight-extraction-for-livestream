# Kế hoạch thu thập: số lượng và nơi lưu

## 1. Số lượng cần thu thập

### 1.1 Chia theo đợt

| Đợt | Lượng | Khi nào | Mục đích |
|---|---|---|---|
| **0** | 6–8 buổi live, mỗi buổi từ 30 phút, **mỗi buổi một streamer khác nhau**; khoảng 3–4 giờ | Cào ngay | Chạy thử ASR, đo giờ công gán nhãn thật, xem live nào đủ lời nói |
| **1** | Khoảng 10 giờ, ít nhất 10 streamer | Sau khi đợt 0 đạt 3 điều: ASR đủ tốt, `demo_khong_loi` dưới ~10%, công gán nhãn chịu được | Huấn luyện thử, vẽ đường cong học |
| **2** | Khoảng 25 giờ cộng dồn | Nếu đường cong còn đi lên | Dữ liệu đủ để so sánh các baseline |
| **3** | Khoảng 40 giờ cộng dồn, 15–20 streamer | Nếu cần thêm | Bộ dữ liệu đầy đủ |


### 1.3 Tiêu chí chọn live

- Dài từ 30 phút.
- Có ít nhất 3 sản phẩm được giới thiệu.
- Streamer nói là chính, không chủ yếu trả lời bằng chat chữ.
- Nhiều streamer và nhiều ngành hàng. Mục tiêu cuối: 15–20 streamer.
- Không lấy nhiều buổi của cùng một streamer cho tới khi đã đủ số streamer khác nhau.

### 1.4 Chia train / val / test

- Chia **theo streamer**, không chia theo buổi live, để model không học thuộc giọng một người. Tỉ lệ 70/15/15.
- Tập test cần ít nhất 150 đoạn công dụng.
- Chốt việc chia khi đã có nhãn của đợt 1, ghi kết quả vào cột `split` của `index.csv`.

## 2. Nơi lưu

### 2.1 Dung lượng

Số liệu từ 2 live đã cào: 13,6 MB video cho mỗi phút.

| Lượng | Video | Audio 16 kHz (FLAC) |
|---|---|---|
| Đợt 0, ~4 giờ | ~3,3 GB | ~0,2–0,5 GB |
| Đợt 1, ~10 giờ | ~8 GB | ~0,5–1 GB |
| Đợt 3, ~40 giờ | ~33 GB | ~2–5 GB |


### 2.2 Chỗ lưu từng loại dữ liệu

Cập nhật 2026-11-20 theo thiết kế 2 luồng (xem `DECISIONS.md` và `KE_HOACH_GIAI_DOAN_1.md` mục 1.2).

**Luồng A, huấn luyện (dữ liệu livestream nhóm cào):**
- **Google Drive private:** bản chính của video gốc, events thô, và bản sao nhãn.
- **Máy người gán:** bản tải về của video để gán nhãn trong Label Studio.
- **Kaggle dataset private:** bản sao video + nhãn. Mọi bước xử lý của luồng A chạy ở đây. **Luồng A không dùng MinIO.**

| Dữ liệu | Định dạng | Nơi lưu | Ai ghi → ai đọc |
|---|---|---|---|
| Video gốc | mp4 | **Drive (bản chính)** + máy người gán + Kaggle | Crawler → Label Studio, notebook ASR |
| Events thô (chat, like…) | jsonl | Chỉ Drive | Chỉ lưu, không dùng, không đưa lên Kaggle. Có `user_id`, `nickname` nên không chia sẻ |
| Nhãn + danh sách sản phẩm gán tay | JSON | Kaggle + **bản sao trên Drive** | Label Studio → notebook PySpark. Dữ liệu làm tay, mất là phải gán lại |
| Audio | FLAC 16 kHz mono | Chỉ tạm trên Kaggle | Tách audio → ASR trong cùng notebook, không lưu lại |
| Transcript | Parquet `(live_id, seg_id, start, end, text)` | Kaggle (output notebook) | ASR → PySpark |
| Danh sách sản phẩm tự động | JSON | Kaggle (output notebook) | Trích sản phẩm → đánh giá (so với danh sách gán tay) |
| Dataset train/val/test | Parquet | Kaggle (output notebook) | PySpark → train |
| Model | `model.pt` + `config.json` + `metrics.json` | Kaggle → Modal Volume (bản dùng để dự đoán) + Drive (bản dùng cho số liệu báo cáo) | Train → luồng B |

**Luồng B, dự đoán (video người dùng upload qua web):** mọi thứ nằm trên máy chủ CPU luôn bật (nơi đặt [CẦN CHỐT]), trừ model nằm trên Modal.

| Dữ liệu | Định dạng | Nơi lưu | Ai ghi → ai đọc |
|---|---|---|---|
| Video người dùng | mp4 | MinIO `uploads/<job_id>/` | Web → W1 tách audio, W3 cắt clip |
| Audio | FLAC 16 kHz mono | MinIO `audio/<job_id>.flac` | W1 → W2 (gửi sang Modal) |
| Transcript, danh sách sản phẩm, highlight | JSON | MinIO `results/<job_id>/` | Modal trả về W2 → W2 ghi, W3 đọc |
| Clip highlight | mp4 | MinIO `clips/<job_id>/` | W3 → web |
| Trạng thái job, highlight | bảng PostgreSQL `jobs`, `highlights` | PostgreSQL | Web tạo job; W1–W3 cập nhật trạng thái; W3 ghi highlight; web đọc |
| Message giữa các bước | `{job_id, đường dẫn MinIO}` | Kafka topic `video_uploaded`, `audio_ready`, `highlights_ready` | Web, W1, W2 phát; W1, W2, W3 nhận |

Quy tắc:
- Bản chính của video nhóm cào ở Drive. Máy người gán và Kaggle chỉ giữ bản sao.
- Kaggle dataset luôn để **private**. Video upload lên Kaggle khoảng 13,6 MB/phút (~33 GB cho 40 giờ), nên upload dần theo đợt.
- Video nhóm cào **không** đi vào luồng B, trừ khi chủ shop đồng ý cho dùng làm demo.
- Video người dùng được gửi sang Modal để xử lý (đọc từ MinIO, không công khai). Ghi rõ điều này trên trang upload.
- Đặt thời hạn xoá file trong MinIO cho `uploads/` và `audio/` (ví dụ sau 7 ngày) để không đầy ổ.
- Tên file, tên bảng chỉ dùng mã (`live_001`, `ma_shop_01`, `job_id`), không có tên thật.

### 2.3 Cấu trúc thư mục

Luồng A, trên Drive (bản chính) và Kaggle dataset (bản sao):
```
raw/<live_id>/video.mp4
raw/<live_id>/events.jsonl          # chỉ trên Drive, không đưa lên Kaggle
labels/<live_id>.json               # nhãn + danh sách sản phẩm gán tay
index.csv                           # bảng theo dõi (mục 2.4)
```

Luồng B, bucket MinIO trên máy chủ CPU:
```
highlight-jobs/
├── uploads/<job_id>/video.mp4
├── audio/<job_id>.flac
├── results/<job_id>/{transcript,products,highlights}.json
└── clips/<job_id>/<highlight_id>.mp4
```

`<live_id>` có dạng `live_001`, `live_002`…, không chứa tên thật. Khi làm việc trên máy cá nhân có thể giữ cùng cấu trúc luồng A trong thư mục `data/`. Thư mục này không được đưa lên GitHub.

### 2.4 Cột của `index.csv`

| Cột | Ý nghĩa |
|---|---|
| `live_id` | mã live |
| `shop` | mã shop, ví dụ `ma_shop_01` |
| `streamer` | mã streamer, ví dụ `ma_streamer_01` |
| `category` | ngành hàng |
| `duration_sec` | độ dài, lấy từ `session_summary.json` |
| `recorded_at` | ngày ghi |
| `batch` | đợt 0, 1, 2, 3 |
| `split` | train / val / test (điền sau) |
| `status` | đã ghi → đã tách audio → đã có transcript → đã gán nhãn |
| `note` | ghi chú, ví dụ "ít lời nói", "nhạc nền lớn" |

