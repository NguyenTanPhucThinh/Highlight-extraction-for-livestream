# Công cụ Cào Dữ liệu TikTok Livestream cho Stream Highlight Detection

Dự án này cung cấp bộ công cụ CLI thu thập và tiền xử lý dữ liệu đa phương thức (Multimodal) + thương mại điện tử (TikTok Shop) từ các phiên livestream bán hàng trên TikTok (ví dụ `@vexreview68`) nhằm phục vụ xây dựng dataset huấn luyện mô hình **Livestream Highlight Detection**.

---

## 1. Tính năng nổi bật

1. **Nhận diện mọi định dạng link TikTok Live**:
   - Truyền trực tiếp link đầy đủ: `https://www.tiktok.com/@vexreview68/live`
   - Link rút gọn chia sẻ từ điện thoại: `https://vt.tiktok.com/...`, `https://vm.tiktok.com/...`
   - Hoặc truyền trực tiếp `@username` / `username`.
2. **Ghi hình chất lượng cao & Chống hỏng file (Crash-Safe Video Recording)**:
   - Tự động chọn luồng chất lượng cao nhất (`ORIGIN` / `HD1` từ `hls_pull_url_map`, `hls_pull_url`, hoặc fallback sang `flv_pull_url`).
   - Ghi trực tiếp vào định dạng `MPEG-TS (.ts)` trong lúc đang stream để đảm bảo không bao giờ hỏng file nếu mất mạng/tắt đột ngột, sau đó tự động đóng gói (`remux -c copy -movflags +faststart`) sang `video.mp4` ngay khi kết thúc.
3. **Đồng bộ hóa thời gian chuẩn xác (`video_offset_sec`)**:
   - Bắt chính xác thời điểm `ffmpeg` ghi frame đầu tiên của video làm mốc `0.0s` (`video_sync_locked`) và chuẩn hóa lại toàn bộ sự kiện theo mốc này khi kết thúc phiên.
4. **Thu thập đầy đủ tín hiệu Đa phương thức + TikTok Shop (`OecLiveShoppingEvent`)**:
   - `comment`: Nội dung bình luận, thông tin người bình luận, ngôn ngữ, cờ `user_is_super_fan`.
   - `shopping` (`OecLiveShoppingEvent`): Sự kiện giỏ hàng TikTok Shop (khi host ghim sản phẩm lên màn hình, `product_id`, `product_title`, snapshot sản phẩm, trạng thái Flash Sale, Voucher).
   - `gift`: Quà tặng kèm số lượng kim cương (`diamond_count`), xử lý chuẩn cờ `is_streak_end` để không đếm trùng combo.
   - `like`, `viewer_count`, `share`, `follow`, `join`, `room_pin_comment`.
5. **Tự động Reconnect thông minh**:
   - Nếu kết nối WebSocket bị ngắt tạm thời trong khi chủ kênh vẫn đang live, công cụ tự động kết nối lại và tách sang `part` mới để giữ nguyên độ chính xác 1-1 giữa video và `video_offset_sec`.

---

## 2. Cài đặt môi trường

Yêu cầu hệ thống:
- **Python**: 3.10+
- **FFmpeg**: Đã cài đặt trên máy (`sudo pacman -S ffmpeg` hoặc `sudo apt install ffmpeg`)

Cài đặt thư viện:
```bash
uv pip install -r requirements.txt
# Hoặc dùng pip:
.venv/bin/pip install -r requirements.txt
```

---

## 3. Hướng dẫn sử dụng

### Bước 1: Cào dữ liệu từ link Livestream TikTok

Chạy trực tiếp với link livestream:
```bash
.venv/bin/python record_livestream.py https://www.tiktok.com/@vexreview68/live
```

Các tùy chọn nâng cao:
```bash
# Giới hạn thời gian cào (ví dụ cào thử 60 giây rồi tự dừng và xuất dataset):
.venv/bin/python record_livestream.py https://www.tiktok.com/@vexreview68/live --duration 60

# Cào từ link rút gọn hoặc @username, lưu vào thư mục tùy chỉnh:
.venv/bin/python record_livestream.py -u @vexreview68 -o data --poll-interval 20

# Chỉ thu thập sự kiện (chat/shop/gift/like), không ghi video:
.venv/bin/python record_livestream.py https://www.tiktok.com/@vexreview68/live --no-video
```

> **Mẹo**: Bạn có thể nhấn `Ctrl + C` bất cứ lúc nào để dừng thu thập. Công cụ sẽ tự động đóng luồng `ffmpeg`, remux sang `video.mp4` và xuất đầy đủ các file thống kê.

---

### Bước 2: Cấu trúc thư mục Dataset đầu ra

Mỗi phiên thu thập tại `data/<unique_id>_<room_id>_<timestamp>/` sẽ tự động sinh ra 5 tệp chuẩn ML:
- `video.mp4`: Video + Audio gốc của phiên livestream (đã tối ưu `+faststart`).
- `room_info.json`: Toàn bộ metadata gốc của phòng live (chủ kênh, tiêu đề, cấu hình stream, thương mại điện tử).
- `events.jsonl`: Chuỗi sự kiện thời gian thực (mỗi dòng là 1 JSON chứa `video_offset_sec`, `epoch_ts`, `event_type`, `data`).
- `timeline_1s.csv`: Bảng chuỗi thời gian (Time-Series) đã được gom nhóm theo từng giây (`sec = 0, 1, 2, ...`), bao gồm:
  - `comments_count`, `sales_keywords_count`, `likes_count`, `gift_diamonds`, `shares_count`, `follows_count`, `joins_count`, `shopping_events_count`, `viewer_count`, `active_product_id`, `active_product_title`, `sample_comments`.
- `session_summary.json`: Báo cáo tổng hợp toàn phiên (tổng thời lượng, dung lượng video, tổng từng loại sự kiện, danh sách sản phẩm đã ghim).

---

### Bước 3: Phát hiện Highlight Candidates & Cắt Video Clip

Sử dụng `extract_highlights.py` để chấm điểm các phân đoạn cao trào bằng cửa sổ trượt (kết hợp mật độ chat, từ khóa mua hàng, sự kiện ghim sản phẩm TikTok Shop, quà tặng, chia sẻ và thả tim):

```bash
.venv/bin/python extract_highlights.py data/<tên_thư_mục_phiên> --window 30 --stride 10 --top-k 5 --cut-video
```

Kết quả:
- File `highlights_detected.json` chứa danh sách các đoạn highlight được xếp hạng kèm điểm số và lý do.
- Thư mục `highlight_clips/` chứa các đoạn video `.mp4` đã được cắt tự động tương ứng với từng highlight.
