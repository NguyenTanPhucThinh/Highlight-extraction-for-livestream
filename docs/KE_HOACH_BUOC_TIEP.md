# Kế hoạch bước tiếp theo (sau khi cào thử 2 buổi live)

Ngày lập: 2026-11-08. Căn cứ: hai phiên trong `Kết quả crawl/livestream-data-crawler/data/`.

## 1. Dữ liệu hiện có

| | Live 1 (nước hoa) | Live 2 (quần áo) |
|---|---|---|
| Độ dài | 968 giây | 997 giây |
| Video | 220 MB, có tiếng | 229 MB, có tiếng |
| Comment | 69 (19 người) | 15 (4 người) |
| Danh sách sản phẩm | không có, phải xem video và ghi tay | không có, phải xem video và ghi tay |

Nhận xét:
- Cả hai live đều chưa chạy ASR. Thành viên nhóm đã xem live 2 và cho biết streamer vẫn nói bình thường, nên live 2 dùng được như live 1 (đã sửa nhận định sai trước đó).
- Chat quá thưa để làm tín hiệu cho model. Chỉ lưu thô.
- **Không dùng `popCardInfo`** (quyết định 2026-11-08): không xác định được ý nghĩa. Xem [DU_LIEU_CHOT_LAY.md](DU_LIEU_CHOT_LAY.md) mục 6.
- Máy dùng để soạn tài liệu này chưa có ffmpeg, chưa có `faster-whisper`. Chưa ai nghe hoặc xem video, chưa chạy ASR.

## 2. Các bước

| # | Việc | Ai | Thời gian | Kết quả |
|---|---|---|---|---|
| 0 | Xác nhận các dòng ngày 2026-11-08 trong `DECISIONS.md` với cả nhóm, đặc biệt việc cào live công khai | Cả nhóm | 0,5 ngày | Dòng "chờ xác nhận" thành "Nhóm" |
| 1 | ~~Chuyển crawl sang `pins.json`/`products.json`~~ **Bỏ** (không còn dùng mốc ghim). Chỉ ghi vào bảng theo dõi: mã live, mã shop, mã streamer, ngành hàng, độ dài | Người A | 0,5 ngày | Bảng theo dõi |
| 2 | Xem và gán tay 33 phút theo [HUONG_DAN_GAN_NHAN.md](HUONG_DAN_GAN_NHAN.md): tự lập danh sách sản phẩm, gán cả đoạn `product` lẫn `highlight`; ghi thời gian gán thực tế; điền `docs/BAO_CAO_DU_LIEU_THU.md` | Người A | 2–3 ngày | Nhãn + báo cáo số đo (gồm số giờ công gán nhãn thực tế) |
| 3 | Tách audio 16 kHz, chạy PhoWhisper trên Kaggle (dataset **private**, không đẩy video), đo WER trên 5 phút gõ tay | Người C | 2–3 ngày, song song với 2 | `transcript.jsonl`, WER, tốc độ |
| 4 | Kiểm tra 3 điều kiện ở mục 3: ASR đủ tốt, `demo_khong_loi` dưới ~10%, công gán nhãn chịu được | Cả nhóm | cuối tuần | Đi tiếp hoặc đổi hướng |
| 5 | Cào mở rộng (mục 4) | Cả nhóm | sau khi đạt đủ 3 điều kiện | Bộ dữ liệu 10 giờ đầu |

## 3. Điều kiện để đi tiếp (cào thêm, dựng pipeline)

Chỉ cào thêm và dựng pipeline khi đợt 0 đạt **cả ba** điều sau:

1. WER của ASR đủ dùng để nhận ra câu nói về công dụng (ngưỡng cụ thể do người C đề xuất sau khi nghe thử).
2. `demo_khong_loi` dưới khoảng 10% số đoạn highlight.
3. Công gán nhãn thực tế (giờ công trên mỗi giờ video) cho phép hoàn thành 10 giờ đầu trong thời hạn của nhóm, khi đã không còn nhãn nháp từ mốc ghim.

Nếu không đạt: họp lại, xem xét thêm lại tín hiệu hình ảnh (đã bỏ ngày 2026-11-03) hoặc sửa định nghĩa highlight.

## 4. Tiêu chí chọn live khi cào mở rộng

- Dài từ 30 phút.
- Ít nhất 3 sản phẩm được giới thiệu.
- Streamer nói là chính, lời nói nghe rõ, nhạc nền không quá lớn.
- Nhiều streamer và ngành hàng khác nhau (mục tiêu 15–20 streamer).
- Ước lượng dung lượng: khoảng 450 MB cho 33 phút, tức 40 giờ ≈ 33 GB. Kiểm tra ổ đĩa trước khi chạy nhiều tiến trình song song.

## 5. Việc chưa làm, và lý do

- Dựng hạ tầng 2 luồng (PySpark trên Kaggle; Kafka, MinIO, PostgreSQL, Modal cho luồng dự đoán; thiết kế ở `KE_HOACH_GIAI_DOAN_1.md` mục 1.2, chốt 2026-11-20): chưa biết text-only có khả thi.
- Train model: chưa có nhãn.
- Dùng `extract_highlights.py` của bản crawl: nó chấm điểm theo mật độ chat và quà tặng, khác định nghĩa "công dụng" của nhóm.

## 6. Rủi ro cần nhớ

- Điều khoản sử dụng của TikTok khi cào live công khai. Giữ `data/` không công khai, dùng mã thay tên.
- Comment chứa `user_id` và `nickname` của người thật; không chia sẻ ra ngoài nhóm.
- Live công khai không có replay: bỏ lỡ buổi nào là mất buổi đó.
