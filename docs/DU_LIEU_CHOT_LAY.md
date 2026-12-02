# Dữ liệu chốt lấy từ bản crawl

Ngày chốt (đề xuất): 2026-11-08. Trạng thái: **chờ cả nhóm xác nhận**. Lý do chi tiết nằm ở [DECISIONS.md](DECISIONS.md).

Nguyên tắc: chỉ lấy thứ chắc chắn dùng được. **Không dùng `popCardInfo` làm mốc ghim** vì chưa ai xác nhận nó nghĩa là gì (xem mục 6).

## 1. Lấy từ bản raw

| Dữ liệu | Lấy từ bản raw | Dùng để làm gì |
|---|---|---|
| Video và âm thanh | `video.mp4` (nguyên file) | Xem để gán nhãn, tách audio cho ASR, cắt clip demo |
| Độ dài phiên | `session_summary.json`: `duration_sec` | Kiểm tra độ dài video, thống kê |

Chỉ có hai thứ này. Mã shop, mã streamer, ngành hàng ghi tay vào bảng theo dõi chung, không lấy từ `room_info.json`.

## 2. Sinh thêm (không có trong bản crawl)

| Dữ liệu | Cách tạo | Người làm |
|---|---|---|
| Transcript ASR (câu + mốc thời gian) | Tách audio 16 kHz, chạy PhoWhisper trên Kaggle | Người C |
| Danh sách sản phẩm của từng live (mã nội bộ p1, p2… và tên) | Xem video, ghi tay | Người A |
| Nhãn `product` và `highlight` | Gán tay theo [HUONG_DAN_GAN_NHAN.md](HUONG_DAN_GAN_NHAN.md); toàn bộ đoạn `product` phải gán tay | Người A và cả nhóm |

## 3. Giữ thô, không dùng

Ở lại trong thư mục crawl, không đưa vào `data/raw/`, không dùng cho model:

| File | Chứa | Lý do không dùng |
|---|---|---|
| `events.jsonl` (kể cả các dòng `shopping`/`popCardInfo`) | comment, like, join, follow, share, viewer_count, sự kiện mua sắm | Chat thưa (1–4 comment/phút) và chứa dữ liệu cá nhân. `popCardInfo` chưa xác định được ý nghĩa nên không dùng |
| `timeline_1s.csv` | số liệu gom theo giây từ events | Suy ra từ events |
| `room_info.json` | thông tin phòng, chủ kênh | Có danh tính thật, không có danh sách hàng |
| `session_summary.json` (trừ `duration_sec`) | tổng kết phiên | Chỉ để tham khảo |

Giữ thô để sau này còn kiểm chứng `popCardInfo` nếu cần.

