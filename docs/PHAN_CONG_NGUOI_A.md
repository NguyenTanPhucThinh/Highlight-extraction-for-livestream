# Phân công Lấy dữ liệu thử 1–2 buổi live TikTok


## 1. Mục tiêu

Lấy đủ dữ liệu của **1–2 buổi live thật** trên TikTok và đo vài con số cơ bản, để nhóm biết các giả định trong kế hoạch có đúng không **trước khi** gán nhãn 40 giờ.

Việc này không phải thu thập dataset. Chỉ cần ít dữ liệu nhưng phải đủ và đúng.

## 2. Việc cần làm

### Bước 1: Xác nhận quyền truy cập (làm đầu tiên)

Mọi cách lấy dữ liệu đã chốt đều cần **tài khoản chủ shop TikTok**.

- [ ] Xác định nhóm có quyền truy cập **bao nhiêu shop**, của ai.
- [ ] Xin chủ shop đồng ý cho dùng dữ liệu cho đồ án (nên có tin nhắn hoặc email xác nhận).
- [ ] Báo kết quả cho cả nhóm ngay.

> **Nếu không có shop nào: dừng lại và báo nhóm**, đừng chuyển sang cào hoặc ghi màn hình live công khai. Cách đó không có danh sách sản phẩm và mốc ghim, lại vướng điều khoản sử dụng, nên nhóm phải xem lại nhiều quyết định đã chốt.

### Bước 2: Chọn buổi live

- [ ] Chọn 1–2 buổi live dài **30 phút trở lên**, có bán từ **3 sản phẩm** trở lên.
- [ ] Nếu có thể, chọn 2 buổi khác streamer hoặc khác ngành hàng.
- [ ] Kiểm tra buổi live còn trong hạn: replay tự xoá sau **khoảng 30 ngày**.

### Bước 3: Tải dữ liệu

| Dữ liệu | Lấy ở đâu | Lưu thành |
|---|---|---|
| Video | *TikTok Studio > LIVE > LIVE recordings / LIVE Center* > Download | `video.mp4` |
| Danh sách sản phẩm | *TikTok Shop Seller Center > LIVE Dashboard > Product Detail* | `products.json` |
| Mốc ghim sản phẩm | *LIVE Dashboard > Performance trends*, tải bảng dữ liệu xu hướng | `pins.json` |

Đường dẫn trên lấy từ [báo cáo khảo sát](bao_cao_du_lieu_livestream_highlight.md). Giao diện thật có thể khác, nếu khác thì ghi lại.

**Câu hỏi quan trọng nhất ở bước này:** file tải về có chứa mốc ghim không, hay mốc ghim chỉ hiện trên biểu đồ?
- Có trong file: ghi lại file có cột nào, và cách đổi sang `pins.json`.
- Chỉ trên biểu đồ: bấm từng marker, đọc thời gian và ghi tay. Ghi lại mỗi buổi mất bao lâu.

### Bước 4: Sắp xếp theo đúng cấu trúc

```
data/raw/live_001/
├── video.mp4
├── products.json
├── pins.json
└── meta.json
```

> `data/` **không đưa lên GitHub hay nơi công khai**. Chỉ chia sẻ trong nhóm.

`products.json`:
```json
{
  "video_id": "live_001",
  "products": [
    {"product_id": "p1", "sku": "...", "title": "Son kem lì ...", "price": 159000}
  ]
}
```

`pins.json`:
```json
{
  "video_id": "live_001",
  "source": "dashboard_export",
  "pins": [
    {"t": 125.0, "product_id": "p1"},
    {"t": 410.0, "product_id": "p2"}
  ]
}
```
`source` là `dashboard_export` nếu lấy từ file, `doc_tay` nếu đọc tay từ biểu đồ.

`meta.json`:
```json
{
  "video_id": "live_001",
  "shop": "ma_shop_01",
  "streamer": "ma_streamer_01",
  "category": "my_pham",
  "live_start": "2026-11-01T19:00:00+07:00",
  "duration_sec": 5400,
  "fps": 30,
  "resolution": "1280x720",
  "downloaded_at": "2026-11-05"
}
```
Dùng mã thay cho tên thật của shop và streamer.

### Bước 5: Căn thời gian mốc ghim với video

Đây là chỗ dễ sai nhất. `t` trong `pins.json` phải là **số giây tính từ đầu file video**, trong khi dashboard có thể ghi theo giờ thực.

- [ ] Đổi: `t = giờ ghim − giờ bắt đầu của video`.
- [ ] Kiểm tra: tua video tới **5 mốc ghim bất kỳ**, xem có đúng lúc sản phẩm đó được ghim trên màn hình không.
- [ ] Nếu lệch, ghi lại độ lệch và xem có phải lệch đều không (ví dụ replay bị cắt mất đoạn đầu).

### Bước 6: Xem video và đo các con số

Xem **ít nhất 30 phút** của mỗi buổi rồi điền bảng ở mục 3.


## 3. Mẫu báo cáo kết quả

Lưu thành `docs/BAO_CAO_DU_LIEU_THU.md`:

| Hạng mục | live_001 | live_002 |
|---|---|---|
| **Khả năng lấy dữ liệu** | | |
| Tải được video? Chất lượng (độ phân giải, có mất tiếng không)? | | |
| Lấy được danh sách sản phẩm? Bằng cách nào? | | |
| Mốc ghim có trong file không, hay phải đọc tay? | | |
| Thời gian lấy đủ dữ liệu một buổi (phút) | | |
| **Đặc điểm buổi live** | | |
| Độ dài (phút) | | |
| Số sản phẩm được bán / có trong danh sách | | |
| Thời gian trung bình mỗi sản phẩm (phút) | | |
| Mức độ nhạc nền và tạp âm (ít / vừa / nhiều) | | |
| **Đo trên 30 phút đã gán** | | |
| Số đoạn công dụng | | |
| Độ dài trung bình đoạn công dụng (giây) | | |
| Số đoạn `demo_khong_loi` và tỉ lệ (%) | | |
| Mốc ghim lệch so với lúc bắt đầu giới thiệu (giây, trung bình) | | |
| Tỉ lệ sản phẩm được giới thiệu mà không có mốc ghim (%) | | |


Cuối báo cáo trả lời ngắn 3 câu:
1. Dữ liệu có lấy đủ và lặp lại được cho khoảng 30–40 buổi không?
2. Mốc ghim có đủ tốt để tạo nhãn nháp không?
3. Định nghĩa "công dụng" có chỗ nào khó áp dụng không?

## 4. Hoàn thành khi

- [ ] Có 1–2 thư mục `data/raw/live_xxx/` đủ 4 file, đã kiểm tra căn thời gian.
- [ ] Đã điền `docs/BAO_CAO_DU_LIEU_THU.md`.
- [ ] Đã ghi vào `docs/DECISIONS.md`: số shop có quyền truy cập, cách lấy mốc ghim.

## 5. Báo nhóm ngay nếu

- Không có tài khoản shop nào, hoặc chủ shop không đồng ý.
- Không tải được replay, hoặc video mất tiếng hay bị cắt.
- Mốc ghim không lấy được, kể cả đọc tay.
- Streamer rất ít khi ghim sản phẩm, vì khi đó không dùng mốc ghim để gắn sản phẩm được.
