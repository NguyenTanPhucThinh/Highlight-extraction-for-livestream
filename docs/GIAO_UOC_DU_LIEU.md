# Quy ước nhãn

## Schema 2.0: Hybrid Annotation (2026-12-17)

Áp dụng cho luồng offline theo [đặc tả mục 3](../training/DATA_PREPARATION_AND_MACHINE_LEARNING_TRAINING.md#3-quy-ước-hybrid-annotation).
Trong `data/Data_processed/labels/live_001.json` đến `live_007.json`, `start` và `end` là **index** từ 0, bao gồm cả hai đầu, không phải giây.
Không suy luận đơn vị từ kiểu số hoặc dùng bộ chuyển đổi này cho file giây bên dưới.
Giữ nguyên nguồn, lưu phiên bản và hash của transcript và nhãn.
Với cả `product` và `highlight`, giữ `start_idx`, `end_idx` và thêm `[start_sec, end_sec)` từ `transcript[start_idx].start` và `transcript[end_idx].end`.
Hai index bằng nhau biểu diễn một segment hợp lệ.
Mỗi highlight nằm trong đúng một khoảng sản phẩm có mã trong danh mục.
Khi đổi ASR, đối chiếu trục thời gian, ánh xạ lại bằng giây và review các biên mơ hồ thay vì sao chép index.

Bảng review có khóa `(live_id, transcript_version, annotation_version, segment_idx)` và lưu nguồn quyết định.
Khi chuyển đổi, chỉ gán `positive` (1) cho các segment của highlight cũ, còn lại `unlabeled` (-1).
Chỉ sau review mới có `negative` (0) và `uncertain` (-2).
Không tính nhãn âm số vào loss hay điểm đánh giá.

## Lịch sử: định dạng giây theo hướng dẫn 0.3 (không dùng để đọc bảy file trên)

Mỗi live một file `labels/<live_id>.json`. Thời gian tính bằng giây (float) từ đầu video.

```json
{
  "video_id": "live_001",
  "annotator": "an",
  "guideline_version": "0.3",
  "products": [
    {"product_id": "p1", "name": "Son kem lì màu đỏ gạch"},
    {"product_id": "p2", "name": "Kem chống nắng nâng tông"}
  ],
  "segments": [
    {"type": "product",   "start": 125.0, "end": 410.0, "product_id": "p1", "note": ""},
    {"type": "highlight", "start": 160.0, "end": 215.0, "note": "swatch son"},
    {"type": "product",   "start": 410.0, "end": 600.0, "product_id": "p2", "note": ""}
  ]
}
```

| Trường | Ý nghĩa |
|---|---|
| `video_id` | Mã live, trùng tên file |
| `annotator` | Mã người gán |
| `guideline_version` | Phiên bản `HUONG_DAN_GAN_NHAN.md` đã dùng |
| `products` | Danh sách sản phẩm người gán tự lập khi xem video |
| `segments` | Các đoạn `product` và `highlight` |

Ràng buộc:
- `start < end`; `segments` sắp xếp theo `start`.
- Các đoạn `product` không chồng nhau; các đoạn `highlight` không chồng nhau.
- Mỗi `highlight` nằm trọn trong một đoạn `product`, không ghi `product_id` (lấy theo đoạn `product` chứa nó).
- Mỗi `product_id` trong `segments` phải có trong `products`, hoặc là `"unknown"` khi không xác định được sản phẩm.
