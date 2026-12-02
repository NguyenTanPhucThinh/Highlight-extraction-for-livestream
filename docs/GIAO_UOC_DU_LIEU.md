# Quy ước nhãn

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
