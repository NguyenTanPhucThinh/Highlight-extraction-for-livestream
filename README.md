# Highlight extraction cho livestream bán hàng tiếng Việt

Đồ án môn Phát triển ứng dụng cho nền tảng dữ liệu lớn. 
## Cấu trúc và người phụ trách

| Thư mục | Người | Nội dung |
|---|---|---|
| `crawler/` | Phúc Thịnh | Ghi livestream TikTok (đã có) |
| `labeling/` | Phúc Thịnh | Cấu hình Label Studio, script đổi mã live, chuyển export sang `labels/<live_id>.json`, kiểm tra file nhãn |
| `training/` | Đức Tài | Luồng A trên Kaggle: ASR, trích tên sản phẩm, PySpark tạo dataset, model v1, baseline, đánh giá, hàm `predict()` |
| `serving/` | Hoàng Thái | Luồng B: web + đăng nhập, Kafka, MinIO, PostgreSQL, worker W1–W3, app Modal |
| `docs/` | Cả nhóm | Kế hoạch, hướng dẫn gán nhãn |
| `data/` | Chỉ trên máy cá nhân | **Không đưa lên GitHub** (đã chặn trong `.gitignore`) |

