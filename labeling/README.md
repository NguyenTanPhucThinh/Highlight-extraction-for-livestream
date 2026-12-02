# labeling/ (người A: Data)

Hướng dẫn gán nhãn: [docs/HUONG_DAN_GAN_NHAN.md](../docs/HUONG_DAN_GAN_NHAN.md). Định dạng đầu ra: [docs/GIAO_UOC_DU_LIEU.md](../docs/GIAO_UOC_DU_LIEU.md).

## Việc cần làm (theo thứ tự)

1. Đổi tên 7 live trong `data/` sang `data/raw/live_001/` … Bảng ánh xạ mã ↔ tên thật chỉ lưu trên Drive private.
2. Lập `data/index.csv` (cột ở `docs/KE_HOACH_THU_THAP_VA_LUU_TRU.md` mục 2.4).
3. Upload Drive private; upload Kaggle dataset private (chỉ `video.mp4` + `labels/`).
4. Cấu hình Label Studio (`label_config.xml`), gán 1–2 live đầu, ghi giờ công thực tế.
5. Script chuyển export Label Studio sang `labels/<live_id>.json` và kiểm tra các ràng buộc ở quy ước nhãn.

## Dự kiến

```
labeling/
├── label_config.xml
├── rename_lives.py      # bước 1
└── export_to_json.py    # bước 5
```
