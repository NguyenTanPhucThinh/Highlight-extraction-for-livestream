# training/ (người C: Model)

Luồng A, chạy trên Kaggle (notebook đọc Kaggle dataset private). Thiết kế model: [docs/KE_HOACH_GIAI_DOAN_1.md](../docs/KE_HOACH_GIAI_DOAN_1.md) mục 1.1.

## Việc cần làm (không cần chờ nhãn)

1. ASR: tách audio 16 kHz + PhoWhisper cho 7 live, gõ tay 5 phút để đo WER.
2. Trích tên sản phẩm (LLM nhỏ hoặc luật) từ transcript, so với danh sách gán tay khi có.
3. Notebook PySpark: transcript + labels → dataset Parquet train/val/test.
4. Model v1 + baseline; chạy thử bằng nhãn giả trước, nhãn thật khi A gán xong 1–2 live.
5. Hàm `predict()` theo định dạng đầu ra thống nhất với người B, để người B gọi trong app Modal.

## Dự kiến

```
training/
├── notebooks/       # 01_asr, 02_products, 03_dataset_spark, 04_train (chạy trên Kaggle)
└── highlight/       # code Python dùng chung cho notebook và Modal
    ├── model.py
    └── infer.py     # predict(audio_path) -> dict theo giao ước
```
