# M9.5 MiniLM: bản thử CPU, không phê duyệt production

Từ thư mục gốc, dùng PowerShell và môi trường Python 3.12 riêng.
Bản xuất fit 139 nhãn R1, không phải một model của fold đánh giá.
Không gán F1 pilot cho bản này.
Ngưỡng decoder mặc định 0,50 chỉ dùng để thử kỹ thuật.

## 8. Xuất nếu chưa có artifact

Cần dữ liệu R1 và cache MiniLM như mô tả ở [điểm tiếp tục](../../training/README.md).
Không chạy lại vào thư mục có sẵn; dùng `--dest` với đường dẫn mới để đối chiếu.

```powershell
python -m pip install onnx==1.23.2 onnxruntime==1.32.0 onnxruntime-extensions==0.15.0 sentencepiece==0.2.3 pyarrow==26.0.1
python -m training.src.data.m95_export
```

SHA-256 bản thử Windows CPU: `1956a94640b88163a58acbcffdc376fdafc8814ec4269c3d6cc450745afb7d06` (123167844 byte).
Exporter kiểm tra sai số tuyệt đối không quá 1e-5 với cửa sổ 1, 2, 5, 64 đoạn rồi mới công bố thư mục.
Chỉ dùng manifest và model từ nguồn tin cậy; hash không thay thế chữ ký.

## 9. Chạy dịch vụ thử

```powershell
python -m pip install -r serving/requirements.txt pytest onnx==1.23.2 onnxruntime==1.32.0 onnxruntime-extensions==0.15.0
$env:M95_MODEL_DIR = "$env:LOCALAPPDATA\highlight-m95-r1-dev"
$env:M95_ARTIFACT = "$env:M95_MODEL_DIR\model.onnx"
python -m pytest -q tests/test_m95_service.py
$env:MODEL_INFERENCE_MODE = 'http'
$env:MODEL_ARTIFACT_URI = $env:M95_ARTIFACT
python -m uvicorn serving.model_service.app:app --host 127.0.0.1 --port 8001
```

## 10. Đo cục bộ trong terminal khác cùng môi trường

Cần FFmpeg có libx264 và FFprobe trong PATH.
Script tạo video màu đơn với audio im lặng trong thư mục tạm, dùng transcript tổng hợp riêng, không chép dữ liệu người dùng.

```powershell
python -m scripts.benchmark_m95 --runs 20
```

Sau một lượt làm nóng, 20 lượt đều ghép 4 chunk thành 82 đoạn, gọi HTTP thật qua HttpModelClient không fallback, trả khoảng 6 đến 158 giây và cắt stream-copy.
P50/P95 ghép và chấm điểm 360,72/378,59 ms; tính cả cắt và kiểm tra clip 480,16/502,07 ms.
Không tính tạo fixture, khởi động model, upload, STT, hàng đợi, lưu trữ hay Spark cluster.
Đây không phải phép đo chất lượng highlight hoặc bài B1-B4.

## Kiểm tra cụm khi có Docker

Dừng dịch vụ local trước và dùng terminal mới với cấu hình môi trường theo hướng dẫn stack.

```powershell
$env:M95_MODEL_DIR = "$env:LOCALAPPDATA\highlight-m95-r1-dev"
docker compose -f serving/docker-compose.yml -f serving/docker-compose.m95.yml --profile app config --quiet
docker compose -f serving/docker-compose.yml -f serving/docker-compose.m95.yml --profile app up --build
```

Overlay chỉ thử served_ai; STT mặc định vẫn mock.
Kiểm tra health, phiên bản model trên kết quả và không tính lượt rơi về mock.
Thực hiện [ma trận benchmark](se363-benchmark-runbook.md) riêng; B4 cần môi trường embedded tương thích, không dùng overlay ép served_ai.
Để quay lại mặc định, khởi động lại bằng Compose gốc trong terminal không đặt biến thử.
