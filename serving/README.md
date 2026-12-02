# serving/ (người B: Hạ tầng)


## Việc cần làm (không cần chờ model)

1. `docker-compose.yml`: Kafka, MinIO, PostgreSQL, chạy được trên laptop.
2. Web (FastAPI + Streamlit) có đăng nhập: upload video, xem danh sách highlight và phát clip.
3. Worker W1 (tách audio), W2 (gọi Modal), W3 (cắt clip + ghi DB).
4. App Modal **trả kết quả giả** đúng giao ước mục 3; khi model xong thì thay bằng `training/highlight/infer.py`. Chỉ deploy Modal thật sau khi đã đặt giới hạn chi tiêu.
5. Chọn nơi đặt máy chủ CPU (đang [CẦN CHỐT]).

## Dự kiến

```
serving/
├── docker-compose.yml
├── .env.example     # tên biến, không có giá trị thật
├── web/
├── workers/         # w1_audio.py, w2_modal.py, w3_clip.py
├── modal_app.py
└── db/schema.sql    # users, jobs, products, highlights
```
