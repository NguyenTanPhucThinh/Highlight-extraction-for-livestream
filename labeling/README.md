# labeling/ 
Quy ước nhãn (đầu ra): [docs/GIAO_UOC_DU_LIEU.md](../docs/GIAO_UOC_DU_LIEU.md). Hướng dẫn gán: [docs/HUONG_DAN_GAN_NHAN.md](../docs/HUONG_DAN_GAN_NHAN.md).

Luồng: `transcript.jsonl` → `transcript_to_tasks.py` → Label Studio → export JSON → `export_to_json.py` → `data/labels/<live_id>.json`.

## 1. Chạy Label Studio

```powershell
cd labeling
"LS_PASSWORD=<mật-khẩu-của-bạn>" | Set-Content .env -Encoding ascii   # .env đã bị .gitignore chặn
docker compose up -d
```

Mở http://localhost:8080, đăng nhập `admin@local.test` + mật khẩu trong `.env` (đổi email bằng biến `LS_USER`). Dữ liệu nằm ở `labeling/ls-data/`.

## 2. Tạo project và nạp transcript

Transcript mỗi live là file jsonl, mỗi dòng một câu ASR: `{"start": 12.4, "end": 15.9, "text": "..."}` (giây).

```powershell
python transcript_to_tasks.py live_001=..\data\transcripts\live_001.jsonl live_002=..\data\transcripts\live_002.jsonl -o tasks.json
```

Trong Label Studio: **Create Project** → *Labeling Setup* → **Custom template** → dán nội dung `label_config.xml` → *Data Import* → upload `tasks.json`.

## 3. Cách gán (mỗi task = một live)

1. Gõ danh sách sản phẩm vào ô dưới cùng, mỗi dòng `p1 | Tên sản phẩm`.
2. Chọn nhãn `product`, bôi chọn từ câu đầu tới câu cuối của đoạn bán sản phẩm đó; điền `product_id` (`p1`, hoặc `unknown`) vào ô của đoạn.
3. Chọn nhãn `highlight`, bôi chọn đoạn nói về công dụng nằm trong đoạn product. **Không** điền `product_id`.
4. Submit.

Ranh giới nhãn là ranh giới câu ASR (không cắt giữa câu).

## 4. Xuất nhãn

Trong project: **Export** → **JSON** (không dùng JSON-MIN) → lưu thành `export.json`.

```powershell
python export_to_json.py export.json -o ..\data\labels --annotator an
```

Script đổi chỉ số câu thành giây và kiểm tra các ràng buộc của quy ước nhãn. Live nào có lỗi thì in `LỖI: ...` và **không ghi file**; sửa trong Label Studio rồi export lại. Thoát với mã 1 nếu có lỗi.

Kiểm tra script (không cần Label Studio): `python export_to_json.py --selftest` → in `selftest OK`.

