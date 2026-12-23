# Hướng dẫn gán nhãn highlight livestream

## Phiên bản 1.0 (2026-12-17): áp dụng cho đợt review mới

1. Đọc từng segment cùng các câu trước và sau trong cùng live, kiểm tra video hoặc audio khi cần và có nguồn.
2. Xác định khoảng giới thiệu hoặc bán một sản phẩm cụ thể; một sản phẩm có thể xuất hiện nhiều lần và có thể có khoảng không bán hàng.
3. Chọn highlight có giá trị như clip độc lập và nằm trọn trong đúng một khoảng sản phẩm.
   Ưu tiên công dụng, lợi ích, demo, nhưng chấp nhận cả so sánh, hướng dẫn hoặc nội dung bán hàng có giá trị độc lập khác.
   Giữ nguyên segment vừa nói giá vừa demo; không tự chọn chỉ vì có từ khóa, khuyến mãi hay lời khen.
4. Chọn index từ 0 đến hết segment cuối theo [schema 2.0](GIAO_UOC_DU_LIEU.md), kiểm tra biên và các khoảng liền nhau.
5. Ghi nguồn, phiên bản và quyết định trên từng segment: `positive` nếu nổi bật, `negative` nếu đã kiểm tra và loại, `uncertain` nếu thiếu bằng chứng.
   Giữ `unlabeled` cho phần chưa xem; không loại demo trực quan chỉ vì transcript thiếu thông tin.
6. Review lại cả các khoảng cũ trong phiên bản riêng, không ghi đè quyết định gốc hoặc coi gợi ý máy là xác nhận của người.

## Lịch sử: hướng dẫn 0.3 dưới đây chỉ để đối chiếu

> Phiên bản 0.3 (2026-10-30). Mọi thay đổi định nghĩa phải tăng số phiên bản và ghi vào `docs/DECISIONS.md`.
> Thay đổi so với 0.1: highlight là **đoạn nói về / demo công dụng** sản phẩm (không còn là cả đoạn giới thiệu); gán **2 mức**; **bỏ điểm 1–3**.
> Thay đổi so với 0.2: đoạn `highlight` **không ghi `product_id`** nữa; script tự điền theo đoạn `product` chứa nó.
> Gán nhãn do 1 người thực hiện cho toàn bộ dữ liệu (2026-12-02), không đo độ đồng thuận.

---

## 1. Gán cái gì

Mỗi livestream gán **2 loại đoạn**:

| Mức | Loại (`type`) | Ý nghĩa | Dùng để |
|---|---|---|---|
| 1 | `product` | **Đoạn sản phẩm**: toàn bộ khoảng thời gian streamer đang bán một sản phẩm | Ngữ cảnh để gắn đúng sản phẩm |
| 2 | `highlight` | **Đoạn công dụng**: phần bên trong đoạn sản phẩm mà streamer nói về hoặc demo công dụng của sản phẩm | Đây là **highlight** hệ thống cần tìm |

| Loại | Trường cần ghi |
|---|---|
| `product` | `start`, `end` (giây, tính từ đầu video), `product_id` (mã trong `products.json`, hoặc `unknown`) |
| `highlight` | Chỉ `start`, `end`. **Không ghi `product_id`**: script tự lấy từ đoạn `product` chứa nó |

Đoạn `highlight` **phải nằm trọn trong đúng một** đoạn `product`. Script sẽ báo lỗi nếu highlight nằm ngoài hoặc vắt qua ranh giới hai đoạn sản phẩm.

Không chấm điểm. Top-k highlight sau này xếp theo **độ tự tin của model** (tham khảo thêm độ dài đoạn).

---

## 2. Mức 1: Đoạn sản phẩm (`product`)

### 2.1. Bắt đầu
Thời điểm sớm nhất xảy ra một trong các việc:
- Streamer **nói tên hoặc mô tả** sản phẩm với ý giới thiệu ("giờ mình qua em son này nhé…").
- Streamer **cầm, giơ, mặc thử hoặc đưa sản phẩm lên khung hình** để nói về nó.
- Streamer **ghim sản phẩm / bảo khách bấm vào giỏ số X**. Mốc ghim trong `pins.json` là gợi ý tốt, nhưng **không phải lúc nào cũng trùng** điểm bắt đầu: streamer có thể giới thiệu trước rồi mới ghim, hoặc ghim sẵn rồi mới nói. Luôn đối chiếu với video.

Không tính: nhắc tên lướt qua khi đang nói sản phẩm khác ("lát nữa mình bán em kem chống nắng nha").

### 2.2. Kết thúc
Thời điểm sớm nhất xảy ra một trong các việc:
- **Chuyển sang sản phẩm khác** → `end` = `start` của đoạn mới.
- **Nói chuyện ngoài lề quá 30 giây** (chào khách, kể chuyện riêng) → `end` = lúc bắt đầu nói ngoài lề.
- Livestream **dừng hoặc mất hình** quá 10 giây.

Ngắt ngoài lề **dưới 30 giây** vẫn tính trong đoạn.

### 2.3. Trường hợp đặc biệt
| Tình huống | Cách gán |
|---|---|
| Quay lại sản phẩm cũ sau sản phẩm khác | Đoạn **mới**, dùng lại `product_id` cũ |
| Hai đoạn cùng sản phẩm cách nhau < 30 giây ngoài lề | **Gộp** thành một đoạn |
| Combo / nhiều sản phẩm cùng lúc | Một đoạn, `product_id` = sản phẩm **chính**; ghi chú `combo` |
| Sản phẩm không có trong `products.json` | `product_id = "unknown"`, ghi tên vào ghi chú |
| Đoạn dài dưới 20 giây | **Không gán** |

---

## 3. Mức 2: Đoạn công dụng (`highlight`)

### 3.1. Tính là công dụng
Streamer đang làm một trong các việc sau **về sản phẩm của đoạn đó**:
- **Nói sản phẩm dùng để làm gì / giúp được gì**: "kem này giúp mờ thâm", "nồi này nấu cơm nhanh, không dính", "áo này mặc mát, thấm mồ hôi".
- **Giải thích vì sao có công dụng đó**, nếu gắn trực tiếp với công dụng: "có vitamin C nên làm sáng da".
- **Demo / thử để cho thấy công dụng**: swatch son lên tay, thoa kem, mặc thử, nấu thử, đổ nước thử chống thấm… Nếu streamer demo mà **không nói gì về công dụng** (chỉ có nhạc nền, hoặc nói chuyện khác), vẫn gán `highlight` nhưng ghi `note` là **`demo_khong_loi`**. Model của nhóm chỉ dùng transcript nên không bắt được các đoạn này; nhóm cần đếm chúng để viết phần hạn chế trong báo cáo.
- **So sánh trước – sau** hoặc so với sản phẩm khác **về công dụng**.

### 3.2. Không tính là công dụng
- Giá, khuyến mãi, mã giảm giá, flash sale, "chốt đơn".
- Phí ship, thời gian giao, đổi trả, bảo hành.
- Size, màu, mẫu mã, số lượng còn lại — **trừ khi** đang nói về công dụng ("màu này lên da sáng hơn" → tính).
- Đọc thành phần / thông số **không kèm công dụng** ("thành phần gồm nước, glycerin…").
- Trả lời chat không liên quan công dụng.
- Khen chung chung không nói được công dụng gì ("đẹp lắm", "xịn lắm mọi người ơi").

### 3.3. Ranh giới
- **Bắt đầu**: câu nói đầu tiên về công dụng, hoặc lúc bắt đầu demo.
- **Kết thúc**: khi chuyển sang nội dung ở mục 3.2 hoặc sang sản phẩm khác.
- Hai đoạn công dụng của **cùng sản phẩm** cách nhau **dưới 10 giây** → **gộp** thành một.
- Đoạn công dụng dài **dưới 5 giây** → **không gán**.
- Một đoạn sản phẩm có thể có **0, 1 hoặc nhiều** đoạn công dụng.

### 3.4. Độ chính xác thời gian
- Làm tròn đến **1 giây**.
- Khi không chắc, dùng transcript để tìm **câu nói đầu tiên / cuối cùng** về công dụng.

---

## 4. Quy trình gán (từng livestream)

1. **Chuẩn bị**: thư mục `data/raw/<video_id>/` có `video.mp4`, `products.json`, `pins.json` (mốc ghim sản phẩm từ TikTok LIVE Dashboard) và (nếu đã chạy ASR) `transcript.jsonl`. Nếu có nhãn nháp tạo từ mốc ghim thì mở nhãn nháp đó để sửa, không gán từ đầu.
2. **Xem lướt** ở tốc độ 2x để nắm danh sách sản phẩm được nói tới.
3. **Lượt 1 – gán đoạn sản phẩm** ở tốc độ 1.5x.
4. **Lượt 2 – gán đoạn công dụng**: chỉ xem lại bên trong từng đoạn sản phẩm, ở tốc độ 1–1.25x, đối chiếu transcript.
5. **Xuất nhãn** thành `data/labels/<video_id>.json` theo mục 6.
6. Ghi thời gian đã mất vào bảng theo dõi.

Ước lượng: 1 giờ livestream mất khoảng 1.5–2 giờ gán (2 lượt). Đo lại sau 2 video đầu.

---

## 5. Công cụ

### Cách A: Label Studio (khuyến nghị)
Chạy bằng Docker:
```bash
docker run -it -p 8080:8080 -v ${PWD}/labelstudio-data:/label-studio/data heartexlabs/label-studio:latest
```
Mở `http://localhost:8080`, tạo project, vào **Settings → Labeling Interface → Code** và dán:
```xml
<View>
  <Video name="video" value="$video" timelineHeight="140"/>
  <TimelineLabels name="segment" toName="video">
    <Label value="product" background="#2E86DE"/>
    <Label value="highlight" background="#E67E22"/>
  </TimelineLabels>
  <TextArea name="product_id" toName="video" perRegion="true"
            placeholder="chỉ điền cho đoạn product: p1 hoặc unknown" maxSubmissions="1"/>
  <TextArea name="note" toName="video" perRegion="true" placeholder="ghi chú (combo, tên sp unknown...)"/>
</View>
```
Lưu ý (chưa kiểm chứng trên phiên bản nhóm cài):
- `TimelineLabels` cho video là tính năng tương đối mới; nếu không có, cập nhật Label Studio lên bản mới nhất.
- Kết quả xuất ra có thể tính theo **frame** → chia cho FPS để đổi sang giây.
- Nếu trường `perRegion` không hiển thị đúng, dùng Cách B cho `product_id` và chỉ dùng Label Studio để lấy ranh giới.

### Cách B: Bảng tính + trình phát video (dự phòng)
Mở video bằng VLC/MPV, ghi vào Google Sheets/Excel (cột `product_id` để trống ở dòng `highlight`):
```
video_id | type | start | end | product_id | note
```
Xuất CSV rồi chuyển sang JSON.

---

## 6. Định dạng file nhãn

`data/labels/<video_id>.json`
```json
{
  "video_id": "live_001",
  "annotator": "an",
  "guideline_version": "0.3",
  "segments": [
    {"type": "product",   "start": 125.0, "end": 410.0, "product_id": "p1", "note": ""},
    {"type": "highlight", "start": 160.0, "end": 215.0, "note": "swatch son"},
    {"type": "highlight", "start": 300.0, "end": 330.0, "note": ""},
    {"type": "product",   "start": 410.0, "end": 600.0, "product_id": "p2", "note": "combo"}
  ]
}
```
Yêu cầu:
- `start < end`; sắp xếp theo `start`.
- Các đoạn `product` **không chồng lên nhau**; các đoạn `highlight` **không chồng lên nhau**.
- Mỗi `highlight` nằm trọn trong đúng một đoạn `product`. Khi đọc file, script tự gán `product_id` của đoạn đó cho highlight (ở ví dụ trên cả hai highlight thành `p1`).

---

## 7. Kiểm tra file nhãn

Mỗi file nhãn phải qua script kiểm tra trong `labeling/` (chưa viết) trước khi đưa lên Kaggle. Script báo lỗi khi vi phạm các yêu cầu ở mục 6, ví dụ highlight không nằm trọn trong đúng một đoạn `product`. Sửa hết lỗi rồi mới giao file.

---

## 8. Câu hỏi thường gặp
- **Streamer vừa demo vừa nói giá?** Nếu vẫn đang demo thì vẫn tính công dụng; hết demo mà chỉ còn nói giá thì kết thúc đoạn công dụng.
- **Đọc review của khách về công dụng ("chị khách bảo dùng 2 tuần hết mụn")?** Tính là công dụng.
- **Nói công dụng của sản phẩm khác để so sánh?** Tính vào đoạn công dụng của sản phẩm đang bán nếu mục đích là làm nổi bật sản phẩm đó.
- **Không chắc là công dụng hay khen chung chung?** Hỏi: "câu này có cho người xem biết sản phẩm **làm được gì** không?" Có → công dụng.
- **Gặp tình huống không có trong hướng dẫn?** Ghi vào `note`, báo nhóm, bổ sung vào mục 2.3 hoặc 3.2.
