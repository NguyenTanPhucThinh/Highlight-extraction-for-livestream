# Data Preparation & Machine Learning Training

**Dự án:** Highlight Extraction for Vietnamese E-commerce Livestream

**Phiên bản:** 1.0 | **Ngày chốt:** 2026-12-17

**Phạm vi:** Chuẩn bị dữ liệu và huấn luyện ngoại tuyến
**Trạng thái:** Đã thống nhất phương án, chưa triển khai pipeline huấn luyện trong thư mục `training/` tại thời điểm khảo sát.

Tài liệu này ghi lại hiện trạng dữ liệu, các quyết định đã chốt và tiêu chí nghiệm thu từng giai đoạn.
Các cấu trúc thư mục, schema mới và cấu hình thí nghiệm bên dưới là mục tiêu triển khai, không phải kết quả đã chạy.

## Mục lục

1. [Bài toán và định nghĩa highlight](#1-bài-toán-và-định-nghĩa-highlight)
2. [Hiện trạng dữ liệu](#2-hiện-trạng-dữ-liệu)
3. [Quy ước Hybrid Annotation](#3-quy-ước-hybrid-annotation)
4. [Chuẩn bị dữ liệu bắt buộc](#4-chuẩn-bị-dữ-liệu-bắt-buộc)
5. [Cải thiện chất lượng dữ liệu](#5-cải-thiện-chất-lượng-dữ-liệu)
6. [Mô hình và chiến lược huấn luyện](#6-mô-hình-và-chiến-lược-huấn-luyện)
7. [Chia dữ liệu và chống rò rỉ](#7-chia-dữ-liệu-và-chống-rò-rỉ)
8. [Đánh giá và chọn mô hình](#8-đánh-giá-và-chọn-mô-hình)
9. [Môi trường huấn luyện](#9-môi-trường-huấn-luyện)
10. [Bàn giao cho serving](#10-bàn-giao-cho-serving)
11. [Cấu trúc thư mục mục tiêu](#11-cấu-trúc-thư-mục-mục-tiêu)
12. [Lộ trình và điều kiện nghiệm thu](#12-lộ-trình-và-điều-kiện-nghiệm-thu)

## 1. Bài toán và định nghĩa highlight

Mục tiêu là phát hiện các đoạn nổi bật trong video livestream bán hàng tiếng Việt đã ghi hình để người dùng có thể xem và tải xuống từng clip có nội dung tương đối hoàn chỉnh.

### Phân công giữa hai luồng

| Luồng | Trách nhiệm |
|---|---|
| A: Offline data & training | Kiểm kê, kiểm tra, gán nhãn, đánh giá ASR, tạo dataset PySpark, huấn luyện, đánh giá và xuất mô hình. |
| B: Runtime serving | Nhận video, lưu trên MinIO, tách audio, truyền sự kiện bằng Kafka, xử lý bằng Spark Structured Streaming, gọi STT và model service, tổng hợp khoảng highlight và cắt clip bằng FFmpeg. |

Hai luồng giao tiếp qua gói mô hình đã xuất và [giao ước inference](../docs/contracts/model-inference-contract.md).
Serving không import mã nguồn huấn luyện hoặc notebook và không huấn luyện trực tuyến.
Phạm vi runtime tuân theo [VISION.md](../VISION.md).

### Quy tắc gán nhãn

- `product`: Khoảng streamer giới thiệu, trình bày hoặc bán một sản phẩm cụ thể.
- `highlight`: Khoảng nội dung nổi bật nằm trọn trong đúng một khoảng `product`, có giá trị khi tách thành clip ngắn.
- Một sản phẩm có thể xuất hiện nhiều lần trong cùng livestream.
- Không bắt buộc mọi thời điểm trong livestream đều thuộc một sản phẩm.

**Ưu tiên công dụng, lợi ích và demo sản phẩm, nhưng không giới hạn tuyệt đối ở những nội dung này.**
Có thể chọn hướng dẫn sử dụng, thử nghiệm tính năng, so sánh trước và sau, điểm khác biệt hoặc nội dung bán hàng khác có giá trị độc lập.
Nếu một segment vừa nói giá, ưu đãi vừa thể hiện công dụng và được đánh giá là nổi bật, lấy nguyên segment để giữ ngữ cảnh.
Không mặc định mọi câu giảm giá, chốt đơn hay mọi câu chứa từ khóa công dụng đều là highlight.

| Ví dụ minh họa | Đánh giá dự kiến |
|---|---|
| Chào mọi người đã quay trở lại phiên live hôm nay. | Thường không phải highlight. |
| Sản phẩm này đang có giá 199 nghìn. | Thường không phải highlight nếu chỉ thông báo giá. |
| Chỉ với 199 nghìn, chiếc máy này có thể xay cả đá viên. | Highlight, giữ nguyên đoạn. |
| Để mình đổ nước trực tiếp lên sản phẩm cho mọi người xem. | Highlight nếu thuộc phần demo. |
| Mọi người nhìn này. | Cần ngữ cảnh, có thể cần đối chiếu video. |

Người gán nhãn đọc transcript cùng các câu xung quanh và kiểm tra audio/video khi cần, nếu có nguồn.
Clip đầu ra giữ hình ảnh và âm thanh gốc nếu video nguồn có âm thanh, hạn chế cắt giữa câu và không thêm phụ đề, nhạc, watermark, hiệu ứng hoặc thay đổi tốc độ.
Việc giữ âm thanh trong clip không đòi hỏi mô hình phiên bản đầu tiên phải phân tích âm thanh.

**Việc cần đồng bộ:** [Hướng dẫn gán nhãn cũ](../docs/HUONG_DAN_GAN_NHAN.md) giới hạn chặt hơn vào công dụng và demo, còn [giao ước dữ liệu cũ](../docs/GIAO_UOC_DU_LIEU.md) mô tả các trường thời gian tính bằng giây.
Cần cập nhật phiên bản các tài liệu đó và lưu lịch sử thay đổi trước đợt annotation mới.
Không diễn giải lại nhãn gốc bằng quy ước mới mà không ghi nhận phiên bản.

## 2. Hiện trạng dữ liệu

### 2.1. Dữ liệu thô

Dữ liệu nằm trong `data/Data_raw/live_001/` đến `data/Data_raw/live_007/`.
Bảng sau ghi số file theo định dạng có mặt trong bản local tại thời điểm khảo sát.

| Live ID | MP4 | JSONL | JSON | CSV |
|---|---:|---:|---:|---:|
| live_001 | 1 | 1 | 0 | 1 |
| live_002 | 1 | 0 | 0 | 0 |
| live_003 | 0 | 1 | 1 | 0 |
| live_004 | 0 | 1 | 2 | 1 |
| live_005 | 0 | 0 | 1 | 1 |
| live_006 | 0 | 1 | 1 | 1 |
| live_007 | 1 | 0 | 0 | 1 |

Ba MP4 có tổng dung lượng khoảng 1,46 GB.
Chưa tìm thấy video của `live_003`, `live_004`, `live_005` và `live_006` trong thư mục này.
Cần kiểm tra từng MP4 bằng FFprobe trước khi kết luận có audio sử dụng được và đồng bộ với transcript.
Dữ liệu tương tác và sản phẩm bổ sung không đồng nhất giữa các live, nên chưa dùng làm đầu vào mặc định của mô hình.

### 2.2. Dữ liệu đã xử lý

- `data/Data_processed/transcripts/<live_id>.jsonl`: Mỗi dòng chứa `start`, `end` tính bằng giây và `text`.
- `data/Data_processed/labels/<live_id>.json`: Chứa `products` và `segments` thuộc loại `product` hoặc `highlight`.
- Trong **file nhãn gốc hiện có**, `start` và `end` là chỉ số transcript bắt đầu từ 0, bao gồm cả hai đầu mút.

| Live ID | Mục sản phẩm | Segment | Khoảng highlight | Positive | Unlabeled | Thời lượng theo transcript |
|---|---:|---:|---:|---:|---:|---:|
| live_001 | 3 | 330 | 7 | 10 | 320 | 48:36 |
| live_002 | 1 | 200 | 24 | 48 | 152 | 38:18 |
| live_003 | 5 | 82 | 11 | 19 | 63 | 16:04 |
| live_004 | 1 | 211 | 23 | 47 | 164 | 41:47 |
| live_005 | 1 | 288 | 8 | 16 | 272 | 57:52 |
| live_006 | 2 | 258 | 7 | 16 | 242 | 44:41 |
| live_007 | 1 | 85 | 6 | 13 | 72 | 16:38 |
| **Tổng** | **14** | **1.454** | **86** | **169** | **1.285** | **Khoảng 4 giờ 24 phút** |

Thời lượng lấy từ thời điểm kết thúc cuối cùng của mỗi transcript, chưa được xác minh bằng thời lượng video.
Số mục sản phẩm chưa loại trừ trùng lặp giữa các live.
Có 29 khoảng highlight chỉ chứa một segment.
Theo kiểm tra chỉ số hiện tại, cả 86 khoảng highlight đều nằm trong đúng một khoảng sản phẩm.

**Có 169 Positive, 1.285 Unlabeled và 0 Negative đã xác nhận.**
Tỷ lệ 11,62% là tỷ lệ segment đã được đánh dấu highlight, không phải ước lượng tỷ lệ highlight thật.
Không được coi 1.285 segment chưa kiểm tra là Negative hay lấy tỷ lệ `1285 / 169` làm trọng số lớp.
Đây chưa phải dataset phân loại nhị phân hoàn chỉnh.

## 3. Quy ước Hybrid Annotation

**Quyết định: Phương án C, lưu cả transcript index và timestamp.**
Người gán nhãn chọn segment theo index, công cụ tự động tra cứu timestamp, còn vị trí lâu dài trên video dùng timestamp làm chuẩn.
Index luôn gắn với đúng phiên bản transcript.

| Thuộc tính | Quy ước |
|---|---|
| `start_idx`, `end_idx` | Số nguyên bắt đầu từ 0, bao gồm cả hai đầu mút. |
| `start_sec` | `transcripts[start_idx]["start"]` khi chuyển nhãn gốc. |
| `end_sec` | `transcripts[end_idx]["end"]` khi chuyển nhãn gốc. |
| Khoảng thời gian | `[start_sec, end_sec)` tính bằng giây từ đầu video. |
| Số segment | `end_idx - start_idx + 1`. |
| Thời lượng | `end_sec - start_sec`. |
| Quản lý phiên bản | Lưu phiên bản transcript, annotation, schema và hash nguồn. |
| Dữ liệu gốc | Không ghi đè. |

Một highlight có `start_idx == end_idx` là hợp lệ vì bao gồm toàn bộ segment đó.
Dữ liệu chỉ số `[102, 102]` không có nghĩa là clip dài 0 giây.
Lưu thêm timestamp không tự làm biên thời gian chính xác hơn ASR.

### 3.1. Schema chuẩn hóa đề xuất

Ví dụ dưới đây dùng thời gian minh họa, không phải trích xuất từ dữ liệu thật.

```json
{
  "live_id": "live_001",
  "schema_version": "2.0",
  "annotation_version": "1.0",
  "transcript_version": "v1",
  "index_base": 0,
  "index_end_inclusive": true,
  "timestamp_unit": "second",
  "annotation_status": "partially_reviewed",
  "products": [
    {"product_id": "p1", "name": "Sản phẩm A"}
  ],
  "segments": [
    {
      "type": "product",
      "product_id": "p1",
      "start_idx": 90,
      "end_idx": 150,
      "start_sec": 780.20,
      "end_sec": 1290.50
    },
    {
      "type": "highlight",
      "start_idx": 102,
      "end_idx": 104,
      "start_sec": 865.30,
      "end_sec": 891.60,
      "review_status": "positive",
      "annotation_source": "human"
    }
  ]
}
```

Lưu kết quả review cho **từng segment** trong bảng riêng, khóa theo `live_id`, `transcript_version`, `annotation_version` và `segment_idx`.
Chỉ có danh sách khoảng highlight sẽ không phân biệt được Negative với Unlabeled.

### 3.2. Trạng thái nhãn

| `review_status` | `label` | Ý nghĩa | Dùng tính supervised loss |
|---|---:|---|---|
| `positive` | 1 | Đã xác nhận highlight. | Có |
| `negative` | 0 | Đã kiểm tra và xác nhận không phải highlight. | Có |
| `unlabeled` | -1 | Chưa được kiểm tra. | Không |
| `uncertain` | -2 | Đã kiểm tra nhưng chưa đủ cơ sở kết luận. | Không |

Segment chưa rõ nhãn có thể cung cấp ngữ cảnh nhưng không được tính vào loss hoặc đánh giá như Negative.
Khi chuyển nhãn gốc, segment thuộc khoảng highlight nhận `positive`, phần còn lại nhận `unlabeled`.

### 3.3. Khi thay đổi ASR

1. Xác nhận đúng phiên bản transcript đã dùng để gán nhãn gốc.
2. Lưu timestamp trước khi thay đổi ASR, VAD, cách chia hoặc gộp segment.
3. Tạo phiên bản transcript mới, không ghi đè bản cũ.
4. Kiểm tra hai bản cùng trục thời gian video và xử lý độ lệch nếu có.
5. Ánh xạ khoảng thời gian chuẩn sang segment mới theo mức giao nhau về thời gian.
6. Rà soát các trường hợp biên không rõ, xung đột nhãn hoặc không tìm được segment tương ứng.
7. Lưu index mới và phiên bản ánh xạ, giữ nguyên thời gian chuẩn trừ khi người review chủ động hiệu chỉnh.

Không sao chép index giữa hai phiên bản ASR.
Không cần gán nhãn lại chỉ để bổ sung timestamp nếu transcript gốc vẫn đúng phiên bản.

## 4. Chuẩn bị dữ liệu bắt buộc

### P0.1. Kiểm kê dữ liệu

Tạo `data_inventory.csv` và `dataset_manifest.json` cho từng lần phát hành dataset.
Mỗi live cần có mã định danh, tình trạng video/audio/transcript/annotation, thời lượng, số segment, số sản phẩm, số mẫu theo từng trạng thái nhãn, phiên bản và hash nguồn.
Phân biệt rõ nguồn thiếu, nguồn chưa kiểm tra và nguồn đã xác nhận dùng được.

### P0.2. Kiểm tra tự động

| Nhóm | Nội dung kiểm tra |
|---|---|
| Transcript | JSONL hợp lệ, đủ trường, timestamp hữu hạn và không âm, `start < end`, thứ tự hợp lý, phát hiện text rỗng, lặp bất thường, chồng lấn hoặc độ dài bất thường. |
| Nhãn | JSON hợp lệ, `0 <= start_idx <= end_idx < segment_count`, không trùng hoặc xung đột nhãn, product tồn tại, mỗi highlight thuộc đúng một product. |
| Hybrid | Kiểm tra đối chiếu timestamp khi chuyển dữ liệu gốc, phiên bản nguồn, số segment và thời lượng, lưu dấu vết khi ánh xạ sang ASR khác. |
| Media | FFprobe đọc được video, audio stream, thời lượng, biên annotation và độ đồng bộ với transcript. |
| Review | Trạng thái hợp lệ, không có Positive và Negative mâu thuẫn, mọi segment đều có trạng thái. |

Lỗi làm sai nhãn hoặc sai ánh xạ phải chặn bước tạo dataset liên quan.
Cảnh báo được ghi lại để review, không tự động xóa mẫu.
Thiếu video không chặn dataset Text-only nếu transcript và nhãn hợp lệ, nhưng phải loại mẫu thiếu audio khỏi thí nghiệm cần audio.

Đầu ra: `validation_report.json`, `validation_errors.csv`, `validation_warnings.csv`.

### P0.3. Chuyển đổi Hybrid Annotation

Chuyển cả `product` và `highlight` của 7 live, đồng thời tạo bảng review cho từng segment.
Bước chuyển đổi chỉ thay đổi cách biểu diễn, không thay đổi ý nghĩa nhãn.
Trước khi review bổ sung, đối chiếu đủ 7 live, 1.454 segment, 86 khoảng highlight, 169 Positive và 1.285 Unlabeled.
Chạy lại với cùng đầu vào và cấu hình phải cho cùng kết quả.

### P0.4. Hoàn thiện nhãn

**Ưu tiên rà soát toàn bộ 1.285 segment chưa kiểm tra và kiểm tra lại 86 khoảng hiện có theo định nghĩa mới.**

1. Đọc segment và các câu trước, sau trong cùng live.
2. Xác định sản phẩm, nội dung nổi bật và ngữ cảnh cần giữ.
3. Đối chiếu audio hoặc video nếu cần và có nguồn.
4. Gán `positive`, `negative` hoặc `uncertain` và lưu nguồn review.
5. Kiểm tra ranh giới các khoảng liền kề, đánh dấu trường hợp cần thảo luận.

Chú ý các mẫu âm khó gây nhầm như câu khen chung chung, quảng cáo mạnh hoặc nhắc lại khuyến mãi nhưng không mang nội dung nổi bật khi tách riêng.
Không ép tỷ lệ Positive và Negative về 50:50 trong nhãn gốc.
Ưu tiên hoàn thành review trọn từng live để có vùng đánh giá đầy đủ.

### P0.5. Chuẩn hóa transcript

Giữ song song `text_raw` và `text_normalized`.
Chuẩn hóa Unicode NFC, khoảng trắng, ký tự điều khiển và các cách viết tắt hoặc đơn vị đo đã kiểm chứng.
Không xóa dấu tiếng Việt, con số, từ phủ định hay toàn bộ stopword một cách máy móc.
Không viết lại toàn bộ transcript bằng LLM khi chưa có kiểm chứng.
Không đảo thứ tự, xóa hoặc gộp segment làm mất liên kết nhãn.
Tách từ theo yêu cầu của từng checkpoint và tái sử dụng chính xác preprocessing khi inference.

### P0.6. Đánh giá ASR

Chọn audio có nhiều điều kiện âm thanh và tạo bản chép tay chuẩn, bắt đầu với 5 phút rồi mở rộng lên 15-30 phút nếu có thể.
Đo WER, CER, lỗi tên sản phẩm, từ mô tả công dụng, từ phủ định và độ lệch timestamp.
Ghi rõ chuẩn tách từ tiếng Việt và chuẩn hóa dùng khi tính WER.
So sánh ảnh hưởng của ASR đến chỉ số highlight cuối cùng thay vì chỉ chọn ASR có WER thấp nhất.
Kiểm tra sự khác biệt giữa ASR offline và STT provider lúc serving.
Không chạy lại toàn bộ ASR nếu chưa có bằng chứng cần thiết.

### P0.7. Xây dựng dataset PySpark

Kết hợp transcript, Hybrid Annotation, metadata sản phẩm, bảng review và manifest bằng PySpark.
Mục tiêu là chuẩn hóa schema, kiểm tra phép nối, xuất Parquet có thể tái lập và mở rộng khi thêm live.
Không suy diễn hiệu quả xử lý phân tán từ quy mô 7 live nếu chưa benchmark.

| Trường | Kiểu | Vai trò |
|---|---|---|
| `live_id` | String | Nhóm livestream, không dùng làm feature. |
| `segment_idx` | Integer | Thứ tự trong phiên bản transcript. |
| `start_sec`, `end_sec`, `duration_sec` | Double | Vị trí và thời lượng trên video. |
| `text_raw`, `text_normalized` | String | Văn bản gốc và bản chuẩn hóa. |
| `product_id`, `product_name` | String, nullable | Ngữ cảnh sản phẩm, dùng cho phân tích. |
| `highlight_id` | String, nullable | Liên kết với khoảng highlight, không dùng làm feature. |
| `label` | Integer | Một trong `-2`, `-1`, `0`, `1`. |
| `review_status`, `annotation_source` | String | Trạng thái và nguồn gán nhãn. |
| `audio_available`, `video_available` | Boolean | Media đã kiểm tra dùng được. |
| `transcript_version`, `annotation_version` | String | Truy vết nguồn. |

Xuất `segments.parquet`, `products.parquet`, `highlights.parquet`, `splits.json`, `dataset_manifest.json` và `dataset_statistics.json`.
Lưu phân chia theo từng fold trong `splits.json`, không gắn cứng một vai trò train/test cho toàn bộ các lần thử nghiệm.
Không sử dụng nhãn, ID, trạng thái review hoặc thông tin sản phẩm gán tay làm feature nếu runtime không có thông tin tương đương.

## 5. Cải thiện chất lượng dữ liệu

### P1.1. Mở rộng dữ liệu độc lập

Ưu tiên thêm live, người bán, ngành hàng, giọng vùng miền, phong cách trình bày, cách demo và điều kiện âm thanh thay vì chỉ chia nhỏ video hiện có.
Các mốc dưới đây là kế hoạch tham khảo, không bảo đảm một mức chính xác cụ thể.

| Số live | Mục tiêu |
|---:|---|
| 7 | Kiểm chứng quy trình và thiết lập baseline. |
| 15-20 | Kiểm tra khả năng tổng quát hóa bước đầu. |
| 30-50 | Đánh giá trên nhiều ngành hàng và người bán. |
| 100+ | Nghiên cứu mở rộng nếu đủ nguồn lực. |

### P1.2. Đo độ tin cậy của annotation

Cho người thứ hai gán nhãn độc lập khoảng 10-20% dữ liệu, bao gồm cả ví dụ dễ nhầm.
Đo Cohen's Kappa theo segment và mức giao nhau theo thời gian của các khoảng highlight.
Thảo luận bất đồng, cập nhật hướng dẫn và ghi phiên bản trước khi áp dụng thay đổi.

### P1.3. Ghi nguồn bằng chứng

Có thể bổ sung `evidence_type` với các giá trị `text`, `audio`, `visual`, `text_and_audio`, `multimodal` hoặc `unknown`.
Dùng thuộc tính này để phân tích lỗi khi text không biểu đạt đầy đủ hành động demo.
Không tự đổi highlight trực quan thành Negative chỉ vì transcript thiếu thông tin.

### P1.4. Khôi phục video còn thiếu

Tìm lại `live_003`, `live_004`, `live_005`, `live_006` để đánh giá ASR, trích xuất âm thanh và kiểm tra clip thật.
Nếu không tìm lại được, giữ transcript và annotation cho thí nghiệm Text-only.
Không commit video, audio, sự kiện thô, thông tin định danh người bán hay bí mật cấu hình vào Git.

## 6. Mô hình và chiến lược huấn luyện

**Tên bài toán:** Context-Aware Highlight Detection for Vietnamese E-commerce Livestreams using Text and Audio Features.

Đơn vị phân loại là segment transcript có thứ tự thời gian.
Mô hình nhận chuỗi `X = [x₁, ..., xₙ]` và trả một xác suất `pᵢ = P(yᵢ = 1 | X)` cho mỗi segment theo đúng thứ tự.
Phiên bản đầu dùng văn bản, phiên bản mở rộng thêm đặc trưng audio đồng bộ theo timestamp.
Spark và interval decoder quản lý cửa sổ, tổng hợp khoảng highlight và chuyển timestamp cho cutter.
Mô hình không tự sinh timestamp hoặc trực tiếp cắt video.

Ví dụ minh họa: sáu segment liên tiếp nhận điểm `[0.03, 0.18, 0.94, 0.91, 0.97, 0.15]`.
Ba segment giữa có điểm cao được đưa vào bước giải mã khoảng highlight, không phải ba clip độc lập mặc định.

### 6.1. Chiến lược học

Ưu tiên **Supervised Learning sau khi hoàn thiện nhãn**, kết hợp Transfer Learning thay vì huấn luyện mô hình ngôn ngữ từ đầu.
Chỉ dùng `label ∈ {0, 1}` cho supervised loss.
Nếu chưa hoàn tất annotation, có thể thử Active Learning để chọn mẫu khó hoặc bất đồng giữa các mô hình cho người review.
Không tự biến dự đoán thành ground truth và không dùng tập test để chọn mẫu huấn luyện.
Positive-Unlabeled Learning là hướng bổ sung, không thay thế validation và test đã review đầy đủ.
Không giả định 169 Positive hiện có là mẫu ngẫu nhiên đại diện cho mọi highlight thật.

### 6.2. Danh mục thí nghiệm

| ID | Mô hình | Ưu tiên |
|---|---|---|
| M0 | Rule-based theo định nghĩa highlight | Bắt buộc |
| M1 | TF-IDF + Logistic Regression | Bắt buộc |
| M2 | Frozen Sentence Encoder + Classifier | Bắt buộc |
| M3 | PhoBERT fine-tuning | Bắt buộc |
| M4 | Frozen Encoder + BiGRU | Ưu tiên cao |
| M5 | Text + Audio Feature Fusion | Mở rộng có điều kiện |

Chọn mô hình cuối bằng thực nghiệm, không mặc định mô hình phức tạp nhất là tốt nhất.

### M0. Rule-based

Tạo mốc so sánh bằng cụm từ như `có tác dụng`, `có khả năng`, `giúp`, `chống`, `mình thử`, `mọi người nhìn`, `trước và sau`.
Ghi rõ quy tắc chấm điểm và các trường hợp dễ nhầm.
Mock predictor trong serving thiên về giảm giá và chốt đơn nên không dùng kết quả mock làm bằng chứng chất lượng AI.

### M1. TF-IDF + Logistic Regression

Kết hợp word n-gram `(1, 2)` và character n-gram `(3, 5)`, regularization L2, thử `class_weight=None` và `balanced`.
Huấn luyện bằng CPU và phân tích các từ hoặc cụm ký tự ảnh hưởng mạnh đến kết quả.
Có thể thử Linear SVM nếu còn thời gian, kèm hiệu chỉnh xác suất nếu dùng cho serving.

### M2. Frozen Sentence Encoder + Classifier

Ưu tiên thử sớm vì chỉ có 7 live độc lập.
Các ứng viên gồm `keepitreal/vietnamese-sbert`, `intfloat/multilingual-e5-small` và `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`.
Kiểm tra license, cách chuẩn hóa đầu vào và khả năng triển khai CPU của từng checkpoint.
Giữ nguyên encoder, cache embedding theo hash đầu vào, phiên bản encoder và preprocessing, sau đó huấn luyện Logistic Regression hoặc MLP nhỏ.

### M3. PhoBERT fine-tuning

Checkpoint ưu tiên: `vinai/phobert-base-v2`.
Quy trình: tách từ tiếng Việt, tokenizer, PhoBERT encoder, biểu diễn câu, dropout, linear classifier và sigmoid khi inference.

| Tham số | Giá trị khởi điểm |
|---|---|
| Max sequence length | 128 hoặc 256, trong giới hạn checkpoint. |
| Batch size | 8 hoặc 16. |
| Learning rate | `1e-5`, `2e-5`, `3e-5`. |
| Optimizer | AdamW, weight decay `0.01`. |
| Epochs | 3-10, early stopping sau 2-3 epoch không cải thiện. |
| Dropout | 0.1-0.3. |
| Loss | BCEWithLogitsLoss, thử thêm trọng số khi cần. |
| Precision | BF16 hoặc FP16 nếu tương thích. |

Thử lần lượt chỉ train classification head, mở một số layer cuối và fine-tune toàn bộ với learning rate thấp.
Không chạy tìm kiếm toàn bộ tổ hợp tham số ngay từ đầu vì validation nhỏ.
Dùng logits trực tiếp cho `BCEWithLogitsLoss`, chỉ chuyển sang xác suất khi đánh giá hoặc inference.

### M4. Frozen Encoder + BiGRU

Một câu như “Chỉ mất khoảng ba giây thôi” có thể trở thành phần quan trọng của demo khi câu kế tiếp cho biết đá đã được xay nhuyễn.
Dùng encoder đóng băng để mã hóa từng segment, đưa chuỗi embedding vào BiGRU rồi dùng linear classifier để dự đoán từng vị trí.

| Tham số | Giá trị thử nghiệm |
|---|---|
| Hidden size | 64 hoặc 128. |
| Số layer | 1. |
| Dropout | 0.2 trên biểu diễn hoặc classifier. |
| Window / stride | 16/8, 32/16, 64/32 segment. |
| Loss | Masked BCE, thử thêm trọng số theo dữ liệu train. |

Mask padding, Unlabeled và Uncertain khỏi loss.
Không tạo cửa sổ vượt ranh giới live và không tính lặp điểm đánh giá cho các segment trong vùng chồng lấn.
So sánh với cấu hình serving hiện tại: `MODEL_WINDOW_SEGMENTS=64`, `MODEL_WINDOW_STRIDE=32`, `MODEL_CONFIDENCE_THRESHOLD=0.50`.
BiGRU sử dụng ngữ cảnh tương lai, vì vậy cần đo thời gian chờ trước khi chốt highlight và xử lý cửa sổ cuối chưa đầy.

### M5. Text + Audio Feature Fusion

Chỉ mở rộng sau khi có baseline Text-only và âm thanh được kiểm tra đồng bộ.
Ba MP4 hiện có phù hợp để thử tính khả thi, chưa đủ cơ sở kết luận hiệu quả tổng quát.

1. Trích xuất WAV hoặc FLAC 16 kHz mono, giữ bản gốc và trục thời gian.
2. Ánh xạ âm thanh vào từng segment bằng `start_sec` và `end_sec`.
3. Trích xuất RMS energy, pitch/F0, biến thiên pitch, MFCC, zero crossing rate, spectral centroid, khoảng dừng, tốc độ nói và tỷ lệ im lặng.
4. Thử kết hợp đặc trưng âm thanh với text embedding bằng phép nối vector rồi huấn luyện MLP hoặc GRU.
5. Nếu đủ dữ liệu, thử audio encoder đóng băng như Wav2Vec2, HuBERT hoặc WavLM.
6. So sánh Text-only và Text + Audio trên **cùng tập live có audio, cùng nhãn và cùng cách chia fold**.

Thư viện ứng viên: Librosa, Torchaudio, Parselmouth và OpenSMILE nếu license phù hợp.
Cần đánh giá nhiễu do nhạc nền, tiếng môi trường và thay đổi âm lượng giữa các phiên.
Không mặc định nói to hoặc hào hứng là highlight.
Visual AI chưa thuộc phạm vi bắt buộc.

## 7. Chia dữ liệu và chống rò rỉ

### 7.1. Leave-One-Livestream-Out Cross Validation

Chia theo `live_id`, không chia ngẫu nhiên từng segment.
Mỗi live lần lượt làm test một lần.

| Fold | Test | Train và validation |
|---|---|---|
| 1 | live_001 | 6 live còn lại |
| 2 | live_002 | 6 live còn lại |
| 3 | live_003 | 6 live còn lại |
| 4 | live_004 | 6 live còn lại |
| 5 | live_005 | 6 live còn lại |
| 6 | live_006 | 6 live còn lại |
| 7 | live_007 | 6 live còn lại |

Trong mỗi fold có thể dùng 5 live train và 1 live validation hoặc validation lồng nhau theo nhóm nếu đủ tài nguyên.
Chọn hyperparameter, threshold và quy tắc hậu xử lý chỉ trên validation nội bộ.
Nếu nhiều live của cùng một người bán, cân nhắc gom theo người bán để đánh giá khả năng tổng quát sang người mới.
Ghi rõ giới hạn do chỉ có 7 nhóm và dành live mới chưa từng sử dụng để xác nhận cuối nếu thu thập được.

### 7.2. Quy tắc chống rò rỉ dữ liệu

- Chia tập trước khi tạo cửa sổ, augmentation hoặc oversampling.
- Không để cùng video, kể cả các phiên bản ASR khác nhau, xuất hiện ở các tập khác nhau.
- Chỉ fit TF-IDF, scaler, trọng số lớp và các phép biến đổi học từ dữ liệu trên train của từng fold.
- Không sử dụng nhãn, ID hay metadata gán thủ công làm đầu vào dự đoán.
- Không chọn threshold hoặc chỉnh mô hình bằng kết quả test.
- Lưu seed, danh sách live theo fold, cấu hình, phiên bản dữ liệu, checkpoint và dự đoán ngoài tập train.

### 7.3. Mất cân bằng lớp

Chỉ đo tỷ lệ lớp sau khi đã xác nhận Negative.
Có thể thử class weighting, weighted BCE, focal loss, balanced sampling, hard negative mining và điều chỉnh threshold trên validation.
Thử từng kỹ thuật độc lập trước khi kết hợp.
Với weighted BCE, `pos_weight = negative_train_count / positive_train_count` chỉ tính trên các nhãn đã xác nhận của fold train.
Nếu một fold thiếu một lớp, báo rõ và xem lại dữ liệu hoặc cách chia thay vì tiếp tục tính trọng số không hợp lệ.

## 8. Đánh giá và chọn mô hình

### 8.1. Cấp segment

Báo cáo Positive-class F1, Average Precision (AP), Precision, Recall và confusion matrix.
Accuracy và ROC-AUC chỉ là chỉ số bổ sung.
Chỉ đánh giá trên các segment đã xác nhận, không tính dự đoán Positive trên Unlabeled là False Positive.
Tìm threshold trên validation, có thể bắt đầu từ 0.20 đến 0.80 với bước 0.10.
Báo cáo kết quả từng live, trung bình, độ lệch chuẩn và kết quả gộp từ dự đoán ngoài tập train.
Ghi rõ trường hợp metric không xác định do thiếu lớp.

### 8.2. Cấp khoảng highlight

Dùng Temporal Intersection over Union giữa khoảng dự đoán `P` và khoảng chuẩn `G` trên cùng trục thời gian.

```text
intersection = max(0, min(P.end, G.end) - max(P.start, G.start))
union = duration(P) + duration(G) - intersection
tIoU = intersection / union
```

Đánh giá tại các ngưỡng `0.3`, `0.5` và `0.7`.
Ghép prediction và ground truth một-một để không tính nhiều clip đúng từ cùng một highlight.
Chỉ đánh giá trên live hoặc vùng thời gian đã được review đầy đủ.
Báo cáo Event Precision, Recall, F1, mean tIoU, sai số biên bắt đầu/kết thúc và Recall@K nếu hệ thống xếp hạng clip.

### 8.3. Clip đầu ra và hiệu năng

Xem thủ công clip để kiểm tra nội dung có thực sự nổi bật, đủ ngữ cảnh, không thiếu phần demo quan trọng, không cắt giữa câu, không trùng lặp quá mức và giữ hình ảnh, âm thanh đồng bộ.
Phân biệt lỗi ASR, lỗi phân loại, lỗi ghép khoảng và sai lệch khi FFmpeg stream copy theo keyframe.
Đo kích thước model, thời gian train, peak VRAM, thời gian tải model, RAM, throughput, CPU/GPU latency và P50/P95.
Với mô hình ngữ cảnh, đo thêm thời gian đến highlight đầu tiên.

| Model | F1 dương | AP | Event F1@0.5 | CPU P95 | Kích thước |
|---|---:|---:|---:|---:|---:|
| M0 Rule-based | TBD | TBD | TBD | TBD | TBD |
| M1 TF-IDF + LR | TBD | TBD | TBD | TBD | TBD |
| M2 Embedding + Classifier | TBD | TBD | TBD | TBD | TBD |
| M3 PhoBERT | TBD | TBD | TBD | TBD | TBD |
| M4 Embedding + BiGRU | TBD | TBD | TBD | TBD | TBD |
| M5 Text + Audio | TBD | TBD | TBD | TBD | TBD |

`TBD` là giá trị chưa đo, không phải kết quả thực nghiệm.
Ưu tiên chất lượng trên live mới, khả năng xác định khoảng và độ ổn định giữa các live, sau đó cân nhắc chi phí CPU, độ trễ, tích hợp Spark và bảo trì.
Không mặc định mô hình có F1 cao nhất là phương án triển khai tốt nhất.

## 9. Môi trường huấn luyện

**Chốt sử dụng local NVIDIA GeForce RTX 5060 Ti 16 GB làm môi trường chính.**
Kết quả kiểm kê phần cứng tại thời điểm khảo sát: `16311 MiB` VRAM, driver `610.88`.
Đã nhận diện GPU bằng `nvidia-smi`, chưa xác nhận môi trường PyTorch chạy CUDA thành công.

| Công việc | Môi trường |
|---|---|
| Validation, chuẩn hóa, PySpark, TF-IDF, LR | Local CPU |
| ASR, embedding, PhoBERT, BiGRU, audio encoder | Local GPU khi phù hợp |
| Audio feature extraction, export | Local CPU/GPU tùy thao tác |
| Benchmark triển khai | CPU, phù hợp mục tiêu laptop 4 lõi và 15 GiB RAM |
| Chia sẻ notebook, kiểm tra tái lập và chạy dự phòng | Kaggle tùy chọn |

Local phù hợp với quy mô thí nghiệm, không phụ thuộc quota GPU, thuận tiện debug, lưu checkpoint và giữ dữ liệu trên máy.
Kaggle chỉ dùng khi cần tài nguyên bổ sung hoặc chia sẻ thí nghiệm với dữ liệu được phép sử dụng trong dataset private.
Không đưa thông tin định danh, raw events hoặc bí mật cấu hình không cần thiết lên nền tảng ngoài.

### Công cụ dự kiến

- Python 3.11 với môi trường riêng cho training.
- PyTorch build hỗ trợ Blackwell `sm_120`, chẳng hạn bản CUDA 12.8 trở lên có hỗ trợ kiến trúc này.
- Transformers, Sentence Transformers, PyVi hoặc VnCoreNLP theo checkpoint.
- Scikit-learn, PySpark, Pandas, PyArrow và Parquet.
- Librosa, Torchaudio và thư viện âm học theo nhu cầu.
- Matplotlib, Seaborn, JupyterLab hoặc VS Code.
- MLflow local hoặc nhật ký thí nghiệm có cấu trúc, YAML và Pytest.
- ONNX, TorchScript hoặc Safetensors theo adapter thực tế.

Trước khi train, xác nhận PyTorch nhận đúng GPU, chạy phép tính CUDA thực tế, kiểm tra mixed precision và khóa phiên bản dependency.
Không cài toàn bộ môi trường training vào serving.

## 10. Bàn giao cho serving

### 10.1. Giao diện suy luận

Theo [predictors.py](../serving/model_service/predictors.py), predictor TorchScript hiện nhận `List[str]` và trả tensor xác suất một chiều.
ONNX hiện nhận một `tensor(string)[batch]` và trả một tensor số thực `[batch]`.
Mỗi segment phải nhận đúng một xác suất hữu hạn trong `[0, 1]` theo thứ tự đầu vào.

PhoBERT thường nhận `input_ids` và `attention_mask` rồi trả logits.
Không giả định lưu trọng số thành `.pt`, `.onnx` hoặc `.safetensors` là có thể dùng ngay với predictor hiện tại.
Kiểm tra sớm đường đi từ preprocessing qua tokenizer, inference, chuyển đổi xác suất và kiểm tra đầu ra.

Giữ nguyên HTTP contract với Spark cho Text-only nếu có thể, bổ sung adapter tương thích trong model service khi cần.
Với M4, bảo toàn thứ tự và ranh giới cửa sổ, không nhầm batch mẫu độc lập với một chuỗi ngữ cảnh.
Với M5, phải cập nhật giao ước trước khi triển khai để cung cấp feature hoặc tham chiếu audio đồng bộ.
Không đưa media binary vào Kafka.

### 10.2. Gói mô hình đề xuất

```text
artifacts/highlight-v1/
├── model.safetensors       # Hoặc định dạng tương thích với predictor được chọn
├── config.json
├── tokenizer/
├── preprocessing.json
├── thresholds.json
├── label_mapping.json
├── metrics.json
├── training_manifest.json
├── inference_examples.json
├── checksums.json
└── model_card.md
```

Lưu tên và phiên bản model, kiến trúc, checkpoint, dataset, annotation, preprocessing, input/output, window, stride, threshold, nhãn, cấu hình train, metrics và dependency.
Không yêu cầu file tokenizer với mô hình không sử dụng tokenizer tương ứng.

### 10.3. Kiểm tra trước khi bàn giao

- [ ] Tải và chạy được độc lập trên CPU mà không import `training/`.
- [ ] Nhận một hoặc nhiều segment và trả đúng số xác suất hữu hạn theo thứ tự.
- [ ] Kết quả trước và sau export tương đương trong sai số đã quy định.
- [ ] Tokenizer và preprocessing nhất quán giữa training và inference.
- [ ] Model version, window, stride và threshold đồng bộ với interval decoder.
- [ ] Chạy thử video thật qua STT, Spark, model service và cutter.
- [ ] Phân biệt rõ kết quả mô hình thật với chế độ mock khi báo cáo.

## 11. Cấu trúc thư mục mục tiêu

Đây là cấu trúc dự kiến, triển khai dần theo nhu cầu thay vì tạo trước module rỗng.

```text
data/
├── Data_raw/                         # Giữ nguyên
├── Data_processed/                   # Giữ nguyên
├── Data_normalized/
│   ├── annotations/v1/
│   ├── transcripts/v1/
│   ├── reviews/
│   └── audio/
├── Data_training/
│   ├── v1/
│   │   ├── segments.parquet
│   │   ├── products.parquet
│   │   ├── highlights.parquet
│   │   ├── splits.json
│   │   └── dataset_manifest.json
│   └── features/
│       ├── text_embeddings/
│       └── audio_features/
└── Data_reports/
    ├── data_inventory.csv
    ├── validation_report.json
    ├── dataset_statistics.json
    ├── annotation_report.json
    └── asr_evaluation.json
```

```text
training/
├── README.md
├── DATA_PREPARATION_AND_MACHINE_LEARNING_TRAINING.md
├── requirements.txt
├── requirements-gpu.txt
├── configs/                          # Dataset, preprocessing, model, evaluation
├── notebooks/                        # Khám phá, thí nghiệm và trình bày kết quả
├── src/
│   ├── data/                         # Inventory, validation, chuyển nhãn, PySpark, splits, windows
│   ├── features/                     # Text embeddings và audio features
│   ├── models/                       # M0 đến M5 theo tiến độ
│   ├── evaluation/                   # Metrics, threshold, phân tích lỗi, benchmark
│   ├── train.py
│   ├── evaluate.py
│   ├── predict.py
│   └── export.py
├── tests/
├── artifacts/
├── experiments/
└── reports/
```

Notebook phục vụ khám phá, trực quan hóa và trình bày thí nghiệm.
Logic dùng lại đặt trong module Python và kiểm thử độc lập.
Không commit dữ liệu thực tế, model weights hoặc thông tin nhạy cảm vào Git.

## 12. Lộ trình và điều kiện nghiệm thu

### Giai đoạn 1: Nền tảng dữ liệu (P0)

- [x] Chốt định nghĩa highlight, giữ nguyên segment có giá trị.
- [x] Chốt index bắt đầu từ 0, bao gồm segment cuối và lưu đồng thời timestamp.
- [x] Phân biệt Unlabeled với Negative.
- [ ] Kiểm kê nguồn, kiểm tra dữ liệu và tạo báo cáo chất lượng.
- [ ] Chuyển đổi Hybrid Annotation và tạo bảng review.
- [ ] Cập nhật giao ước dữ liệu, hướng dẫn annotation và lịch sử phiên bản.

**Nghiệm thu:** Không mất dữ liệu gốc, bảo toàn thống kê ban đầu và tái lập được kết quả chuyển đổi.

### Giai đoạn 2: Hoàn thiện nhãn (P0)

- [ ] Rà soát 1.285 segment chưa kiểm tra và 86 khoảng highlight đã có.
- [ ] Ghi nhận Positive, Negative, Uncertain và mẫu âm khó.
- [ ] Đánh giá ASR, đối chiếu các trường hợp khó với media nếu có.
- [ ] Kiểm tra chéo một phần nhãn nếu có người thứ hai.

**Nghiệm thu:** Có cả Positive và Negative đã xác nhận, cùng phạm vi validation và test đã review đầy đủ.

### Giai đoạn 3: Dataset Engineering (P0)

- [ ] Chuẩn hóa transcript và tạo Parquet bằng PySpark.
- [ ] Ghi manifest, thống kê phân bố nhãn thực tế và tạo splits theo nhóm.
- [ ] Kiểm thử ánh xạ, ranh giới cửa sổ và chống rò rỉ dữ liệu.

**Nghiệm thu:** Có thể tái tạo dataset, xác định nguồn từng mẫu và kiểm tra được sự tách biệt giữa các tập.

### Giai đoạn 4: Baseline (P0)

- [ ] Chuẩn bị môi trường local và kiểm tra PyTorch CUDA.
- [ ] Xây dựng M0, M1, thử class weighting và cross-validation.
- [ ] Báo cáo Precision, Recall, F1, AP và phân tích lỗi.

**Nghiệm thu:** Có mốc so sánh đáng tin cậy trên live ngoài tập train.

### Giai đoạn 5: Transfer Learning và ngữ cảnh (P0/P1)

- [ ] Train M2, M3 và thử M4 khi khả thi.
- [ ] So sánh freeze, fine-tuning, độ dài cửa sổ và ngưỡng dự đoán.
- [ ] Đánh giá theo segment, khoảng thời gian và chi phí CPU.

**Nghiệm thu:** Chọn được mô hình Text-only bằng bằng chứng thực nghiệm và giải thích được giới hạn.

### Giai đoạn 6: Mở rộng audio (P1, có điều kiện)

- [ ] Tìm video thiếu, kiểm tra audio và đồng bộ theo timestamp.
- [ ] Trích xuất acoustic features, thử M5 và so sánh công bằng với Text-only.
- [ ] Xác định chi phí inference và yêu cầu mở rộng contract.

**Nghiệm thu:** Báo cáo liệu audio có cải thiện kết quả và độ tin cậy của kết luận.
Giai đoạn này không chặn bàn giao mô hình Text-only.

### Giai đoạn 7: Export và tích hợp (P0)

- [ ] Chọn định dạng artifact và adapter phù hợp, kiểm tra tính tương đương sau export.
- [ ] Đo CPU latency, throughput, RAM và thời gian tải model.
- [ ] Tích hợp HTTP inference với Spark và kiểm tra clip do FFmpeg tạo ra.
- [ ] Chạy thử end-to-end bằng video thật và lưu báo cáo.

**Nghiệm thu:** Serving tạo được clip highlight bằng mô hình thật mà không cần mã nguồn training trong runtime.

## Bước tiếp theo

Bắt đầu với kiểm kê, kiểm tra và chuyển đổi Hybrid Annotation trên bản sao dữ liệu, sau đó rà soát nhãn trước khi huấn luyện nhị phân.
Không bỏ qua bước xác nhận Negative để chạy PhoBERT sớm hơn.
