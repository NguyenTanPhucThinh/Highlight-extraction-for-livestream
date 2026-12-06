# Kế hoạch giai đoạn 1: Khảo sát, thiết kế, thu thập dữ liệu

> **Cập nhật 2026-12-06:** Các đặc tả kiến trúc runtime SE363 (Kafka + Spark Structured Streaming + Served AI + Web Dashboard) đã được tách và chuẩn hóa theo cấu trúc phân tầng tại [docs/README.md](README.md).
> Phần thu thập và gán nhãn dữ liệu (`crawler/`, `labeling/`, `docs/GIAO_UOC_DU_LIEU.md`) vẫn giữ nguyên hiệu lực cho luồng chuẩn bị dữ liệu huấn luyện.
> Dựa trên `PROMPT_TEMPLATE.md` đã điền (ngày 2026-10-30).
> **Cập nhật 2026-11-19:** model chạy **offline** trên video đã ghi; danh sách sản phẩm lấy tự động từ transcript; bỏ mốc ghim, bỏ thiết kế streaming (Kafka replay). Lý do ở [DECISIONS.md](DECISIONS.md).
> Những chỗ đánh dấu **[CẦN CHỐT]** là đề xuất của Claude, nhóm xác nhận xong thì ghi vào `docs/DECISIONS.md`.

---

## 0. Nhận xét trước khi bắt đầu

### 0.1. Bài toán của nhóm khác bài báo ở đâu

| Khía cạnh | Bài báo TaoHighlight | Dự án của nhóm | Hệ quả |
|---|---|---|---|
| Video đầu vào | Short video 1–3 phút | Livestream 30 phút – vài giờ | Không đưa cả video vào model một lần được; phải chia cửa sổ trượt |
| Output | 1 đoạn, cố định 5 giây | Top-k **đoạn nói về / demo công dụng** sản phẩm, độ dài thay đổi (thường vài giây đến ~1 phút) | Bài toán **2 mức**: chia livestream thành đoạn theo sản phẩm, rồi tìm đoạn công dụng bên trong; gần **temporal segmentation** hơn là chọn 1 đoạn 5s |
| Text | Tiêu đề video + tên sản phẩm + thuộc tính (tiếng Trung) | Lời nói của streamer (tiếng Việt); danh sách sản phẩm cũng lấy từ lời nói | Nguồn tín hiệu duy nhất là **giọng nói → ASR**, bài báo không dùng audio |
| Thời gian | Offline | **Offline** (đổi từ "gần realtime" ngày 2026-11-19) | Không cần hạ tầng streaming; được dùng ngữ cảnh cả trước lẫn sau |
| Gắn sản phẩm | Ngầm (1 video = 1 sản phẩm) | Tường minh (mỗi đoạn → 1 sản phẩm) | Thêm bài toán **product linking** |

### 0.2. Giữ / thay gì từ bài báo

| Thành phần bài báo | Quyết định | Lý do |
|---|---|---|
| Ý tưởng dùng text sản phẩm làm "query" để tìm đoạn video liên quan (QFGA + co-attention) | **GIỮ ý tưởng**: head sản phẩm so khớp vector từng segment với vector tên sản phẩm | Đây chính là cách gắn đoạn với sản phẩm; mỗi live có danh sách khác nhau nên không dùng được lớp cố định |
| I3D visual features | **BỎ** (2026-11-03): hệ thống chỉ dùng transcript | Công dụng chủ yếu được nói thành lời; pipeline gọn hơn. Hạn chế: bỏ sót đoạn demo không có lời (đo bằng ghi chú `demo_khong_loi`, xem bước 2) |
| RoBERTa/word2vec tiếng Trung + Jieba | **THAY** bằng PhoBERT + tách từ tiếng Việt (RDRSegmenter hoặc `underthesea`) | Dataset tiếng Việt; PhoBERT cần văn bản đã tách từ |
| (không có) | **THÊM** ASR tiếng Việt: PhoWhisper (VinAI), chạy trên Kaggle, miễn phí | Nhóm không dùng API trả phí |
| (không có) | **THÊM** trích tên sản phẩm từ transcript bằng LLM nhỏ zero-shot hoặc luật (2026-11-19) | Live công khai không có danh sách sản phẩm; bớt việc nhập tay |
| (không có) | ~~THÊM tín hiệu chat/comment~~ → **BỎ** | Chat thưa (1–4 comment/phút), chứa dữ liệu cá nhân |
| Cửa sổ cố định 128 frame + chọn 1 đoạn 5s | **THAY** bằng phân loại từng segment ASR trong cửa sổ trượt, rồi gộp segment liên tiếp cùng sản phẩm thành đoạn | Đoạn có độ dài thay đổi |
| Graph fine-tuning (tIoU + khoảng cách + cosine) | **GIỮ (tùy chọn)** ở bước hậu xử lý: gộp/làm mượt các đoạn ứng viên gần nhau | Phần nâng cao, làm nếu còn thời gian |
| Metric R@n, IoU=θ và mIoU | **GIỮ**, bổ sung độ chính xác gắn sản phẩm | So sánh được với bài báo |

### 0.3. Ba điểm cần lưu ý
1. **Chạy offline (đã chốt 2026-11-19).** Model chạy trên video đã ghi xong (live đã kết thúc, hoặc video người dùng upload), không cam kết độ trễ. Train trên Kaggle; dự đoán chạy theo job qua Kafka, phần GPU chạy trên Modal (mục 1.2).
2. **Pháp lý.** Nguồn dữ liệu thực tế là **live công khai ghi bằng thư viện `TikTokLive` + ffmpeg** (2026-11-08), không phải tài khoản chủ shop. Rủi ro: điều khoản sử dụng của TikTok và dữ liệu cá nhân người bình luận. Cách giảm rủi ro: chỉ lưu nội bộ nhóm, `data/` không đưa lên GitHub hay nơi công khai, dùng mã thay tên shop/streamer, không phát tán lại video, ghi rõ trong báo cáo là dữ liệu dùng cho mục đích học tập, xin sự đồng ý của chủ shop khi liên hệ được.
3. **Môn học là big data.** Phần big data thể hiện ở hai chỗ (chốt 2026-11-20, xem mục 1.2):
   - **PySpark** xử lý batch khi tạo dataset ở luồng huấn luyện.
   - **Kafka + MinIO** xử lý theo job ở luồng dự đoán: hàng đợi, tách rời các bước, lưu file lớn.

   Dựng hạ tầng sau khi đợt 0 đạt 3 điều kiện (xem [KE_HOACH_BUOC_TIEP.md](KE_HOACH_BUOC_TIEP.md) mục 3).

---

## 1. Kiến trúc

> Sơ đồ viết bằng Mermaid: GitHub hiển thị sẵn; VS Code cần cài extension **Markdown Preview Mermaid Support**; muốn xuất ảnh cho báo cáo thì dán code vào https://mermaid.live.

### 1.1. Model v1 (đề xuất 2026-11-19, chờ nhóm xác nhận)

```mermaid
flowchart TB
    V["Video live đã ghi<br/>1 giờ trở lên"] --> A1["1. Tách audio + cắt đoạn ≤ 30 s<br/>ffmpeg, VAD"]
    A1 --> ASR["2. ASR: PhoWhisper<br/>N segment (start, end, text)"]
    ASR --> WS["3. Tách từ<br/>RDRSegmenter / underthesea"]
    WS --> ENC["4. PhoBERT frozen<br/>N × 768"]
    ENC --> WIN["5. Cửa sổ trượt<br/>W segment, ví dụ W=64, bước 32"]
    WIN --> CTX["6. Linear + BiGRU<br/>W × H"]
    CTX --> HEAD["7. Head công dụng (sigmoid)<br/>+ head sản phẩm (so khớp tên)"]
    HEAD --> DEC["8. Ghép cửa sổ<br/>+ decoding theo sản phẩm"]
    DEC --> OUT["Top-k highlight<br/>(start, end, product_id, score)"]

    subgraph P["Nhánh danh sách sản phẩm (toàn bộ transcript)"]
        EXT["A. Trích tên sản phẩm<br/>LLM nhỏ zero-shot hoặc luật"] --> MRG["B. Gộp tên trùng<br/>fuzzy match"]
        MRG --> CHK["C. Khi train: thay bằng<br/>danh sách gán tay"]
        CHK --> PENC["D. Tách từ + PhoBERT<br/>K × 768"]
    end

    ASR -.->|transcript| EXT
    PENC -.->|K × 768| HEAD

    classDef proc fill:#EEEDFE,stroke:#534AB7,color:#3C3489
    classDef prod fill:#FAEEDA,stroke:#854F0B,color:#633806
    classDef io fill:#F1EFE8,stroke:#888780,color:#2C2C2A
    class A1,ASR,WS,ENC,WIN,CTX,HEAD,DEC proc
    class EXT,MRG,CHK,PENC prod
    class V,OUT io
```

*Màu tím: nhánh chính. Màu cam: nhánh danh sách sản phẩm. Nét đứt: dữ liệu đi giữa hai nhánh.*

| Bước | Input | Output | Ghi chú |
|---|---|---|---|
| 1. Tách audio + cắt đoạn | `video.mp4` | Đoạn audio 16 kHz mono ≤ 30 s | Live có nhạc nền nên có thể ít khoảng lặng: khi VAD không tìm được chỗ cắt thì cắt cứng, có chồng lấn |
| 2. ASR | Các đoạn audio | N segment `(start, end, text)` | Bỏ segment trùng ở chỗ chồng lấn. "Segment" là đơn vị của Whisper, có thể không trùng câu |
| 3. Tách từ | Text từng segment | Text đã tách từ (`kem_dưỡng`) | PhoBERT được huấn luyện trên văn bản đã tách từ |
| 4. PhoBERT frozen | N segment | N × 768 | Tính một lần, lưu cache |
| 5. Cửa sổ trượt | N × 768 + đặc trưng thời gian (độ dài segment, khoảng lặng trước segment) | M cửa sổ, mỗi cửa sổ W segment | W = 64, bước 32 là ví dụ; đo lại khi có transcript thật, cửa sổ nên dài hơn một đoạn giới thiệu sản phẩm (~3 phút) |
| 6. Linear + BiGRU | Một cửa sổ | W × H (H = 2 × hidden size) | Hai chiều: mỗi segment mang thông tin cả trước lẫn sau |
| 7. Heads | W × H + K × 768 tên sản phẩm | p(công dụng), p(sản phẩm k hoặc "không có") cho mỗi segment | Head sản phẩm = độ giống giữa vector segment và vector tên. Loss công dụng có trọng số (lớp công dụng là thiểu số) |
| 8. Ghép cửa sổ + decoding | Điểm của các cửa sổ chồng lấn | Đoạn highlight | Trung bình điểm chồng lấn; chỉ gộp đoạn **cùng sản phẩm** hở < 10 s; bỏ đoạn < 5 s; `product_id` theo đa số; score = trung bình p(công dụng) |
| A. Trích tên | Transcript, từng đoạn ~5 phút | Cụm tên + thời điểm | LLM nhỏ chạy trên Kaggle hoặc luật (cụm từ sau "mẫu", "em này là"…). Chưa đo độ chính xác |
| B. Gộp tên | Các cụm tên | K sản phẩm (tên, lần đầu xuất hiện) | ASR có thể nghe sai tên thương hiệu |
| C. Danh sách khi train | Danh sách người gán tự lập lúc gán nhãn (2026-11-19) | K sản phẩm gán tay | Khi train không dùng danh sách tự động; người gán không sửa danh sách tự động nữa mà tự lập trên video |
| D. Mã hoá tên | K tên | K × 768 | |

**Lệch giữa train và chạy thật:** khi train, head sản phẩm dùng danh sách gán tay (bước C); khi chạy thật, dùng danh sách tự động (bước B). Khi đánh giá phải báo **cả hai** kết quả. Để so được, phải ghép tên trong danh sách tự động với tên gán tay (fuzzy match), vì cùng một sản phẩm có thể được ghi khác nhau.

### 1.2. Hệ thống: 2 luồng (2026-11-20)

Hệ thống gồm hai luồng tách rời:
- **A. Huấn luyện:** chạy offline, làm một lần, trên dữ liệu livestream nhóm cào.
- **B. Dự đoán:** dịch vụ chạy liên tục, xử lý video người dùng upload qua web.

Model `model.pt` là thứ duy nhất đi từ A sang B.

```mermaid
flowchart TB
    subgraph A["A. Huấn luyện (offline, một lần)"]
        GD[("Google Drive private<br/>video, events thô, bản sao labels")]
        LS["Gán nhãn tay trên video<br/>Label Studio, máy từng người<br/>→ labels + danh sách SP"]
        subgraph KG["Kaggle GPU (dataset private)"]
            K1["Tách audio → ASR<br/>video → transcript"]
            K2["PySpark: tạo dataset<br/>transcript + labels → nhãn từng câu"]
            K3["Train model v1<br/>→ model.pt + metrics"]
        end
        GD -->|tải video về| LS
        GD -->|upload video| K1
        LS -->|upload labels| K2
        K1 --> K2 --> K3
    end

    subgraph B["B. Dự đoán video người dùng (chạy liên tục)"]
        subgraph SV["Máy chủ CPU luôn bật (Docker), nơi đặt [CẦN CHỐT]"]
            U["Người dùng<br/>đăng nhập"] --> WEB["Web<br/>FastAPI + Streamlit"]
            KF{{"Kafka<br/>video_uploaded · audio_ready · highlights_ready"}}
            W1["W1. Tách audio<br/>ffmpeg + VAD"]
            W2["W2. Gọi Modal"]
            W3["W3. Cắt clip + ghi DB"]
            MN[("MinIO<br/>uploads/ audio/ results/ clips/")]
            PG[("PostgreSQL<br/>jobs · highlights")]
        end
        subgraph MD["Modal GPU (chỉ chạy khi có job)"]
            M1["ASR PhoWhisper"] --> M2["Trích sản phẩm<br/>LLM nhỏ / luật"] --> M3["Model v1"]
            VOL[("Modal Volume<br/>model.pt")]
            VOL -.-> M3
        end
        WEB -->|lưu video| MN
        WEB -->|video_uploaded| KF
        KF --> W1 -->|audio_ready| KF
        KF --> W2 -->|highlights_ready| KF
        KF --> W3
        W2 <-->|audio / kết quả| M1
        W1 -.-> MN
        W2 -.-> MN
        W3 -.-> MN
        W3 --> PG --> WEB
    end

    K3 -.->|deploy model.pt| VOL

    classDef gpu fill:#F3EEFF,stroke:#7B5BD6,color:#1B1F24
    classDef store fill:#FFF7E0,stroke:#C9A227,color:#1B1F24
    classDef cpu fill:#EEF4FF,stroke:#5B7FD6,color:#1B1F24
    classDef kafka fill:#FFF0E5,stroke:#D9822B,color:#1B1F24
    classDef web fill:#E7F6EC,stroke:#3F9B5E,color:#1B1F24
    classDef manual fill:#F2F4F7,stroke:#888780,color:#1B1F24
    class K1,K2,K3,M1,M2,M3 gpu
    class GD,MN,VOL store
    class W1,W2,W3 cpu
    class KF kafka
    class WEB,PG,U web
    class LS manual
```

*Tím: chạy trên GPU (Kaggle, Modal). Cam: Kafka. Vàng: nơi lưu file. Xanh dương: worker CPU. Xanh lá: web và DB. Xám: làm tay. Nét đứt: đọc/ghi file.*

**Luồng A, huấn luyện:**

| Bước | Chạy ở đâu | Đầu vào → đầu ra | Ghi chú |
|---|---|---|---|
| Gán nhãn | Máy từng người, Label Studio | video (tải từ Drive) → labels + danh sách sản phẩm gán tay | Gán thẳng trên video, **không chờ ASR hay LLM**; chạy song song với bước ASR. Nhãn sao lưu lên Drive |
| Tách audio → ASR | Kaggle GPU | video → transcript (Parquet) | ffmpeg + VAD, PhoWhisper |
| Trích sản phẩm tự động | Kaggle GPU | transcript → danh sách tự động | Không dùng để train; dùng khi đánh giá (so với danh sách gán tay) |
| Tạo dataset | Kaggle, **PySpark** | transcript + labels → dataset train/val/test | Tách từ, suy nhãn từng segment, chia theo streamer, thống kê dataset cho báo cáo |
| Train + đánh giá | Kaggle GPU | dataset → `model.pt`, `metrics.json` | Embedding PhoBERT cache ngay trên Kaggle |
| Deploy | Thủ công | `model.pt` → Modal Volume | Bản dùng cho số liệu báo cáo lưu thêm lên Drive |

**Luồng B, dự đoán:**

| Thành phần | Chạy ở đâu | Việc làm |
|---|---|---|
| Web (FastAPI + Streamlit) | Máy chủ CPU | Đăng nhập; upload video vào MinIO `uploads/`; tạo job trong PostgreSQL; phát `video_uploaded`; hiện trạng thái job, top-k highlight và clip |
| W1. Tách audio | Máy chủ CPU | Nhận `video_uploaded` → ffmpeg + VAD → MinIO `audio/` → phát `audio_ready` |
| W2. Gọi Modal | Máy chủ CPU (gọi sang Modal GPU) | Nhận `audio_ready` → gửi audio sang Modal (ASR → trích sản phẩm → model v1) → nhận transcript, danh sách sản phẩm, highlight → MinIO `results/` → phát `highlights_ready` |
| W3. Cắt clip + ghi DB | Máy chủ CPU | Nhận `highlights_ready` → ffmpeg cắt clip → MinIO `clips/` → ghi bảng `highlights`, đánh dấu job xong |

**Lý do dùng Kafka và MinIO ở luồng B:** video 1 giờ xử lý mất nhiều phút, nên web không thể bắt người dùng chờ. Kafka xếp hàng job và tách rời các bước: bước nào chậm thì chạy thêm worker, bước nào lỗi thì chạy lại riêng bước đó. Kafka không chở được video (message giới hạn khoảng 1 MB), nên file nằm ở MinIO, còn message chỉ mang `job_id` + đường dẫn.

**Lý do dùng Modal:** Kaggle không chạy được dịch vụ liên tục. Tài khoản Azure/AWS sinh viên gần như không dùng được GPU. Modal chỉ chạy khi có job và chỉ dùng credit miễn phí. Đây là ngoại lệ có điều kiện của nguyên tắc "không trả phí", xem `DECISIONS.md` ngày 2026-11-20. Phương án dự phòng: chạy ASR trên CPU bằng faster-whisper int8 (chậm hơn nhiều, chưa đo).

Nơi lưu từng loại dữ liệu và cấu trúc thư mục ở [KE_HOACH_THU_THAP_VA_LUU_TRU.md](KE_HOACH_THU_THAP_VA_LUU_TRU.md) mục 2.2–2.3.

**Thiết kế cũ đã dừng:**
- Streaming với replay, ngày 2026-11-19: chunk 10 s vào MinIO, Kafka topic `video_chunks`, mốc ghim sản phẩm, replay đúng tốc độ thật.
- MinIO + Spark chạy local cho luồng huấn luyện, ngày 2026-11-20.

Công cụ:
- **Miễn phí:** ffmpeg, PhoWhisper, RDRSegmenter/underthesea, PhoBERT, PyTorch, một LLM nhỏ mã nguồn mở (chưa chọn), Label Studio, Kaggle, PySpark, Kafka, MinIO, PostgreSQL (Docker), FastAPI + Streamlit.
- **Dùng credit miễn phí:** Modal.

**[CẦN CHỐT]** nơi đặt máy chủ CPU luôn bật. Máy này cần vài GB RAM cho Kafka + MinIO + PostgreSQL + web, và phải có đăng nhập.

---

## 2. Các bước làm cụ thể

### Bước 1: Khảo sát (tuần 1)
1. **Đọc lại bài báo** theo bảng 0.2: mỗi người tóm tắt 1 phần (text encoder + QFGA, co-attention, graph fine-tuning), 1 trang/người. Phần visual encoder chỉ cần đọc để giải thích vì sao nhóm bỏ.
2. **Đọc thêm 3–5 bài liên quan** để có baseline và phần related work:
   - Moment retrieval / highlight detection có text query: Moment-DETR và dataset QVHighlights.
   - Livestream highlight: các nghiên cứu dùng chat để phát hiện highlight trên Twitch (chỉ để viết related work và giải thích vì sao nhóm không dùng chat).
   - ASR tiếng Việt: PhoWhisper.
3. **Khảo sát nguồn dữ liệu**: mỗi người xem 2–3 phiên live, ghi lại một phiên giới thiệu bao nhiêu sản phẩm, mỗi đoạn dài bao lâu.
4. **Nguồn dữ liệu: ĐÃ CHỐT**
   - Nền tảng TikTok Live (2026-11-03).
   - Cách lấy: cào live công khai bằng `TikTokLive` + ffmpeg (2026-11-08), không qua tài khoản chủ shop. Không có replay: muốn N giờ dữ liệu phải ghi đúng N giờ.
   - Chỉ dùng `video.mp4` và `duration_sec`; không dùng `popCardInfo` (mốc ghim), chat chỉ lưu thô. Chi tiết ở [DU_LIEU_CHOT_LAY.md](DU_LIEU_CHOT_LAY.md).

**Đầu ra bước 1:** bản tóm tắt bài báo, 2 live mẫu đã cào (đã có, ~16 phút mỗi buổi).

### Bước 2: Định nghĩa nhãn và hướng dẫn gán nhãn (tuần 1–2)
Định nghĩa nhóm đã chốt (chi tiết trong `docs/HUONG_DAN_GAN_NHAN.md` v0.3):
- **Highlight = đoạn streamer nói về công dụng của sản phẩm**, kể cả **demo / thử** để cho thấy công dụng. Giá, khuyến mãi, ship, size, khen chung chung **không** tính.
- Gán **2 mức**: `product` (cả đoạn đang bán một sản phẩm, có `product_id`) và `highlight` (đoạn công dụng, nằm trọn trong một đoạn `product`; **không ghi `product_id`**, script tự lấy từ đoạn `product` chứa nó).
- **Không chấm điểm**; top-k xếp theo độ tự tin của model.
- Đoạn highlight mà streamer **demo nhưng không nói gì về công dụng** ghi chú `demo_khong_loi`. Model chỉ dùng transcript nên sẽ bỏ sót các đoạn này; tỉ lệ của chúng là con số đưa vào báo cáo để giải thích hạn chế của việc bỏ hình ảnh.
- Nhãn segment ASR để train: segment là "công dụng" nếu ≥ 50% thời lượng nằm trong một đoạn `highlight`; sản phẩm của segment lấy theo đoạn `product` chứa nó, ngoài mọi đoạn `product` thì là "không có".

Định dạng nhãn (1 file JSON/livestream):
```json
{
  "video_id": "live_001",
  "segments": [
    {"type": "product",   "start": 125.0, "end": 410.0, "product_id": "p1"},
    {"type": "highlight", "start": 160.0, "end": 215.0}
  ]
}
```
Công cụ: **Label Studio** (chạy bằng Docker, gán 2 nhãn `product` / `highlight` trên timeline video).
Gán nhãn do 1 người làm cho toàn bộ dữ liệu, không đo độ đồng thuận (2026-12-02).

**Đầu ra bước 2:** file `docs/HUONG_DAN_GAN_NHAN.md`.

### Bước 3: Thu thập dữ liệu (tuần 2–4)
1. Ghi live bằng crawler có sẵn (`record_livestream.py`, tuỳ chọn `--duration` để tự dừng).
2. Số lượng, chia đợt, tiêu chí chọn live, cấu trúc `data/` và nơi lưu: xem [KE_HOACH_THU_THAP_VA_LUU_TRU.md](KE_HOACH_THU_THAP_VA_LUU_TRU.md). Tóm tắt: đợt 0 khoảng 6–8 buổi (30–45 phút, mỗi buổi một streamer), mục tiêu cuối ~40 giờ từ 15–20 streamer.
3. Chia tập **theo streamer**, không chia ngẫu nhiên theo video (tránh model "học thuộc" streamer): train ~70% / val ~15% / test ~15%. Tập test cần **≥ 150 đoạn công dụng**.
4. Tiền xử lý theo luồng A ở mục 1.2: upload video lên Kaggle (dataset **private**) → tách audio → ASR → transcript (mỗi segment có start/end) → danh sách sản phẩm tự động. Việc gán nhãn **không chờ** bước này: người gán làm thẳng trên video tải từ Drive.

#### 3a. Gán nhãn theo đợt
| Đợt | Tổng số giờ đã gán | Việc làm sau đợt |
|---|---|---|
| 1 | ~10 giờ | Train model v1; vẽ learning curve với 25% / 50% / 100% dữ liệu; đếm tỉ lệ đoạn `demo_khong_loi` |
| 2 | ~25 giờ | Vẽ lại learning curve; nếu vẫn tăng rõ thì gán tiếp |
| 3 | ~40 giờ | Dừng khi learning curve gần như đi ngang |

- **Tập test chốt ngay từ đợt 1** (chọn trước các streamer dành cho test) và gán dần qua các đợt, không để đến cuối mới gán.
- **Gán tay hoàn toàn trên video** (2026-11-19): người gán tự lập danh sách sản phẩm và gán cả đoạn `product` lẫn `highlight`, không dùng nhãn nháp hay danh sách tự động. Đánh đổi: tốn công hơn, bù lại nhãn không bị ảnh hưởng bởi lỗi ASR hay lỗi trích tên.
- **Công sức**: chưa có con số. Ước tính 60–80 giờ công trước đây dựa trên mốc ghim nên không còn dùng được; đo lại ở đợt 0.

#### 3b. Dữ liệu dùng để train phần nào
Phần lớn hệ thống dùng model pretrained giữ nguyên; chỉ phần đầu ra nhỏ học từ nhãn của nhóm.

| Thành phần | Train trên dữ liệu nhóm? | Cần bao nhiêu |
|---|---|---|
| ASR (PhoWhisper) | Không | 0 giờ (tự gõ ~5 phút lời nói để đo WER) |
| Tách từ, PhoBERT | Không, giữ nguyên trọng số (tùy chọn fine-tune vài layer cuối nếu kết quả kém) | 0 giờ |
| Trích tên sản phẩm (LLM nhỏ / luật) | Không | Chỉ cần vài live có danh sách đã chốt để đo độ chính xác |
| Baseline rule-based | Không | Chỉ cần tập test |
| **Linear + BiGRU + 2 head (model v1)** | **Có**. Phần quan trọng nhất | ≥ 500 đoạn công dụng (~vài nghìn segment) |
| Model kiểu bài báo (co-attention + graph) | Có, phần mở rộng | ~30–40 giờ |

Các con số trên là ước tính từ thiết kế hệ thống, chưa có nghiên cứu nào làm đúng bài toán này để đối chiếu; learning curve ở 3a sẽ cho con số thực tế.

**Đầu ra bước 3:** dataset đã gán nhãn + thống kê (số giờ, số đoạn, phân bố độ dài đoạn, số sản phẩm/phiên) để đưa vào báo cáo.

### Bước 4: Hạ tầng 2 luồng (sau khi đợt 0 đạt 3 điều kiện)
Thiết kế streaming cũ (Docker Kafka, replay) đã dừng. Việc cần làm theo mục 1.2:
Luồng A (huấn luyện):
1. Notebook Kaggle: tách audio + ASR hàng loạt, trích tên sản phẩm tự động.
2. Notebook Kaggle: PySpark tạo dataset (tách từ, nhãn từng segment, chia theo streamer, thống kê).
3. Notebook Kaggle: train và đánh giá model v1, xuất `model.pt` + `metrics.json`.

Luồng B (dự đoán):
4. `docker-compose.yml` cho máy chủ CPU: Kafka, MinIO, PostgreSQL, web, W1, W3.
5. Hàm Modal: ASR → trích sản phẩm → model v1, đọc `model.pt` từ Modal Volume.
6. W1 (tách audio), W2 (gọi Modal), W3 (cắt clip + ghi DB); web có đăng nhập, upload, xem trạng thái job.
7. Đặt giới hạn chi tiêu trên Modal; chọn nơi đặt máy chủ CPU [CẦN CHỐT].

**Đầu ra bước 4:** luồng A chạy hết trên 2 live mẫu, ra `model.pt`; luồng B nhận một video upload và trả về top-k highlight kèm clip.

---

## 3. Baseline và metric (để chuẩn bị cho giai đoạn 2)

Baseline, xếp từ đơn giản đến phức tạp:
1. **Rule-based**: khớp từ khóa công dụng và tên sản phẩm trong transcript ASR.
2. **Không có ngữ cảnh**: PhoBERT + head nhỏ phân loại từng segment riêng lẻ (không BiGRU).
3. **Model v1**: BiGRU trên chuỗi segment + head sản phẩm so khớp tên (lấy ý tưởng co-attention của bài báo, thay video–text bằng text sản phẩm–lời nói).

Metric:
- **R@k, IoU = 0.3 / 0.5 / 0.7** và **mIoU** (như bài báo, k = 1, 3, 5).
- **F1 theo đoạn** với ngưỡng IoU 0.5.
- **Product linking accuracy**: % đoạn được gắn đúng sản phẩm.
- Báo mỗi metric 2 lần: dùng danh sách sản phẩm đã chốt và dùng danh sách tự động.

---

## 4. Phân công gợi ý cho 3 người

Cập nhật 2026-12-02: PySpark chuyển từ B sang C; B dựng hạ tầng song song bằng model giả. Thư mục của từng người: xem `README.md` ở gốc repo. Quy ước nhãn: [GIAO_UOC_DU_LIEU.md](GIAO_UOC_DU_LIEU.md).

| Người | Phụ trách chính | Thư mục |
|---|---|---|
| A: Data | Crawl, đổi mã live, `index.csv`, gán nhãn, thống kê dataset | `crawler/`, `labeling/` |
| B: Hạ tầng | Luồng dự đoán: web + đăng nhập, Kafka, MinIO, PostgreSQL, worker W1–W3, Modal (dùng model giả tới khi C xong) | `serving/` |
| C: Model | ASR + WER, trích tên sản phẩm, PySpark tạo dataset, model v1, baseline, đánh giá, hàm `predict()` | `training/` |

**Gán nhãn do một mình người A làm** (2026-12-02), không gán chéo, không đo độ đồng thuận.

Việc trước mắt của từng người: [người A: lấy dữ liệu thử](PHAN_CONG_NGUOI_A.md) · [người C: phân tích và thiết kế model](PHAN_CONG_NGUOI_C.md).

**Cập nhật 2026-11-08:** nhóm đã cào thử 2 buổi live công khai (chat thưa; không dùng mốc ghim vì chưa xác định được ý nghĩa). Các bước tiếp theo và 3 điều kiện để cào thêm, dựng pipeline (ASR đủ tốt, `demo_khong_loi` dưới ~10%, công gán nhãn chịu được) nằm ở [KE_HOACH_BUOC_TIEP.md](KE_HOACH_BUOC_TIEP.md); nguồn dữ liệu thực tế đã ghi trong [DECISIONS.md](DECISIONS.md).

---

## 5. Checklist kết thúc giai đoạn 1
- [x] Chốt nền tảng, ghi vào `DECISIONS.md` (TikTok Live, 2026-11-03; cào live công khai, 2026-11-08)
- [x] Ghi được ít nhất 1 livestream có video (2 buổi, 2026-11-08)
- [x] Chốt chế độ chạy: offline (2026-11-19)
- [ ] Nhóm xác nhận kiến trúc model v1 (mục 1.1)
- [ ] Chạy ASR trên 2 live mẫu, đo WER; thử trích tên sản phẩm bằng LLM nhỏ / luật
- [ ] Cập nhật `HUONG_DAN_GAN_NHAN.md`; gán thử 1–2 live và ghi giờ công
- [ ] Đợt 0 đạt 3 điều kiện ở `KE_HOACH_BUOC_TIEP.md`
- [ ] Đã chọn streamer cho tập test; đợt 1 (~10 giờ) đã gán nhãn và có learning curve
- [ ] Dataset ~40 giờ từ ≥ 15 streamer (hoặc dừng sớm nếu learning curve đi ngang), đã chia train/val/test theo streamer, tập test ≥ 150 đoạn
- [x] Chốt hệ thống 2 luồng: huấn luyện trên Kaggle (PySpark), dự đoán bằng Kafka + MinIO + PostgreSQL + Modal (2026-11-20)
- [ ] Chọn nơi đặt máy chủ CPU luôn bật; đăng ký Modal và đặt giới hạn chi tiêu

## 6. Câu hỏi nhóm cần trả lời (cho phiên sau)
1. Deadline thật là khi nào? (để chia lại số tuần)
2. Giảng viên chấm nặng phần big data hay phần model? Hệ thống 2 luồng ở mục 1.2 (PySpark + Kafka + MinIO) đã đủ cho phần big data chưa?
3. Dùng LLM nhỏ nào để trích tên sản phẩm (phải chạy được trên GPU Kaggle miễn phí), hay bắt đầu bằng luật?
4. Máy cá nhân của nhóm có RAM bao nhiêu (Label Studio, xem video khi gán nhãn)?
5. Máy chủ CPU luôn bật cho luồng dự đoán đặt ở đâu (miễn phí hoặc dùng credit, đủ vài GB RAM)? Có muốn dùng video nhóm cào làm ví dụ demo không (cần chủ shop đồng ý)?
