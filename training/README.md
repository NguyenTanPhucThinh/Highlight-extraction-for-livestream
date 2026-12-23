# Huấn luyện highlight ngoại tuyến

[Thiết kế và tiêu chí nghiệm thu](DATA_PREPARATION_AND_MACHINE_LEARNING_TRAINING.md) | [Tiến độ](../docs/features/offline-training/tasks.md)

Chạy từ thư mục gốc dự án với Python 3.11 và FFprobe trong PATH.
Môi trường chính là máy local; Kaggle chỉ dùng dự phòng với dữ liệu được phép chia sẻ.

## Điểm tiếp tục giai đoạn 7

Tạm dừng ở 7E, không phải đã đạt chất lượng.
Giữ nguyên `data/` (đặc biệt snapshot assisted-v1, manifest train-r1-v1, hai bản duyệt mù, khóa và báo cáo trong `Data_reports/`), toàn bộ module và test huấn luyện.
Giữ cache ngoài repo `%LOCALAPPDATA%/highlight-m2`, `highlight-e5-small-v1`, `highlight-e5-base-v1` và `highlight-m95-r1-dev`.
Không thay thế dữ liệu gốc bằng ONNX, không đưa dữ liệu riêng tư vào Git.
Đặt `RUN_R1_REAL=1`, chạy `python -m unittest training.tests.test_r1_independent` trong môi trường R1 rồi `python -m training.src.data.m10` để kiểm tra lại.
M10 dùng M8.1 lọc trước M9.5, chọn 23/50, TP 5, FP 18, TN 24, FN 3, AP 22,12% trên pilot.
Khi có live mới, tách phát triển và kiểm thử mù trước khi mở nhãn.
Không dùng lại live_003 để tối ưu hay chứng nhận, không fit pilot seed 364 và Silver, chỉ ghép R1 seed 365 trong RAM.
Xem [hướng dẫn xuất, tích hợp và đo bản thử](../docs/runbooks/m95-development.md).

## Giai đoạn 1: chuẩn bị dữ liệu

```powershell
python -m training.src.data.prepare --data-dir data
python -m unittest discover -s training/tests
```

Giữ nguyên `data/Data_raw/` và `data/Data_processed/`.
Đọc báo cáo trong `data/Data_reports/` trước khi dùng dữ liệu Hybrid trong `data/Data_normalized/`.
FFprobe xác nhận metadata stream, không chứng minh lời nói khớp với transcript.
Không đưa dữ liệu thật, báo cáo chứa thông tin nguồn hoặc trọng số vào Git.

## Xử lý lỗi thời gian

Nếu `validation_report.json` có `ready: false`, không dùng thư mục chuẩn hóa cũ, kể cả khi còn trên đĩa.
`validation_errors.csv` dùng vị trí `transcript/<index>` bắt đầu từ 0.
Với bản khảo sát 2026-12-17, có 84 lỗi thuộc 14 cụm ở `live_001`, `live_005`, `live_006`.
Đối chiếu `data/Data_reports/timestamp_review_ranges.csv` với đúng hash transcript trước khi kiểm tra media.
Các cột `prev_end` và `next_start` chỉ là ngữ cảnh, không phải biên hiệu chỉnh.
Không cộng epsilon, đổi chỗ hai đầu, chia đều thời gian hoặc loại bỏ câu lặp để vượt kiểm tra.
Nếu có bản sửa, giữ nguồn gốc, tạo phiên bản transcript riêng và ghi bằng chứng đối chiếu cùng ánh xạ nhãn.

### Kiểm tra đồng hồ audio trước khi căn chỉnh

```powershell
python training/tests/audit_clock.py
```

Công cụ cộng `nb_samples` theo từng frame giải mã và đối chiếu với `best_effort_timestamp_time` của chính frame đó.
Cột `decoded_to_pts_hypothesis` chỉ đúng nếu ASR đã đọc chuỗi mẫu nối liền, không phải bằng chứng câu nói xuất hiện tại mốc đó.
Với bản khảo sát, `live_001` có 18 bước nhảy lớn hơn 10 ms, `live_002` có 76 và `live_007` không có.
Tại `live_001`, giây mẫu 208,46 ứng với PTS 268,4717 nhưng giây mẫu 356,4 ứng với PTS 422,4062.
Không dùng một hằng số bù cho cả live hoặc đưa trực tiếp giây transcript vào cutter trước khi xác minh trục thời gian bằng lời nói.

Để đối chiếu thủ công, chạy `python training/tests/listen_clock.py` một lần khi có FFmpeg trong PATH.
Mở `data/Data_clock_review/live_001/context.txt` và nghe từng cặp WAV cùng mã.
Bản `_samples` lấy theo số mẫu audio giải mã từ đầu, bản `_pts` lấy theo mốc phát.
So sánh câu trước và sau vùng lỗi, không gán các từ ngắn lặp lại nếu không phân biệt được từng lần xuất hiện.
Các WAV chỉ là bản nghe cục bộ, không phải clip xuất cho người dùng hay dữ liệu nhãn.

### Nghiệm thu bằng chứng ASR v4

```powershell
python training/tests/check_alignment.py --version v4 --ffprobe (Get-Command ffprobe).Source
```

Bản `data/Data_alignment/live001-audio-v4/` đối chiếu cả hai trục trên bốn khoảng 190-235, 340-405, 1095-1145 và 1370-1445 giây.
Phần `clock_comparison.pair_preferences` của checker là chẩn đoán bổ sung trên các đoạn ngắn, không phải điểm của bốn cửa sổ đầy đủ.
Kết quả PASS xác nhận tính toàn vẹn bằng chứng và cách ly đúng, không chứng minh đồng bộ media hoặc độ chính xác mô hình highlight.
Không có mốc lỗi nào được khôi phục; tiếp tục dùng bản Text-only giới hạn để review.

### Bản chỉ dùng để rà soát

```powershell
python -m training.src.data.prepare --data-dir data --review-only
```

Đọc `data/Data_review_preview/review_only_manifest.json` và các bảng `reviews/<live_id>.jsonl` trong cùng thư mục.
Mốc bị cách ly có `timestamp_quarantined: true`, `start` và `end` bằng `null`, giá trị gốc ở `source_start` và `source_end`.
Chế độ này không chấp nhận mốc lỗi ở biên product hoặc trong highlight.
Bản xem trước không phải bản phát hành và không được dùng làm dataset hay huấn luyện.
Giữ nguyên bảng review khởi tạo, lưu quyết định mới riêng theo phiên bản.

### Bản nguồn Text-only có phân vùng

```powershell
python -m training.src.data.text_release --data-dir data
```

Lệnh đọc nguồn `Data_processed` độc lập với preview và các bản căn chỉnh thử nghiệm.
Trong `data/Data_text_release/v1/`, xem `dataset_manifest.json`, `transcripts/`, `reviews/`, `annotations/` và `quarantine.jsonl`.
Bản v1 có 1.370 dòng hợp lệ về thời lượng, 84 dòng cách ly và 112 nhóm ngữ cảnh theo cặp `(live_id, context_run_id)`.
Một nhóm mới bắt đầu sau index bị loại hoặc khoảng trống thời gian dương.
Không nối hai nhóm để lấp đầy cửa sổ.
`text_only_review_ready` cho phép rà soát nguồn, không thay thế `training_eligible` hoặc `event_scoring_eligible`.
Các mốc trong bản này vẫn theo transcript gốc, chưa được xác nhận trên đồng hồ phát video.

## Rà soát nhãn ngoại tuyến

```powershell
python -m training.src.data.review --data-dir data
```

1. Mở `data/Data_label_review/v1/live_007.html` trong trình duyệt cục bộ để thử trên 85 segment không có mốc bị cách ly.
   Không tải trang chứa transcript lên dịch vụ ngoài.
2. Nhập mã người review (không dùng tên thật) và phiên bản mới, ví dụ `review-1.0-r1`.
   Nhãn cũ chỉ là gợi ý; cần xem lại cả các đoạn đã đánh dấu.
3. Đọc ngữ cảnh và biên product, chọn `1` Positive, `2` Negative hoặc `3` Uncertain khi con trỏ không ở trong ô nhập.
   Điền bằng chứng hoặc lý do chưa chắc chắn, đánh dấu Hard Negative chỉ nếu đã xác nhận Negative dễ gây nhầm.
4. Nhấn `Ctrl+Enter` để lưu, `j` để tiến và `k` để lùi.
   Xuất JSON sau mỗi lượt và giữ bản sao riêng vì tự lưu trên trình duyệt có thể bị mất.
   Khi tiếp tục, mở đúng live và nhập bản JSON đã xuất.
5. Kiểm tra bản xuất bằng lệnh dưới đây với đường dẫn thực tế.
   Lệnh chỉ xác thực và báo tiến độ, không ghi đè nhãn nguồn và không bật huấn luyện.

```powershell
python -m training.src.data.review --data-dir data --import-json "duong-dan-den-ban-xuat.json"
```

Đặt các bản JSON đã xuất vào `data/Data_label_review/` rồi kiểm tra tiến độ toàn bộ bằng `python -m training.src.data.review_progress --data-dir data`.
Lệnh đọc cả thư mục con, không tính trùng quyết định giữa các lần lưu tương thích và không cộng Positive cũ vào quyết định mới.
Nếu gặp xung đột, giữ cả hai bản để phân xử thay vì chọn bản mới nhất theo thời gian.
Không tính phần bị cách ly là đã review hoặc Negative.

### Đối chiếu ba nguồn đề xuất AI

Mỗi model đọc văn bản và biên sản phẩm riêng theo `training/brain_annotation.md`, không sử dụng highlight cũ làm đáp án.
Đặt bản nháp của từng model dưới `Data_brain_suggestions/drafts`, `Data_worker_suggestions/drafts` và `Data_tester_suggestions/drafts` trong `data/`.
Các lệnh sau chỉ mở rộng và kiểm tra bản nháp có sẵn, không tự gọi model:

```powershell
python -m training.src.data.brain_suggestions publish --model Brain
python -m training.src.data.brain_suggestions publish --model Worker
python -m training.src.data.brain_suggestions publish --model Tester
python -m training.src.data.consensus
```

Phải có đủ ba nguồn cùng phiên bản để tạo `Data_consensus_suggestions/v1`.
Đề xuất theo đa số, nếu ba ý kiến khác nhau thì chọn `uncertain`.
Ưu tiên xem các dòng bất đồng, chưa chắc chắn hoặc mâu thuẫn với Positive cũ.
Unlabeled không có phiếu bầu; đồng thuận không chứng minh nhãn đúng.
Không dùng phiếu bầu hay nhận xét của model để tính điểm đánh giá hoặc thay thế nhãn người xác nhận.

### Duyệt nhanh kết quả đồng thuận

Chạy `python -m training.src.data.quick_review --data-dir data` sau khi tổng hợp.
Các trang HTML nằm trong `data/Data_label_review/consensus-v1/`, riêng biệt với nhãn xuất và các trang review ban đầu.
Với v1, Worker và Tester có hash hướng dẫn khác Brain chỉ do đường dẫn ví dụ trong hướng dẫn; bộ kiểm tra tái tạo đúng biến thể đường dẫn và từ chối thay đổi khác.
Không chỉnh file hướng dẫn để đổi model; dùng `--model` như trên.

1. Điền mã người duyệt và phiên bản mới, ví dụ `review-1.0-r1`.
2. Khi cần đánh giá độc lập, giữ chế độ duyệt mù từ đầu tới cuối, không mở gợi ý trước khi quyết định.
3. Để duyệt có trợ giúp trên phần dành cho train, bỏ chọn duyệt mù và chọn bộ lọc **Ưu tiên**.
   Đọc văn bản cùng lý do, bấm vào phần văn bản để rời ô nhập, nhấn `Space` để đồng ý với gợi ý đang hiển thị hoặc `1/2/3` để tự quyết định.
4. Trang tự chuyển sau mỗi quyết định, `U` hoàn tác, `J/K` di chuyển.
   Chuyển sang **Chưa duyệt** sau khi xử lý nhóm ưu tiên; phần còn lại không tự được xác nhận.
5. Xuất JSON, lưu vào `data/Data_label_review/` và chạy `python -m training.src.data.review_progress`.
   Bản lưu trong trình duyệt không phải bản xuất trên đĩa.

### Vòng chọn mẫu từ nhãn đã duyệt

Giữ `live_003` cho test và `live_004` cho validation trong đợt thu thập này.
Không mở gợi ý AI cho `live_003`; `live_004` đã có nhãn hỗ trợ AI theo phương án A.
Bộ chọn mẫu chỉ dùng các dòng Positive và Negative đã có quyết định trong các bản xuất của 5 live còn lại.
Điểm ưu tiên là khoảng cách tới xác suất 0,5, không phải F1 hay xác suất đúng của nhãn.
Chạy tại thư mục gốc với Python, đổi số vòng mỗi khi có thêm quyết định.

```powershell
python -m training.src.data.active_review --data-dir data --test-live live_003 --validation-live live_004 --limit 25 | Out-File -Encoding utf8 -NoClobber data/Data_reports/round-1.json
python -m training.src.data.active_pages data/Data_reports/round-1.json --name round-1
```

Không đặt file kế hoạch trong `Data_label_review/` vì đó không phải bản xuất của người duyệt.
Mở `data/Data_label_review/round-1/index.html` và duyệt từng trang, dùng cùng bí danh và phiên bản như lần trước.
Các trang vòng mới chỉ hiển thị danh sách cần quyết định; không cần nhập lại bản cũ đã lưu trên đĩa.
Xuất từng JSON vào `data/Data_label_review/`, giữ cả bản cũ, sau đó chạy lại `python -m training.src.data.review_progress`.
Không dùng bản kế hoạch cũ để tạo trang sau khi đã nhập thêm quyết định.
Sau khi nhận đủ bản xuất, chạy `python -m training.tests.check_round_intake 2` (thay `2` bằng số vòng vừa kết thúc).
Công cụ kiểm tra đủ chỉ số từng vòng đã giao, không chọn trùng giữa các vòng và không chọn từ hai nhóm giữ riêng.
Khi chủ nhãn xác nhận lỗi nhập bí danh, lưu bản gốc ngoài `Data_label_review/` và chỉ hiệu chỉnh trường `reviewer` cấp tệp.
Giữ nguyên ghi chú lịch sử và mọi quyết định, không dùng bí danh trong ghi chú để phân nhóm người duyệt.

### Chọn mẫu hỗn hợp từ vòng 3

Với `--mixed-seed 363`, mỗi live train đóng góp ba đoạn gần ngưỡng 0,5 nhất rồi hai đoạn từ phần còn lại theo thứ tự SHA-256 của `seed:live_id:segment_idx`.
Cách này bổ sung đoạn ngoài nhóm bất định nhưng không tạo tập đánh giá đại diện.
Không dùng các đoạn này để tính điểm test độc lập.
Không truyền `--mixed-seed` để tái tạo thuật toán cũ trên cùng ảnh chụp dữ liệu.

```powershell
python -m training.src.data.active_review --test-live live_003 --validation-live live_004 --limit 25 --mixed-seed 363 | Out-File -Encoding utf8 -NoClobber data/Data_reports/round-3.json
python -m training.src.data.active_pages data/Data_reports/round-3.json --name round-3
```

Sau khi nhận kết quả vòng 3, kiểm tra `python -m training.tests.check_round_intake 3` trước khi cập nhật bộ chọn.

### Chẩn đoán sau vòng 3

Chạy `python -m training.src.data.review_diagnostic` từ thư mục gốc.
Lần lượt giữ lại một trong năm live train và fit trên bốn live còn lại.
`summary` tính Precision, Recall, F1 dương và AP gộp từ các dự đoán ngoài fold; `mean_live_f1` đặt trọng số bằng nhau cho từng live.
AP nhóm các điểm bằng nhau trước khi cộng phần diện tích tương ứng; ngưỡng phân loại cố định 0,5.
Báo cáo chỉ chứa số liệu tổng hợp và hash đầu vào, không chứa transcript hay bí danh.
Không suy rộng kết quả từ mẫu chọn thích nghi sang toàn bộ livestream và không lấy đó làm căn cứ triển khai serving.

Kết quả tại `data/Data_reports/diagnostic-round-3.json` trên 89 quyết định nhị phân có hỗ trợ AI (39 Positive, 50 Negative), loại 3 Uncertain:

| Phương pháp | TP/FP/TN/FN | Precision | Recall | F1 dương | AP | F1 trung bình theo live |
|---|---|---:|---:|---:|---:|---:|
| Luôn chọn | 39/50/0/0 | 0.4382 | 1.0000 | 0.6094 | 0.4382 | 0.5741 |
| M0 | 2/0/50/37 | 1.0000 | 0.0513 | 0.0976 | 0.4670 | 0.0889 |
| M1 | 5/9/41/34 | 0.3571 | 0.1282 | 0.1887 | 0.3914 | 0.2167 |
| M1 balanced | 19/22/28/20 | 0.4634 | 0.4872 | 0.4750 | 0.4826 | 0.4679 |

M1 dùng L2 0,01 và 150 bước tối ưu với tốc độ học 1; bản balanced tính trọng số từ số mẫu mỗi lớp trên bốn live fit.
M1 balanced chọn nhầm 8/13 Negative ở live_001 và bỏ sót 13/16 Positive ở live_007.
Không chỉnh ngưỡng theo các kết quả này; cần validation mù trước khi chọn cấu hình.

### Phương án A: validation có hỗ trợ AI

Sau khi nhận đủ 211 quyết định của `live_004`, chủ dữ liệu đã chọn dùng live này cho phát triển, không dùng làm test độc lập.
Bảo toàn trạng thái `ai_assisted` và `human_override`, không chuyển thành `blind`.
Kiểm tra riêng nguồn gốc bằng `python -m training.src.data.assisted_validation`.
Lệnh dưới fit lại M1 và đầu phân loại M2 trên năm live train rồi đánh giá M0/M1/M2 trên `live_004`:

```powershell
uv run --no-project --python 3.12 --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 python -m training.src.data.assisted_comparison --encoder-dir "$env:LOCALAPPDATA\highlight-m2"
```

Báo cáo phân biệt điểm ở ngưỡng 0,5 và điểm chọn từ 19 ngưỡng trên chính tập validation.
Không so sánh trực tiếp với F1 từ các fold train có phân bố khác, không dùng điểm đó làm kết quả test.
Giữ `live_003` cho đánh giá mù sau khi khóa mô hình, cấu hình và ngưỡng.

`data/Data_reports/assisted-comparison-v1.json`: 89 dòng train và 211 dòng validation có hỗ trợ AI (50 Positive, 161 Negative).

| Model | F1 tại 0,5 | Ngưỡng chọn | F1 tại ngưỡng chọn | AP |
|---|---:|---:|---:|---:|
| M0 | 0.0678 | 0.50 | 0.0678 | 0.2364 |
| M1 | 0.0000 | 0.40 | 0.4424 | 0.4528 |
| M1 balanced | 0.3896 | 0.45 | 0.4444 | 0.4530 |
| M2 | 0.5116 | 0.50 | 0.5116 | 0.5391 |
| M2 balanced | 0.4870 | 0.55 | 0.5057 | 0.5391 |

M2 ở ngưỡng 0,5 phát hiện 22/50 Positive và chọn nhầm 14/161 Negative.
Đây là mốc so sánh ở cấp segment cho các thử nghiệm tiếp theo, không phải đánh giá sự kiện hoặc chứng nhận triển khai.

### Kiểm tra duyệt mù và chẩn đoán M2

`python -m training.src.data.blind_validation` kiểm tra riêng `live_004` sau khi lưu JSON vào `data/Data_label_review/`.
Kiểm tra `validation_ready`, không suy diễn từ mã thoát 0: thiếu dòng, còn Uncertain hoặc sai nguồn gốc đều chặn nghiệm thu.
Trạng thái `blind` chỉ ghi nhận chế độ tại lúc quyết định, không chứng minh người duyệt chưa từng xem AI.
Không bật gợi ý trong lúc đánh giá, không dùng `live_003` để chỉnh tham số.

M2 thử nghiệm dùng encoder đóng băng [paraphrase-multilingual-MiniLM-L12-v2](https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2) (Apache-2.0), ONNX CPU và SentencePiece.
Đặt `onnx/model_quint8_avx2.onnx` và `sentencepiece.bpe.model` từ revision `e8f8c211226b894fcb81acc59f3b34ba3efd5f42` trực tiếp dưới `$env:LOCALAPPDATA\highlight-m2`.
Không đưa trọng số hoặc dữ liệu vào Git.

```powershell
uv run --no-project --python 3.12 --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 python -m training.src.data.m2_diagnostic --encoder-dir "$env:LOCALAPPDATA\highlight-m2"
```

Mỗi đoạn được mã hóa riêng với tối đa 128 token, lấy trung bình và chuẩn hóa L2.
Chỉ lưu vector trong bộ nhớ trong lần chạy; mỗi fold fit lại lớp logistic trên bốn live train.
So sánh với M1 chỉ khi `input_sha256` giống nhau; không dùng báo cáo để xuất model hoặc tuyên bố chất lượng test.
Bản `data/Data_reports/diagnostic-m2-round-3.json` có cùng hash 89 dòng với M1: M2 F1 0,1923 và AP 0,4641; M2 balanced F1 0,4615 và AP 0,5287.
Ở ngưỡng 0,5, M2 balanced bỏ sót toàn bộ 7 Positive của live_006, chưa đủ cơ sở chọn triển khai.

### P0.7: Snapshot PySpark cho phương án A

```powershell
uv run --no-project --python 3.12 --with jdk4py==17.0.9.2 --with pyspark==3.5.6 --with pyarrow==26.0.1 python -m training.src.data.parquet_snapshot
uv run --no-project --python 3.12 --with pyarrow==26.0.1 python -m training.tests.check_parquet_snapshot
```

Nếu chưa đặt `JAVA_HOME`, công cụ dùng runtime Java của jdk4py trong môi trường uv.
Spark SQL local[2] nối ba bảng khoảng và review vào từng segment, sau đó PyArrow ghi ba tệp Parquet và đối chiếu lại toàn bộ dòng.
Chỉ dùng cách thu thập về driver này cho snapshot giới hạn 1.370 dòng, không coi là benchmark phân tán.
`data/Data_parquet/assisted-v1` không ghi đè; kiểm tra bản có sẵn bằng lệnh thứ hai.
Manifest chứa hash bản phát hành, các bản xuất review và năm tệp đầu ra.
Bảy fold trong `splits.json` chưa kích hoạt, không đảo vai trò test để chọn tham số.
Không dùng `label`, thông tin sản phẩm, trường `legacy_positive`, ID hoặc provenance làm đặc trưng.

### M3: môi trường thử nghiệm Windows

Đã kiểm tra trên RTX 5060 Ti với Python 3.12, PyTorch `2.9.1+cu128` từ chỉ mục CUDA 12.8 của PyTorch, `transformers==4.49.0`, `safetensors==0.5.3`, `underthesea==9.5.0` và `pyarrow==26.0.1`.
Phép thử cập nhật AdamW trên RoBERTa nhỏ khởi tạo ngẫu nhiên chỉ xác minh môi trường, không phải fine-tuning PhoBERT.
`python -m unittest training.tests.test_m3_inputs` kiểm tra đầu vào Parquet khi có PyArrow.
Với `vinai/phobert-base-v2`, cần được cấp quyền trên trang mô hình và đăng nhập Hugging Face cục bộ bằng `uvx hf auth login`.
Không đưa token vào mã nguồn, tham số dòng lệnh hoặc báo cáo.

Chạy kiểm tra vòng huấn luyện từ thư mục gốc trên PowerShell:

```powershell
$deps = @('--no-project','--python','3.12','--with','torch==2.9.1+cu128','--with','transformers==4.49.0','--with','underthesea==9.5.0','--with','pyarrow==26.0.1','--with','safetensors==0.5.3','--index','https://download.pytorch.org/whl/cu128','--index-strategy','unsafe-best-match')
uv run @deps python -m training.src.data.m3_experiment --smoke --device cuda --mode head
```

`--smoke` dùng RoBERTa hai tầng khởi tạo ngẫu nhiên và ID byte UTF-8 sau khi tách từ, không dùng từ vựng học từ validation.
Báo cáo smoke chỉ nhằm kiểm tra đường truyền dữ liệu và tối ưu, không báo F1, không xuất model.
`--mode last` mở tầng cuối, `--mode full` mở toàn bộ encoder, `--balanced` tính trọng số từ train.
Để thử checkpoint thật, thay `--smoke` bằng `--checkpoint <thư_mục_cục_bộ>` chứa `config.json`, `vocab.txt`, `bpe.codes`, `pytorch_model.bin` từ revision `5fa53c5412ff8eaa68ac485d9ed891a35441e83d` của `vinai/phobert-base-v2`.
Không tự chuyển sang smoke khi checkpoint sai hoặc thiếu.

Lệnh tái lập sau khi đã tải và xác minh checkpoint (dùng `$deps` ở trên):

```powershell
$checkpoint = Join-Path $env:LOCALAPPDATA 'highlight-m3\5fa53c5412ff8eaa68ac485d9ed891a35441e83d'
uv run @deps python -m training.src.data.m3_experiment --checkpoint $checkpoint --device cuda --mode head --epochs 5
```

Báo cáo `data/Data_reports/m3-phobert-head-v1.json` ghi nhận epoch 2 có BCE validation thấp nhất (0,6027).
Tại ngưỡng 0,5 không có dự đoán dương; tại 0,4 có 36 TP và 85 FP, F1 0,4211 và AP 0,4519.
Đây là validation có hỗ trợ AI, không phải điểm test.
Với `--mode last`, chỉ mở thêm tầng Transformer cuối: tại 0,4 có 18 TP, 17 FP, 32 FN, F1 0,4235 và AP 0,5006.
Với `--mode full`, epoch 3 cho BCE thấp nhất; F1 tại 0,5 là 0,5238 và tại 0,65 là 0,5455 (21 TP, 6 FP), AP 0,6018.
Với `--mode full --balanced`, epoch 3 cho BCE thấp nhất; F1 tại 0,5 là 0,5217 và tại 0,65 là 0,5610 (23 TP, 9 FP), AP 0,5784.
Hai cấu hình cùng dùng tối đa 5 epoch, seed 363 và 89 mẫu train.
Không dùng kết quả này để chứng nhận triển khai: chỉ có một live validation và ngưỡng được chọn trên chính live đó.
Dùng `python -m training.tests.check_m3_reports head last full full-balanced` để kiểm tra hash đầu vào trong báo cáo, điều kiện dừng, ma trận nhầm lẫn và ngưỡng đã chọn.
Kiểm tra này không thay thế việc chạy lại mô hình.

### M4: MiniLM đóng băng và BiGRU

Chạy từ thư mục gốc trong PowerShell với `$deps` của M3 và hai tệp MiniLM đã xác minh:

```powershell
uv run @deps --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 python -m training.src.data.m4_experiment --encoder-dir "$env:LOCALAPPDATA\highlight-m2" --device cuda
```

MiniLM ONNX chạy trên CPU, BiGRU chạy trên thiết bị chỉ định.
Chỉ văn bản được mã hóa; không sử dụng nhãn cũ, sản phẩm hoặc ID làm đặc trưng.
94 chuỗi train có 1.077 đoạn nhưng chỉ 89 nhãn nhị phân; 14 chuỗi validation có 211 đoạn.
Thời gian nhìn trước tính theo timestamp video, không phải thời gian xử lý trên máy.
Không suy ra thời gian chờ thực tế của video đã ghi từ con số này.

Kết quả `data/Data_reports/m4-context-v1.json` trên validation có hỗ trợ AI:

| Window/stride | Balanced | F1 tại 0,5 | Ngưỡng chọn | F1 chọn | AP | Nhìn trước p95 (s) |
|---|---|---:|---:|---:|---:|---:|
| 16/8 | Không | 0,0000 | 0,35 | 0,4839 | 0,5089 | 176,78 |
| 16/8 | Có | 0,1455 | 0,45 | 0,5577 | 0,5526 | 176,78 |
| 64/32 | Không | 0,3947 | 0,45 | 0,5138 | 0,5378 | 631,68 |
| 64/32 | Có | 0,5088 | 0,50 | 0,5088 | 0,5331 | 631,68 |

M4 16/8 balanced tìm được 29/50 Positive nhưng có 25 FP, so với 23/50 và 9 FP của M3 full balanced.
Không có bằng chứng M4 vượt M3 về F1 trên live này.

### Đo CPU cho bốn ứng viên

```powershell
uv run @deps --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 --with psutil python -m training.src.data.cpu_benchmark
```

Dùng `$deps` của M3 và cache trong `LOCALAPPDATA`; có thể thêm `--candidate M3.4` để chạy riêng.
`assisted_validation_cpu_only` chỉ nói về thiết bị suy luận, không phải toàn bộ quy trình: cần CUDA để tái tạo M3/M4, M2 được fit trên CPU.
Tiến trình đầu tái tạo trọng số trong thư mục tạm, đối chiếu tất cả 19 ngưỡng đã lưu.
M3 chia yêu cầu thành microbatch 8; cả bốn ứng viên phải trả danh sách xác suất đầy đủ, giống hệt qua các lần đo CPU.
Hai kích thước yêu cầu lấy từ cùng một chuỗi 66 đoạn, không đại diện cho phân bố độ dài văn bản của các live khác.
Tiến trình sau ẩn CUDA, đặt hai luồng tính toán, đo trên 16 và 64 đoạn đầu của cùng chuỗi liên tục dài nhất ở `live_004`.
M4 chia tiếp thành cửa sổ 16/8 và trung bình xác suất tại vị trí chồng lấn.
Mỗi cỡ dùng một lượt khởi động và 20 lượt đo; P95 là phần tử thứ 19 sau khi sắp xếp.
Throughput là tổng số đoạn chia tổng thời gian dự đoán, không bao gồm HTTP.
RAM là RSS toàn tiến trình, gồm thư viện, không chỉ tensor; kích thước tệp gồm trọng số và tokenizer, không gồm môi trường Python.
Thời gian tải tính từ lúc gọi loader đến khi trả về hàm dự đoán, không gồm công việc khởi tạo trễ ở lần gọi đầu.
Đối chiếu riêng 211 xác suất theo từng chuỗi validation, sai số tối đa 0,0001, không được đổi nhãn tại ngưỡng đã chọn.
Không ghi văn bản, xác suất từng dòng hoặc trọng số vào báo cáo.
Các tệp đo là thành phần tạm, không phải artifact tương thích `model-inference-contract.md`: cần đóng gói tokenizer/encoder với đầu vào chuỗi và kiểm tra khác biệt Underthesea với PyVi trước khi tích hợp.
Sau khi lưu JSON ở `data/Data_reports/cpu-benchmark-v1.json`, chạy `python -m training.tests.check_cpu_benchmark` để kiểm tra kết quả tổng hợp.
Nếu giới hạn thời gian chạy ngắn, dùng `--candidate` lần lượt cho `M2`, `M3.3`, `M3.4`, `M4.2` và lưu stdout UTF-8 vào `data/Data_reports/cpu-<tên>-v1.json` sau từng lần thành công.
`python -m training.tests.check_cpu_benchmark --merge` kiểm tra đủ bốn báo cáo, cấu hình chung và ngưỡng tương ứng rồi tạo báo cáo tổng hợp không ghi đè.
Lần chạy đầu trên i5-14400F bị ngắt sau 600 giây; phần M2 được phục hồi từ dòng `M2 PASS` đầy đủ của stderr và metadata cố định của trình điều phối, không dùng số liệu dở dang của ứng viên khác.

### Khóa ứng viên đánh giá mù

Trên CPU i5-14400F, P95 cho 64 đoạn của M2/M3.3/M3.4/M4.2 lần lượt là 2,228/16,707/16,746/2,173 giây.
M4.2 đạt 29,56 đoạn/s, F1 validation 0,5577 và recall 0,58 so với M3.4 đạt 3,84 đoạn/s, F1 0,5610 và recall 0,46.
Chọn M4.2 cho đánh giá mù vì throughput và recall, chấp nhận nhiều báo động giả hơn (25 thay vì 9) và cần ngữ cảnh tương lai.
`training.src.data.lock_m4` đã tạo khóa một lần trước khi có quyết định của `live_003`.
Khóa `data/Data_reports/m4-lock-v1.json` có SHA-256 `493025cdbc0edf31f321471785259dee284c3925b50fb954361cdda7b9bbfe3e`.
Giữ nguyên `LOCALAPPDATA/highlight-eval-m4-v1`, không dùng như artifact serving hoặc đổi ngưỡng sau khi có nhãn test.
Sau phân xử, `blind_test_audit` dùng sổ riêng của `final_test`; `review_progress` loại thư mục `blind-test-v1` khỏi thống kê phát triển.
`data/Data_reports/live_003-locked-test-v1.json` ghi kết quả test mù: 29 Positive, 53 Negative, TP 1, FP 2, TN 51, FN 28, F1 0,0625, AP 0,4913.
Không triển khai M4.2, không điều chỉnh ngưỡng trên test và không dùng lại live này để chứng nhận mô hình mới.
Với hai người duyệt, chạy `python -m training.src.data.final_test` để kiểm tra riêng hai nguồn và bản phân xử, không chạy dự đoán.
Không chỉnh sửa reviewer hoặc nhập hai nguồn thành một review_progress giả.
Chỉ dùng `--score` sau khi nghiệm thu nhãn, với trọng số đã khóa và không dò lại ngưỡng.

### 7B: kiểm tra độ ổn định theo live

```powershell
uv run @deps --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 python -m training.src.data.group_generalization --encoder-dir "$env:LOCALAPPDATA\highlight-m2" --device cuda
```

`data/Data_reports/generalization-7b-v1.json` chỉ dùng 5 live train, 89 nhãn nhị phân, không dùng live_003 hoặc live_004.
Mỗi lượt ngoài fit 4 live trong đúng 4 epoch; bốn lượt bên trong chọn ngưỡng theo F1 trung bình đều giữa các live, không dùng nhãn của live ngoài.
Cả năm lần chọn 0,45; F1 trung bình theo live là 0,6059 so với 0,5741 của luôn Positive.
Tại 0,40 và 0,50, F1 trung bình lần lượt là 0,5741 và 0,2994.
F1 gộp 0,6552 đi kèm 77 dự đoán Positive trên 89 dòng, 39 FP; không phải điểm test mới.
Không dùng các ngưỡng `oracle_only` để chọn cấu hình.
Các nhãn đã được lấy mẫu chủ động và hỗ trợ AI, chưa đại diện cho toàn bộ live.

### 7C: kiểm định Silver và đối chứng Gold-only

`python -m training.src.data.pilot_intake` kiểm tra bản xuất pilot đã ràng buộc với mẫu và nguồn phiếu AI.
Trên 50 quyết định mù (8 Positive), đa số đúng 5/10 đề xuất Positive và 28/31 Negative; không dùng Silver để fit.
`python -m training.src.data.pilot_gold` chạy trên CPU với PyTorch, NumPy, PyArrow, SentencePiece, ONNX Runtime và encoder `highlight-m2` đã khóa trong LOCALAPPDATA.
Mỗi lượt chỉ fit trên nhãn cũ của bốn live khác; không dùng 50 nhãn pilot để fit hay chọn ngưỡng.
`data/Data_reports/pilot-gold-v1.json` ghi F1 gộp M2 0,1333 và M4.2 0,1026, thấp hơn luôn Positive 0,2759.
Đây là chẩn đoán trên năm live phát triển, không phải kết quả của trọng số M4.2 đóng băng trên test độc lập.

### 7D: MiniLM M6, chẩn đoán nhóm theo live

```powershell
uv run --no-project --python 3.12 --with numpy --with pyarrow==26.0.1 --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 python -m training.src.data.m6_experiment
```

`data/Data_reports/m6-development-v1.json` báo cáo gộp dự đoán ngoài fold riêng cho 89 dòng assisted và 50 dòng pilot, không phải macro F1.
Chỉ chọn ngưỡng bên trong theo macro F1 của bốn live; AP dùng điểm liên tục, không phụ thuộc ngưỡng.
M6.4 tại 0,50 đạt TP 3, FP 9, TN 33, FN 5 trên pilot, F1 0,30, AP 0,2498.
M6.2 tốt nhất theo ngưỡng lồng nhau trên pilot với F1 0,2927, Precision 0,1818.
Không có ứng viên đạt điều kiện xuất, không dùng pilot như chứng nhận độc lập.

### 7D.2: M7.1 E5 Small

[Model card MIT](https://huggingface.co/intfloat/multilingual-e5-small/tree/614241f622f53c4eeff9890bdc4f31cfecc418b3), sáu SHA-256 cố định trong `m7_artifacts.py`.
Tải vào `%LOCALAPPDATA%/highlight-e5-small-v1`, không đưa trọng số vào Git.

```powershell
uv run --no-project --python 3.12 --with huggingface-hub==0.36.0 python -m training.src.data.m7_artifacts
uv run --no-project --python 3.12 --with torch==2.9.1+cu128 --with transformers==4.49.0 --with safetensors==0.5.3 --with pyarrow==26.0.1 --with sentencepiece==0.2.3 --index https://download.pytorch.org/whl/cu128 --index-strategy unsafe-best-match python -m training.src.data.m7_experiment --device cuda
```

`data/Data_reports/m7-1-development-v1.json` giữ tên đầu M6.1 đến M6.4 để đối chiếu với MiniLM.
E5 đóng băng chạy FP32 với `query: ` cho cả hai phía trong tác vụ phân loại đối xứng, 128 token và masked mean chuẩn hóa L2.
Đầu context tại ngưỡng 0,50 đạt F1 0,2727, AP 0,2797 trên pilot so với MiniLM int8 F1 0,30, AP 0,2498.
Không tách được ảnh hưởng của đổi encoder khỏi khác biệt lượng tử hóa; không đạt điều kiện triển khai.

### 7D.2: M7.2 E5 Base

Thêm `--base` vào cuối cả hai lệnh M7.1 trên để tải và chạy [E5 Base MIT](https://huggingface.co/intfloat/multilingual-e5-base/tree/d128750597153bb5987e10b1c3493a34e5a4502a) 768 chiều trong `%LOCALAPPDATA%/highlight-e5-base-v1`.
`data/Data_reports/m7-2-development-v1.json` lưu điểm trong và ngoài fold tại `folds[live].audit` để kiểm tra ngưỡng và AP; giữ cục bộ.
`outer` theo thứ tự assisted rồi pilot; `inner` chỉ có điểm assisted đối chiếu với nhãn `assisted` của live tương ứng.
Đầu context ngưỡng 0,50 đạt TP 1, FP 11, TN 31, FN 7 trên pilot, F1 0,10, AP 0,1768; không thay thế MiniLM.

### 7D.3: duyệt mù bổ sung train

Mở `data/Data_reports/train-blind-r1.html` bằng trình duyệt, chọn nhãn đoạn giữa, xuất JSON sau 50 quyết định và giữ ngoài `Data_label_review`.
Hash mẫu `aa848c98c787098066fd3936150e3dc3d58d61f298341ccb3f00839f844e0f60`.
Chạy `uv run --no-project --python 3.12 --with pyarrow==26.0.1 python -m training.src.data.train_blind --check <file.json>` để kiểm tra mà không nhập vào train.
Không truyền `--check` chỉ tạo HTML nếu chưa tồn tại.

### 7D.4: tập phát triển train-r1-v1

`uv run --no-project --python 3.12 --with pyarrow==26.0.1 python -m training.src.data.r1_cohort` kiểm tra bản ghép trong RAM và in manifest, không thay đổi Parquet hay JSON gốc.
Đầu vào nhị phân gồm 89 quyết định có hỗ trợ AI và 50 quyết định mù bổ sung; tổng 45 Positive và 94 Negative, không bao gồm pilot.
SHA-256 của danh sách theo live gồm chỉ số, văn bản và nhãn là `9c25924deb4d559920191867efb888abf14945742724ff6b67e615c0be062125`.
Quyền fit chỉ áp dụng cho thí nghiệm phát triển này, không cấp phép triển khai.

### 7D.5-6: đối chứng R1

```powershell
uv run --no-project --python 3.12 --with torch==2.9.1+cu128 --with transformers==4.49.0 --with safetensors==0.5.3 --with pyarrow==26.0.1 --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 --index https://download.pytorch.org/whl/cu128 --index-strategy unsafe-best-match python -m training.src.data.r1_experiment
```

Lệnh kiểm tra `data/Data_reports/train-r1-v1.json` rồi in báo cáo để đối chiếu `data/Data_reports/r1-development-v1.json`.
Trong mỗi fold, điểm `outer` theo thứ tự `mixed` rồi `pilot`, điểm `inner` chỉ cho `mixed` của live tương ứng.
Tại 0,50 trên pilot, F1 context MiniLM giảm từ 30% xuống 21,05%, E5 Small từ 27,27% xuống 23,08%.
Không so sánh trực tiếp chỉ số trên nhóm 139 dòng với nhóm 89 dòng cũ vì tập chấm khác nhau.

### 7D.7: M8 xếp hạng theo cặp

```powershell
uv run --no-project --python 3.12 --with numpy --with pyarrow==26.0.1 --with sentencepiece==0.2.3 --with onnxruntime==1.32.0 python -m training.src.data.m8_experiment
```

`data/Data_reports/m8-development-v1.json` ghi 346 cặp khả dụng trong 10 run trên toàn tập, từng lượt chỉ dùng các live thuộc phần fit.
M8.2 chính ở 0,50 có F1 11,76%, AP 18,83% trên pilot.
M8.1 với ngưỡng lồng nhau phát hiện 7/8 nhưng có 31 dương giả, không đủ điều kiện triển khai.

### 7D.8: trọng số theo nguồn

Dùng lệnh R1 với module `training.src.data.m9_experiment` để tái lập `data/Data_reports/m9-development-v1.json`.
M9.2 chỉ fit 40 dòng mù mỗi lượt ngoài, M9.4 giảm trọng số nhóm assisted, M9.5 cân bằng lớp, nguồn và live.
M9.4 tại 0,50 có F1 pilot 19,05% với MiniLM và 16% với E5 Small, đều thấp hơn R1.
M9.5 MiniLM theo ngưỡng lồng nhau có 6 TP, 23 FP, F1 32,43%; đây là kết quả phụ trên pilot phát triển.

## Điều kiện huấn luyện

Bản chuyển đổi ban đầu không có Negative đã xác nhận.
Review theo [hướng dẫn 1.0](../docs/HUONG_DAN_GAN_NHAN.md) trước khi huấn luyện phân loại nhị phân.
Không tính `unlabeled` hoặc `uncertain` vào loss hay đánh giá.
Chia theo livestream trước khi tạo cửa sổ và chỉ chọn ngưỡng bằng validation.
Serving dùng [giao ước inference](../docs/contracts/model-inference-contract.md), không import mã trong thư mục này.
