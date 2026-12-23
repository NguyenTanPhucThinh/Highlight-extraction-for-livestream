# Feature Specification: Huấn luyện offline

> Module: `training/` | [Kế hoạch](../../../training/DATA_PREPARATION_AND_MACHINE_LEARNING_TRAINING.md) | [Inference](../../contracts/model-inference-contract.md)

## Mục tiêu và phạm vi

Dự đoán một xác suất hữu hạn trong [0,1] cho mỗi segment theo đúng thứ tự đầu vào.
Serving chỉ dùng artifact và adapter độc lập, không import training.
Không dùng ID, sản phẩm gán tay hoặc nhãn làm đặc trưng.

## Luồng và nghiệm thu

Nguồn chỉ đọc -> [Hybrid](../../GIAO_UOC_DU_LIEU.md) -> [review](../../HUONG_DAN_GAN_NHAN.md) -> Parquet -> huấn luyện theo live -> đánh giá -> artifact CPU.
Lỗi ánh xạ chặn xuất dữ liệu; thiếu media chỉ chặn tác vụ cần media đó.
Đối chiếu mọi segment, khoảng và hash trước và sau chuyển đổi.
Chỉ dùng 0 và 1 đã xác nhận cho loss và metric; đánh giá sự kiện trên vùng review đầy đủ.

## Giai đoạn 1B: phạm vi phát hành theo mục đích

Bản đầy đủ tiếp tục yêu cầu mọi timestamp hợp lệ.
Không sửa `Data_processed`, không biến `Data_review_preview` thành dữ liệu huấn luyện bằng cách đổi cờ.

### Đối chiếu `live_001`

Bản ứng viên độc lập cần giữ hash MP4 và transcript, index, văn bản, các mốc hợp lệ cũ và toàn bộ biên nhãn.
Với mỗi mốc đề xuất, phải có bằng chứng tiếng nói tương ứng trên trục thời gian media, không chỉ mức năng lượng hoặc khoảng trống giữa hai câu.
Các đoạn lặp không thể gắn duy nhất vào audio vẫn cách ly, không chia đều thời gian hoặc gán thời lượng tối thiểu.
Chỉ đưa bản sửa vào phiên bản mới sau kiểm tra độc lập và xác minh các trường hợp mơ hồ.
Không cộng các mốc ứng viên vào số liệu bản phát hành gốc.

### Bản nguồn Text-only giới hạn

- Đọc trực tiếp nguồn gốc, kiểm tra lại theo P0.1 đến P0.3 và tách các dòng có thời lượng không dương, với điều kiện mốc hữu hạn, không âm, không nằm trong highlight và không là biên annotation.
- Chặn các lỗi khác; không tự xóa hoặc sửa văn bản nghi lặp dù timestamp hợp lệ.
- Bảo toàn đủ 1.454 khóa gốc trong hai phần không giao nhau: 1.370 dòng có mốc hợp lệ và 84 dòng cách ly của v1.
- Riêng `live_005` và `live_006` giữ cách ly lần lượt 1 và 18 dòng cho tới khi có nguồn đối chiếu.
- Không đánh lại index hoặc nối cửa sổ qua lỗ hổng; không tính điểm sự kiện cho live không đầy đủ.
- Giữ 86 khoảng, 169 Positive và 1.285 Unlabeled tính chung hai phần; không suy diễn nhãn Negative.
- Nghiệm thu bản nguồn chỉ cho phép chuẩn bị review, không cho phép tính loss, benchmark, xuất mô hình hay dùng cho audio.

## Giai đoạn 2C: ưu tiên gán nhãn

Vòng 1 dùng `live_003` làm test dự kiến và `live_004` làm validation dự kiến, vì cả hai chưa có quyết định review và không có dòng cách ly.
Không dùng hai live này để fit, chọn mẫu hoặc thay đổi tham số trong vòng này.
Phương án A được chủ dữ liệu xác nhận sau vòng 3: giữ `live_004` làm validation có hỗ trợ AI, không xem là đánh giá độc lập.
Không sửa provenance hay hạ điều kiện kiểm tra duyệt mù; `live_003` phải được duyệt mù, chỉ mở điểm sau khi khóa mô hình và ngưỡng.
Thiếu media không cho phép kết luận về chất lượng cắt clip.
Fit trên 89 nhãn nhị phân train, không dùng nhãn validation để fit; so sánh F1 dương tại 0,5 và trên lưới 0,05 đến 0,95 bước 0,05.
Khi F1 bằng nhau ưu tiên precision, sau đó gần 0,5 nhất, rồi ngưỡng cao hơn.
Điểm đã tối ưu chỉ dùng để chọn cấu hình vì được đo trên chính tập chọn ngưỡng.
Đây là phân chia tạm cho một vòng thu thập nhãn, không phải kết quả cross-validation 7 fold.
Không báo cáo các fold đảo vai trò như test độc lập nếu nhãn được chọn thích nghi khi live đó từng ở train.

Chỉ fit bộ chọn mẫu trên Positive và Negative do người review xác nhận ở train.
Bỏ qua Uncertain, các dòng cách ly, phiếu AI và nhãn gốc chưa kiểm lại.
Ưu tiên theo độ gần 0,5 trong từng live và luân phiên giữa các live, không dùng điểm làm nhãn hoặc hiển thị điểm trên trang review.
Từ vòng 3 dùng chế độ hỗn hợp: trong mỗi nhóm 5 mẫu của một live, chọn 3 mẫu bất định nhất rồi 2 mẫu giả ngẫu nhiên không lặp trong phần còn lại, với seed cố định 363.
Việc chọn thích nghi này chỉ dùng cho thu thập nhãn train, không ước lượng hiệu năng tổng quát.
Lưu danh sách từng vòng ngoài thư mục nhập nhãn; khi có quyết định mới, tạo vòng mới thay vì ghi đè vòng cũ.

### Chẩn đoán bộ chọn sau vòng 3

Chỉ đối chiếu trên các quyết định nhị phân do người duyệt xuất trong năm live train, không dùng nhãn nguồn hoặc phiếu AI.
Lần lượt bỏ một live train ra khỏi bước fit, tạo lại từ vựng và IDF trên bốn live còn lại, không chọn tham số từ kết quả.
Đối chiếu quy tắc cụm từ và TF-IDF logistic với ngưỡng 0,5, báo cáo F1 dương gộp và trung bình theo live.
Đây là chẩn đoán trên mẫu chọn thích nghi và có trợ giúp AI, không phải benchmark, không tạo artifact, không mở cổng huấn luyện chính thức.

## P0.7: snapshot Parquet hỗ trợ phát triển

Dùng PySpark nối khóa `(live_id, segment_idx)` với review và khoảng sản phẩm, highlight gốc theo hai đầu bao gồm.
Giữ `legacy_positive` và `highlight_id` riêng, không coi nhãn cũ là quyết định mới.
Nhãn 1/0 chỉ lấy từ quyết định người duyệt; -2 là chưa chắc, -1 là thiếu quyết định.
Chỉ `text_normalized` hoặc `text_raw` được dùng làm đặc trưng văn bản.
Giữ 5 live train, validation có hỗ trợ AI `live_004` và test `live_003`; bảy fold xoay vòng chỉ là thiết kế, không được bật cho snapshot này.
Không chứng nhận dữ liệu đầy đủ, điểm test hoặc điểm sự kiện.

## M3: thử nghiệm PhoBERT-base-v2

Giữ nguyên 89 dòng train và 211 dòng validation có hỗ trợ AI, không dùng test.
Chạy tuần tự head, last, full, full có trọng số Positive 50/39 với seed 363, tối đa 5 epoch và patience 2.
Chọn epoch theo BCE validation không trọng số, sau đó áp dụng cùng lưới 19 ngưỡng của M0-M2.
So sánh cả F1 tại 0,5, F1 sau chọn ngưỡng và AP với M2, không diễn giải điểm đã chọn như test.

## M4: ngữ cảnh với MiniLM đóng băng và BiGRU

Chốt trước khi chạy: so sánh 16/8 và 64/32 (window/stride), mỗi cấu hình dùng BCE thường và BCE có trọng số 50/39, seed 363, tối đa 10 epoch, patience 2.
Dùng MiniLM M2 đóng băng, BiGRU một tầng hidden 64, dropout 0,2 và AdamW 0,001.
Không vượt ranh giới live hoặc context_run_id; chỉ nhãn 0/1 tính loss, bù số lần xuất hiện trong cửa sổ chồng lấn, trung bình xác suất trước khi tính điểm từng segment.
Chọn epoch theo BCE không trọng số trên 211 segment validation rồi áp dụng lưới ngưỡng M3.
Đo thời gian nhìn trước từ cuối segment đến cuối cửa sổ cuối chứa nó theo đồng hồ video, không phải latency CPU hay thời gian chờ phát hiện kết thúc chuỗi.

## Benchmark CPU phát triển

Dùng M2, M3.3, M3.4 và M4.2, mỗi ứng viên có tiến trình tái tạo trọng số và tiến trình CPU riêng, không mở test.
Yêu cầu khớp 19 điểm validation đã nghiệm thu trước khi đo, sai số tuyệt đối xác suất CPU tối đa 0,0001 và không đổi quyết định tại ngưỡng đã chọn trên 211 đoạn.
Đo cùng tiền tố 16 và 64 đoạn trong chuỗi validation dài nhất, mỗi cỡ khởi động một lần rồi đo 20 lần, phân vị nearest rank.
Bao gồm xử lý văn bản nhưng không bao gồm HTTP, Spark hoặc FFmpeg; không coi đây là benchmark toàn hệ thống.
Trọng số tạm dùng nội bộ, không phát hành hoặc tích hợp trước nghiệm thu.

## Test mù nhiều người duyệt

Giữ nguyên hai export độc lập, kiểm tra từng quyết định và chỉ hợp nhất trong bộ đánh giá test.
Người dùng phân xử hai vị trí giao diện 31 và 43 là Positive trước suy luận; lưu quyết định nguồn `human_adjudicated` ngoài thư mục review.
Không suy diễn độ đồng thuận toàn live từ năm đoạn trùng.
Chỉ đánh giá theo segment trên một live với M4.2 đã khóa, không dùng kết quả để điều chỉnh mô hình hoặc ngưỡng.

## 7B: chẩn đoán độ ổn định theo live

Chỉ xoay 5 live train đã duyệt một phần, không fit trên live_004 và không đọc nhãn test.
M4.2 giữ 4 epoch, seed 363, cửa sổ 16/8, trọng số tính riêng từng lần fit, không early stop theo live chấm.
So sánh ngưỡng 0,45 với ngưỡng chọn từ điểm dự đoán chéo của 4 live bên trong, tính F1 trung bình đều giữa các live rồi phá hòa theo precision trung bình, gần 0,45 và ngưỡng cao hơn.
Đo phân bố xác suất, Brier, AP và độ nhạy khi dịch ngưỡng 0,05; ngưỡng tối ưu trên chính live chấm chỉ là chẩn đoán hậu nghiệm.
Không dùng để chứng nhận tổng quát hóa vì nhãn ít, chọn chủ động, có hỗ trợ AI và mô hình đã được phát triển trên nhóm này.

## 7C.1: đo đồng thuận trước thử nghiệm Silver

Chỉ so sánh ba phiếu, đa số, nhất trí và đa số không nhất trí trên 89 nhãn train nhị phân đã khóa.
Báo cáo tỷ lệ có quyết định, độ chính xác từng lớp và khoảng Wilson 95% mô tả, không xem mẫu chủ động có hỗ trợ AI là kiểm thử độc lập.
Phân biệt thao tác chấp nhận AI với tự chọn nhãn, không mặc định tự chọn là duyệt mù.
Không gán nhãn mới, không đưa Silver vào loss; cần duyệt mù mẫu riêng trước khi xét nghiệm thu Silver.

### Tiếp nhận pilot mù v1

Chỉ nhận một JSON hoàn chỉnh từ Data_reports, ràng buộc hash mẫu đã phát hành, snapshot, 50 khóa và hash phiếu trước duyệt.
Không hợp nhất nhiều bản hoặc chọn theo thời gian; thiếu, trùng, sai trường hoặc thay đổi nguồn đều bị từ chối.
Loại quyết định người dùng Uncertain khỏi mẫu số, AI không quyết định chỉ ảnh hưởng độ phủ; báo cáo từng lớp theo đa số, 3/3 và đúng 2/3.
Không suy danh tính, tính độc lập hay chữ ký xác thực từ cờ blind và hash; không ghi đè hoặc tự động cấp quyền train.

### Đối chứng Gold-only trên pilot

Sau nghiệm thu, giữ riêng 50 quyết định pilot làm chẩn đoán phát triển, không dùng để fit hoặc dò ngưỡng.
Xoay năm live train, mỗi lần fit trên nhãn nhị phân cũ của bốn live khác, chấm 10 đoạn mù trên live giữ lại.
M0, M1 và M2 gồm cả biến thể cân bằng dùng ngưỡng 0,50; M4.2 dùng 0,45 và đúng 4 epoch như 7B.
Báo cáo gộp 50 dòng vì hai live không có Positive; đây không phải test mới.

### 7C.2: phân tích lỗi pilot

Dùng duy nhất 50 khóa của pilot đã xác minh và phiếu đóng băng, lấy quyết định người làm chuẩn.
Tách TP, FP, TN, FN và không quyết định theo live, đếm nhất trí nhị phân và so sánh độ dài, lặp cụm ba từ, trùng từ với ngữ cảnh cùng run.
Đo lặp lời không thay thế đo lỗi ASR bằng bản chép chuẩn; không thay nhãn, fit hoặc chọn ngưỡng.

## 7D: MiniLM M6

Giữ nguyên năm live train, 89 nhãn cũ và 50 dòng pilot phát triển; không dùng live_003, live_004 hoặc phiếu AI.
Mỗi lượt ngoài giữ lại một live, bốn lượt trong chọn ngưỡng riêng từng mô hình bằng macro F1 theo live trên 19 ngưỡng 0,05 đến 0,95, hòa chọn macro precision, gần 0,50 rồi ngưỡng cao hơn.
Báo cáo cả ngưỡng cố định 0,50 và ngưỡng lồng nhau, tách riêng 89 dòng đã duyệt có hỗ trợ AI và 50 dòng pilot mù.
Không coi pilot là test mới; không dùng nhãn hoặc văn bản pilot trong fit kể cả hàng xóm.
M6.1 dùng chênh lệch trung bình cosine với hai nhóm mô tả cố định theo mục 1 tài liệu training, M6.2 kNN k=5, M6.3 logistic cân bằng với đặc trưng prototype, M6.4 thêm hai hàng xóm cùng run.
Không tự động xuất model triển khai.

## 7D.2: M7.1 E5 Small

Chỉ thay encoder M6 bằng intfloat/multilingual-e5-small đóng băng, FP32, 128 token kể cả tiền tố `query: ` cho mọi câu và prototype, trung bình theo attention mask rồi chuẩn hóa L2.
Giữ nguyên 4 đầu dự đoán, thứ tự dữ liệu, ngữ cảnh, 5 fold ngoài và 20 fold trong, chọn ngưỡng và báo cáo như M6.
Đối chiếu chính là đầu context tại 0,50 với M6.4; báo cáo cả bốn đầu, không chọn ngưỡng bằng pilot.
Không huấn luyện encoder, không dùng Silver hay test, không tự cấp phép triển khai.

### M7.2 E5 Base

Giữ giao thức M7.1, chuyển sang intfloat/multilingual-e5-base 768 chiều, đầu chính context ở 0,50.
Lưu điểm ngoài fold và trong fold theo thứ tự nội bộ của mỗi live kèm nhãn nhị phân, không lưu transcript hay định danh người; chỉ dùng cục bộ để tính lại AP và kiểm tra ngưỡng.
Nếu không vượt được MiniLM về F1 ở đầu chính, ưu tiên xem lại dữ liệu thay vì tăng kích thước encoder ngay.

### 7D.3: bổ sung nhãn train mù, vòng 1

Chọn 10 dòng chưa gán nhãn (-1) mỗi live train theo SHA-256 của `365:{live}:{idx}`, không dùng điểm AI.
Loại mọi cửa sổ có khóa pilot tại đoạn giữa hoặc hàng xóm cùng run; không dùng live_003 hoặc live_004.
Đây là lấy mẫu cân bằng theo live sau loại trừ, không phải ước lượng tỷ lệ tự nhiên toàn hệ thống.
Xuất `train-blind-r1-<timestamp>.json` tách pilot; kiểm tra đủ 50 khóa và hash bằng `pilot_validation.validate` trước khi xét nghiệm thu.
Không tự cấp phép huấn luyện hay đổi Uncertain thành Negative.

### 7D.4-6: train-r1-v1, đối chứng nhãn bổ sung

Sau kiểm tra độc lập, cấp phép riêng cho fit phát triển bằng manifest khóa SHA-256 của bản xuất, mẫu và snapshot; không thay trạng thái nguồn hoặc cấp quyền production.
Ghép 50 nhãn mù đã kiểm tra vào bản sao trong RAM của 89 nhãn có hỗ trợ AI; giữ tách provenance và không ghi đè Parquet.
Lặp giao thức M6/M7.1 trên MiniLM và E5 Small, đầu chính context tại 0,50; chỉ đối chiếu trước/sau trên cùng 50 dòng pilot, không chọn ngưỡng từ pilot.
Lưu điểm từng fold để kiểm toán, đặt tên nhóm 139 dòng là mixed, không gọi là nhãn mù độc lập.

### 7D.7: M8 xếp hạng theo cặp

Dùng MiniLM của M6 trên train-r1-v1, 346 cặp dương/âm trong cùng run, không ghép chéo live hay run.
Mỗi live có tổng trọng số bằng nhau, chia đều cho run có cặp rồi chia đều trong run vì 306 cặp thuộc live_007.
Logistic trên hiệu vector, 150 bước, LR 1 và L2 0,01, gốc điểm là trung điểm hai tâm lớp của train.
M8.1 dùng câu giữa, M8.2 thêm trung bình ngữ cảnh; đối chiếu chính M8.2 tại 0,50 với MiniLM R1, cùng giao thức nested, không ép chọn clip.
Điểm sigmoid dùng để xếp hạng, không coi là xác suất đã hiệu chỉnh.

### 7D.8: M9 nguồn nhãn

Giữ MiniLM và E5 Small, đầu context, so sánh chính M9.4 tại 0,50 với R1 trên pilot phát triển.
M9.2 chỉ fit và chuẩn hóa trên 50 dòng mù R1 thuộc các live train từng lượt, M9.4 giảm trọng số assisted còn 0,25 trong từng lớp, M9.5 cân bằng lần lượt lớp, nguồn và live.
Ngưỡng phụ lồng nhau vẫn dùng nhãn hỗn hợp ở fold trong, nên không diễn giải ngưỡng này là chỉ dựa trên nhãn mù.
Không dùng trường nguồn hoặc live làm đặc trưng dự đoán; không dùng pilot để fit.

### 7D.9: đối chứng hai tầng M10

Kiểm tra ngoại tuyến trên điểm ngoài fold đã lưu: lọc bằng M8.1 ở ngưỡng lồng nhau, chấm lại bằng MiniLM M9.5 tại ngưỡng lồng nhau của chính nó.
Giữ thứ tự fold và nhãn R1, kiểm tra hash hai nguồn; không tối ưu thêm theo pilot.
Điểm cuối là điểm M9.5 nếu qua lọc, bằng 0 nếu không qua; báo cáo cả số ứng viên và số bị loại.
Đây là mô phỏng quyết định, không phải phép đo tăng tốc hoặc tích hợp HTTP.

### 8-11: tích hợp thử khi tạm dừng giai đoạn 7

Fit M9.5 MiniLM trên train-r1-v1, xuất ONNX có SentencePiece và encoder nhúng, không gắn nhãn production hay đổi mặc định mock.
Đối chiếu điểm CPU với Python trên văn bản tổng hợp, kiểm thử HTTP và benchmark đường gọi thật; ghi rõ giới hạn nếu thiếu Docker.
Giữ nguyên snapshot, pilot, báo cáo, mã tái lập, trọng số và trạng thái test đã mở để quay lại giai đoạn 7.

## Quy tắc so sánh

Chọn cấu hình, decoder và threshold bằng validation nội bộ, không bằng test.
Ưu tiên Event F1@0.5 trung bình theo live, đối chiếu F1 dương, AP, độ phân tán và P95 CPU với M0 và M1.
Báo cáo dự đoán ngoài tập train từng fold, không tuyên bố cải thiện nếu chưa có bằng chứng.
Kiểm thử tương đương trước và sau export, kể cả cửa sổ cuối và thứ tự segment.
