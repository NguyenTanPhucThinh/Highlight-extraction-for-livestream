# Execution Checklist: Huấn luyện offline

[Đặc tả](spec.md) | [Điều kiện nghiệm thu chi tiết](../../../training/DATA_PREPARATION_AND_MACHINE_LEARNING_TRAINING.md#12-lộ-trình-và-điều-kiện-nghiệm-thu)

Worker triển khai và tự kiểm thử, Tester kiểm tra độc lập trước khi chuyển giai đoạn.
Nếu không đạt, sửa và chạy lại cả hai bộ kiểm thử liên quan.

- [x] 1a. Worker và Tester xác nhận kiểm kê, chặn dữ liệu lỗi, Hybrid chỉ để review và tài liệu có phiên bản.
  Kiểm thử: `python training/tests/check_release.py --review-only` đối chiếu 1.454 dòng, 86 khoảng highlight, 169 Positive, 1.285 Unlabeled và 84 mốc cách ly.
- [x] 1b.1. Bản nguồn Text-only v1 cho review đạt kiểm thử Worker và Tester (`python training/tests/check_text_release.py`): 1.370 dòng hợp lệ về thời lượng, 84 cách ly, 112 nhóm ngữ cảnh.
- [x] 1b.2. Đối chiếu ASR v4 hai trục trên 4 cửa sổ đầy đủ (235 giây mỗi trục), bảo toàn 265 dòng hợp lệ và 11 khoảng nhãn, cách ly 65 dòng lỗi của `live_001`.
  Không có mốc nào đủ bằng chứng khôi phục; không coi việc nghiệm thu bằng chứng là xác nhận đồng bộ.
- [ ] 1b.3. Nghiệm thu bản đầy đủ sau khi xác minh 84 mốc lỗi ở 14 cụm.
  Cần nguồn thời gian đáng tin cậy cho `live_001` (65), `live_005` (1) và `live_006` (18).
  Không dùng preview làm bản phát hành.
- [x] 2a. Công cụ review ngoại tuyến cho bản nguồn giới hạn: Worker kiểm thử Python, Tester kiểm thử Chromium cả 7 trang (`training/tests/check_review.py`), không tạo quyết định thật.
- [x] 2b.1. Brain, Worker và Tester đề xuất độc lập 1.370 dòng mỗi model, 542 dòng ưu tiên; kiểm thử Chromium cả 7 trang xác nhận nhanh (`python -m training.tests.check_quick_review` với Playwright).
- [ ] 2b.2. Review thủ công, xác nhận hai lớp và vùng đánh giá, đối chiếu ASR với bản chép tay.
- [x] 2c.1. Worker và Tester nghiệm thu bộ chọn mẫu vòng 1: 6 Positive, 10 Negative, 25/1.060 ứng viên, kiểm tra tách live và Chromium trên 5 trang.
- [x] 2c.2. Worker và Tester kiểm tra vòng 1 đủ 25/25 quyết định (9 Positive, 16 Negative), cả 6 bản xuất có 42 quyết định hợp lệ.
- [x] 2c.3. Cập nhật bộ chọn với 15 Positive và 26 Negative, loại 1 Uncertain; kiểm thử Chromium 25/25 mẫu vòng 2 từ 1.035 ứng viên train.
- [x] 2c.4. Thu nhận 5 bản xuất vòng 2, kiểm tra 25/25 (14 Positive, 11 Negative), giữ nguyên test live_003 và validation live_004.
  Đã sao lưu và sửa duy nhất bí danh cấp tệp live_002 theo xác nhận của người duyệt; `python -m training.tests.check_round_intake 2` xác nhận 67 quyết định từ 11 bản xuất.
- [x] 2c.5. Chọn hỗn hợp vòng 3 từ 1.010 ứng viên: 15 bất định và 10 giả ngẫu nhiên, seed 363, 5 mẫu/live train; `python -m training.tests.check_mixed_round data/Data_reports/round-3.json`.
- [x] 2c.6. Kiểm tra đủ 25 quyết định mới bằng `python -m training.tests.check_round_intake 3`: 92 quyết định, 39 Positive, 50 Negative và 3 Uncertain, 5 live train có cả hai lớp.
- [x] 2c.7. Chẩn đoán M0/M1 trên 89 nhãn nhị phân nhóm train; Tester tái lập báo cáo vòng 3, không sử dụng validation/test hoặc xuất artifact.
- [x] 2c.8a. Kiểm tra nguồn gốc duyệt mù bằng `python -m training.src.data.blind_validation` và bản xuất Chromium tạm thời.
- [x] 2c.8b. Chẩn đoán M2 đóng băng trên cùng 89 dòng train với M1, không sử dụng nhãn validation/test, không xuất artifact.
- [x] 2c.8c. Phương án A do chủ dữ liệu xác nhận: 211 quyết định live_004 có hỗ trợ AI, 50 Positive và 161 Negative, không chứng nhận duyệt mù.
- [x] 2c.9. Kiểm tra provenance và so sánh M0/M1/M2 trên validation có hỗ trợ AI, không dùng live_003. Tester tái lập 95/95 điểm; M2 F1 dương 0,5116 tại 0,5.
- [x] 3a. Worker và Tester nghiệm thu `Data_parquet/assisted-v1`: 1.370 dòng, hash 89 train và 211 validation khớp M0-M2; 7 fold thiết kế chưa kích hoạt.
- [ ] 3b. Chỉ kích hoạt đánh giá bảy fold khi có dữ liệu nhãn độc lập phù hợp; giữ live_003 ngoài phát triển.
- [x] 4a. CUDA AdamW với RoBERTa nhỏ và đối chiếu Parquet M3 từng dòng với M0-M2 (89 train, 211 validation).
- [x] 4b. Worker kiểm thử vòng huấn luyện M3; Tester tái lập chính xác ba báo cáo CUDA `m3-smoke-{head,last,full}.json` trên 89 train và 211 validation với RoBERTa nhỏ khởi tạo ngẫu nhiên.
- [x] 4b.1. Worker xác minh checkpoint và logic huấn luyện PhoBERT, Tester tái lập cả 76 điểm và lịch sử loss trên validation có hỗ trợ AI.
  Full balanced đạt F1 0,5610 tại 0,65; full đạt AP 0,6018; chưa có artifact triển khai.
- [ ] 4c. Báo cáo chính thức theo live sau khi đủ điều kiện đánh giá độc lập.
- [x] 5a. Thử M4 MiniLM + BiGRU với 16/8 và 64/32, BCE thường và có trọng số; Worker xác minh 76 điểm, F1 tốt nhất 0,5577 so với M3.4 0,5610.
- [x] 5b. Tester tái lập chính xác toàn bộ báo cáo M4 trên CUDA, bao gồm lịch sử huấn luyện và 76 điểm trên lưới ngưỡng.
- [x] 5c. Worker và Tester xác nhận benchmark CPU tổng hợp: 4 ứng viên, 160 lượt đo, 844 xác suất không đổi quyết định.
- [x] 5d. Khóa M4.2 để đánh giá mù trước khi có nhãn test, chưa phê duyệt triển khai.
- [x] 5e. Thu nhận 82 quyết định mù live_003 gồm 2 phân xử của người dùng; Worker và Tester đối chiếu hash nhãn và kiểm tra cấu hình khóa.
- [x] 5f. M4.2 tại 0,45: TP 1, FP 2, TN 51, FN 28, F1 0,0625, AP 0,4913. Không đạt điều kiện triển khai.
- [x] 5g. Giai đoạn 7B: Worker kiểm tra 5 fold ngoài và 20 fold trong, Tester tái lập CUDA; F1 macro 0,6059 và tỷ lệ dự đoán dương 77/89 tại 0,45.
- [x] 5h.1. Khảo sát 7C.1 với Worker và Tester, xem [bản kiểm tra nguồn ngoài](external-data-audit.md).
- [ ] 5h.2. Nghiệm thu quyền, transcript định thời và nhãn tương thích trước khi dùng nguồn ngoài.
- [x] 5h.3. `python -m training.src.data.silver_audit` trên 89 nhãn train, xem `data/Data_reports/silver-audit-v2.json`: 66 chấp nhận AI, 23 tự chọn, không phải kiểm định độc lập.
- [x] 5h.4. Duyệt mù `data/Data_reports/pilot-blind-v1.html` tạo bởi `python -m training.src.data.silver_blind` với PyArrow 26.0.1; 10 mẫu chưa gán nhãn mỗi live train, seed 364, xuất JSON ngoài Data_label_review.
- [x] 5h.5a. Tiếp nhận thử bằng dữ liệu tổng hợp, kiểm tra hash và 50 khóa, thống kê theo lớp và độ phủ, không cấp quyền train.
- [x] 5h.5b. Khi có duy nhất một `data/Data_reports/pilot-blind-<timestamp>.json` đầy đủ, chạy `uv run --no-project --python 3.12 --with pyarrow==26.0.1 python -m training.src.data.pilot_intake` và đối chiếu độc lập trước khi xét Silver.
  `waiting_for_review` là chưa có file, `validated_only` chỉ xác nhận cấu trúc và ràng buộc dữ liệu, `rejected` dừng với mã lỗi 1.
- [x] 5h.5c. `silver-pilot-result-v1.json`: 8 Positive, 42 Negative; 3/3 chỉ đúng 4/8 đề xuất Positive và 23/25 Negative, không cấp phép fit Silver.
- [x] 5h.5d. Đối chứng 5 lượt Gold-only không fit pilot; `pilot-gold-v1.json` có F1 cao nhất trong sáu cấu hình là 0,1333, chưa đạt mục tiêu.
- [x] 5h.5e. Tester tái lập nguyên bảng điểm CPU; phân tích 7C.2 bằng `python -m training.src.data.pilot_errors` trong môi trường PyArrow 26.0.1, xem `data/Data_reports/pilot-errors-v1.json`.
  AI sai 8/41 quyết định, 5 lỗi ở live_005 và 6 lỗi nhất trí tuyệt đối; không diễn giải lặp từ thành WER.
- [x] 5h.5f. M6.1-M6.4 đã chạy 5 fold ngoài, 20 fold trong; Worker đối chiếu 16 ma trận và Tester tái lập JSON. F1 pilot cao nhất 0,30, không xuất triển khai.
- [x] 5h.5g. M7.1 E5 Small: 6 hash, MIT, 4 đầu đánh giá qua cùng giao thức M6, Tester tái lập CUDA. F1 context 0,2727 và AP 0,2797 trên pilot, không xuất triển khai.
- [x] 5h.5h. E5 Base: Worker tính lại 20/20 ngưỡng và 8/8 AP từ điểm từng fold, F1 context 0,10 trên pilot. Không triển khai.
- [x] 5h.5i. Tester tái lập M7.2 CUDA gồm toàn bộ điểm audit. Tạo `data/Data_reports/train-blind-r1.html` để bổ sung 50 dòng train, không tự đưa vào fit.
- [x] 5h.5j. JSON vòng train mù 1 khớp 50 khóa chưa gán, 6 Positive và 44 Negative, không trùng pilot. Chỉ cho phép ghép trong RAM để fit phát triển, bản nguồn vẫn training_eligible=false.
- [x] 5h.5j.1. Kiểm tra manifest train-r1-v1 và tính bất biến của đầu vào bằng `RUN_R1_REAL=1` với `training.tests.test_r1_independent`.
- [x] 5h.5k. Đánh giá MiniLM và E5 Small với 139 nhãn hỗn hợp, giữ riêng pilot và báo cáo điểm từng fold tại `r1-development-v1.json`. Tester tái lập toàn bộ điểm, F1 context lần lượt 21,05% và 23,08%, không triển khai.
- [x] 5h.5l. M8 xếp hạng theo cặp: 346 cặp, Tester tái lập `m8-development-v1.json`. Đầu chính M8.2 không vượt MiniLM R1, không xuất model.
- [x] 5h.5m. M9 nguồn nhãn: `m9-development-v1.json`, M9.4 không vượt R1; M9.5 MiniLM ngưỡng lồng nhau đạt F1 32,43%, chưa triển khai.
- [x] 5h.5n. Đối chứng hai tầng M8.1 và M9.5, `python -m training.src.data.m10`: TP 5, FP 18, TN 24, FN 3. Không đủ điều kiện xuất.
- [ ] 5h.5o. Thu thập live mới có quyền sử dụng, tách phần phát triển và phần test mù trước khi mở nhãn.
- [ ] 5h. Bổ sung nhãn train đại diện, cần tập test mới chưa mở, không tối ưu lại trên live_003.
- [ ] 6. M5 nếu đủ audio đồng bộ; ghi lý do nếu không đủ điều kiện.
- [ ] 7. Kiểm định chất lượng trên live mới và phê duyệt production.
- [x] 8. Xuất M9.5 R1 thử nghiệm và đối chiếu CPU độc lập, xem [runbook](../../runbooks/m95-development.md).
- [x] 9. Tích hợp ONNX vào model-service, giữ mặc định mock.
- [x] 10a. Đo đường transcript tổng hợp đến clip qua HTTP thật và FFmpeg.
- [ ] 10b. Chạy Docker với video thật và ma trận benchmark SE363.
- [x] 11. Dùng chung chuẩn hóa M6/M9/export, kiểm tra lại báo cáo M9 và hash ONNX, ghi điểm tiếp tục giai đoạn 7.
