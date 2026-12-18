# 7C.1: Kiểm tra dữ liệu ngoài

Phạm vi: chỉ đọc dữ liệu train công khai, không đọc tập test nội bộ, không tạo nhãn, không đưa nguồn ngoài vào fit.
Điều kiện dùng trực tiếp: dữ liệu tải được, quyền phù hợp với mục đích, lời nói có mốc thời gian, chính sách nhãn tương thích với highlight bán hàng và phân biệt được Negative với Unlabeled.
Không suy quyền sử dụng video từ giấy phép mã nguồn hoặc annotation.

## QVHighlights

[Nguồn và mô tả](https://github.com/jayleicn/moment_detr/tree/main/data) và [giấy phép annotation](https://github.com/jayleicn/moment_detr/blob/main/data/LICENSE).
Đã đọc hai file JSONL train dạng byte qua HTTP 200 và tính SHA-256 trước khi parse từng dòng:

| File | Dòng | vid duy nhất | SHA-256 |
| --- | ---: | ---: | --- |
| subs_train.jsonl | 235878 | 5406 | 33086f20181724a477d7da5b2a063e7935d04d886548917b8ba9912f5a0c7dc5 |
| highlight_train_release.jsonl | 7218 | 7100 | fd28404187468f57cf99242be2963127dc9b4aef26c7de3cb9469569801f2625 |

`query` của file phụ đề là ASR, còn `query` của file annotation là yêu cầu tìm nội dung.
Không ghép theo `qid` hay coi câu truy vấn của người gán nhãn là đầu vào runtime.
Giao theo `vid` là 5406, không nhất thiết là 5406 video nguồn độc lập.
Kiểm tra `query.strip()`, `relevant_windows` không rỗng và mọi cặp `0 <= start < end <= duration`.
Có 4300 dòng ASR sai điều kiện thời gian, không sửa hay cắt ngầm.
Còn 231578 dòng khớp chính xác cả `vid` và `duration` với annotation, thuộc 5398 vid.
Đây là số dòng ASR hợp lệ về cấu trúc, không phải số nhãn highlight.
`saliency_scores` đánh giá clip theo truy vấn, ngoài cửa sổ liên quan không đồng nghĩa Negative cho highlight bán hàng.
Không đạt huấn luyện trực tiếp; chỉ cân nhắc tác vụ phụ nghiên cứu phi thương mại sau khi kiểm tra phạm vi CC BY-NC-SA 4.0 và quyền với phụ đề.

## QB-Highlights

[README](https://github.com/gclonghorn/QB-Highlights), [LICENSE](https://github.com/gclonghorn/QB-Highlights/blob/main/LICENSE), [DATASHEET](https://github.com/gclonghorn/QB-Highlights/blob/main/DATASHEET.md), [Tianchi](https://tianchi.aliyun.com/dataset/233587).
Đọc byte 0-131071 qua `media.githubusercontent.com/media/gclonghorn/QB-Highlights/main/dataset/trainset/` trả HTTP 206 cho cả hai file LFS; chỉ kiểm tra mẫu, không khẳng định tải đủ.
Dòng đầu `grpo_49k.jsonl` có `messages, videos, video_duration, solution`; `sft_cot_17k.jsonl` có `videos, messages`.
Không thấy trường transcript căn thời gian trong mẫu; phần giải thích mô hình không phải lời nói của người bán.
Nhãn train do mô hình hỗ trợ, tập trung vào chất lượng hình ảnh theo truy vấn; không dùng nhãn test để train.
Annotation ODC-BY, video có DUA riêng cấm thương mại, tái phân phối và nhận dạng sinh trắc học.
README và datasheet mô tả khác nhau về trạng thái phát hành video; chưa xác minh quyền truy cập thực tế.
Không đạt huấn luyện trực tiếp.

## Repurpose-10K

[Repository](https://github.com/yongliang-wu/Repurpose) mô tả các khoảng được người sáng tạo tinh chỉnh sau bước đề xuất tự động.
[train.json](https://raw.githubusercontent.com/yongliang-wu/Repurpose/main/data/train.json) SHA-256 `48a0f65f712b6250c2d0a328e7987fa3e3a015c9ef5004d6b6aa771ce8aa6876` có 8968 bản ghi, 7065 youtube_id, 96996 phần tử segments.
Toàn bộ trường quan sát: youtube_id, timeRange, segments, timeRangeOffset, segmentsOffset, coverage.
Không có transcript; không suy quyền dùng phụ đề từ MIT của phần mềm.
Chỉ xét lại nếu có phụ đề định thời được cấp phép, giải thích coverage và quyền dùng để huấn luyện.

## Khảo sát bổ sung phương án C

- [TVSum](https://github.com/yalesong/tvsum): 20 người chấm thang 1-5 theo đoạn 2 giây, không thấy transcript định thời hay giấy phép annotation rõ ràng; Worker kiểm tra README.
- [YouTube-8M Segments](https://research.google.com/youtube8m/): đoạn 5 giây có nhãn nội dung, không xác nhận được quyền video và transcript hay nhãn highlight bán hàng; Tester kiểm tra.
- [MR.HiSum](https://github.com/MRHiSum/MR.HiSum): mô tả metadata và nhãn xem lại cho 31892 video; lượt xem lại không phải nhãn highlight bán hàng, chưa xác nhận quyền và phụ đề định thời.

## Bổ sung khi xây dựng bộ tiếp nhận pilot

- [VidChapters-7M](https://antoyang.github.io/vidchapters.html) công bố ASR và phân đoạn chương; chương video không phải highlight bán hàng, chưa xác nhận quyền huấn luyện từ điều khoản phổ biến học thuật phi thương mại.
  Yêu cầu HEAD tới ASR trên máy phát triển không xác thực được chuỗi chứng chỉ TLS, không bỏ qua xác thực, không tải hay chạy pickle từ nguồn ngoài.
- SumMe: Tester ghi nhận 25 video với tóm tắt từ người xem, chưa xác nhận transcript định thời và quyền dùng transcript; chưa đủ điều kiện.

## Nghiệm thu

Worker đối chiếu nguồn Repurpose, Rhapsody (nhãn xem lại), VCSum (nhãn cấp từ), PodSumm (chưa có bản phát hành cấu trúc).
Tester đối chiếu độc lập số dòng, giao vid và 4300 lỗi thời gian của QVHighlights, rà soát quyền truy cập QB-Highlights.
Không có nguồn nào đạt toàn bộ điều kiện; chưa chuẩn hóa hoặc huấn luyện.
