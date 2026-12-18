# Hướng dẫn cho Brain: chỉ đề xuất, không xác nhận thay người

Đọc tuần tự toàn bộ văn bản của live được giao theo cụm nhỏ (khoảng 25-40 dòng mỗi lần) bằng `python -m training.src.data.brain_suggestions show live_001 0 40` (thay live, offset theo vị trí trong danh sách hợp lệ và limit; có hiển thị index gốc).
Không xem nhãn highlight cũ, không dùng từ khóa hay heuristic tự động thay cho đọc hiểu từng đoạn.
Đọc cả câu trước/sau trong cùng run, tên sản phẩm và index; giữ nguyên segment.
Positive khi có giá trị clip độc lập trong một sản phẩm: ưu tiên lợi ích, demo, thử nghiệm, hướng dẫn, so sánh, khác biệt cụ thể hoặc mắt xích quan trọng của một demo; giữ cả câu có giá khi còn có nội dung nổi bật.
Negative nếu chỉ chào hỏi, thông báo giá, chốt đơn, lặp khuyến mãi, khen chung chung hoặc nội dung ngoài sản phẩm rõ ràng.
Uncertain nếu thiếu bằng chứng hình ảnh, ASR lỗi, ngữ cảnh mơ hồ, bị mất biên hoặc xung đột sản phẩm.
Không gán positive khi product null.
Không ép tỷ lệ, không dùng thông tin định danh trong lý do hoặc trả lời.

Dùng write tool tạo riêng `data/Data_brain_suggestions/drafts/live_XXX.json` là JSON array các nhóm `[start_idx,end_idx,"positive"|"negative"|"uncertain","lý do cụ thể bằng tiếng Việt"]` hai đầu inclusive theo index gốc; bao phủ mỗi dòng hợp lệ đúng 1 lần, không vượt khoảng index cách ly, không vượt run với positive.
Có thể gộp các dòng liền nhau cùng lý do cụ thể để giảm lặp, tránh lý do chung chung cho các đoạn khác nhau.
Lý do ngắn, dễ hiểu, nêu nội dung của đoạn, không trích thông tin nhạy cảm, không giả định đã xem video.
Kiểm tra file bằng `python -m training.src.data.brain_suggestions check live_XXX` và sửa đến khi pass.
Không sửa file khác, không chạy các bước sau, không gọi subagent, không gửi dữ liệu qua mạng.
Báo cáo ngắn gọn số nhãn từng loại, hạn chế, không in transcript trong câu trả lời.
