# BÁO CÁO NGHIÊN CỨU DỮ LIỆU LIVESTREAM BÁN HÀNG PHỤC VỤ TRÍCH XUẤT CLIP HIGHLIGHT

* **Mục tiêu:** Đánh giá tính khả thi và phương thức thu thập 4 loại dữ liệu livestream bán hàng cốt lõi (Video, Thời điểm ghim sản phẩm, Danh sách sản phẩm, Nội dung & timestamp của chat) trên hai nền tảng **Shopee Live** và **TikTok Live**.
* **Ngữ cảnh & Đối tượng:** Phục vụ hệ thống trích xuất highlight của chính **Chủ shop / Chủ phòng live** (sử dụng tài khoản chính chủ, công cụ quản lý chính thức và dữ liệu nội bộ của shop).
* **Quy trình xử lý:** Hậu kỳ sau phiên live (Post-live processing), với giả định chủ shop luôn chủ động lưu lại video livestream khi phát sóng.

---

## 1. Bảng tổng hợp kết quả nghiên cứu (Ma trận tính khả thi)

| Loại dữ liệu                                  | Shopee Live (Chủ shop - Hậu kỳ)                                              | TikTok Live (Chủ shop - Hậu kỳ)                                           | Mức độ khả thi cho bài toán Highlight       |
| :-------------------------------------------- | :--------------------------------------------------------------------------- | :------------------------------------------------------------------------ | :------------------------------------------ |
| **1. Video livestream**                       | **Khả thi 100%**<br>*(Tự record OBS/Streamlabs lúc phát)*                    | **Khả thi 100%**<br>*(Tải replay TikTok Studio hoặc tự record)*           | **Sẵn sàng** (Đầu vào cốt lõi)              |
| **2. Danh sách sản phẩm**                     | **Khả thi 100%**<br>*(Seller Centre / Open Platform API)*                    | **Khả thi 100%**<br>*(LIVE Dashboard / Shop Open API)*                    | **Sẵn sàng** (Metadata sản phẩm)            |
| **3. Thời điểm ghim sản phẩm (Pin Timeline)** | **Không khả thi hậu kỳ**<br>*(Shopee không lưu log/export mốc ghim)*         | **Khả thi một phần**<br>*(Marker Pin trên biểu đồ LIVE Dashboard)*        | **Điểm nghẽn lớn** (Cần can thiệp lúc live) |
| **4. Nội dung & Timestamp Chat**              | **Không khả thi hậu kỳ**<br>*(Không có API/tính năng tải lại chat sau live)* | **Khả thi một phần**<br>*(Xem lại tại View console; không có raw export)* | **Điểm nghẽn lớn** (Cần lưu log lúc live)   |

---

## 2. Chi tiết kết quả thu thập từng loại dữ liệu

### 2.1. Video livestream

| Tiêu chí                   | Shopee Live                                                                                                                                                                                                                                                                                                                                                                                               | TikTok Live                                                                                                                                                                                                                                                                         |
| :------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Trạng thái**             | **Khả thi** (Chủ động record)                                                                                                                                                                                                                                                                                                                                                                             | **Khả thi** (Tải trực tiếp hoặc record)                                                                                                                                                                                                                                             |
| **Cách lấy chính thức**    | • **Phương án tối ưu:** Chủ shop tự bật tính năng ghi hình trực tiếp (Local Recording) trên phần mềm phát sóng (OBS Studio / Streamlabs) khi livestream bằng **RTMP URL + Stream Key** được cấp tại *Seller Centre > Marketing Centre > Shopee Live*.<br>• *Xem lại trên app:* Có mục *Manage replays* trong ứng dụng Shopee (hiển thị tối đa ~60 ngày), nhưng không có nút download file MP4 chính thức. | • **Phương án 1 (Tải hậu kỳ):** Truy cập *TikTok Studio > LIVE > LIVE recordings / LIVE Center* để xem, cắt clip hoặc bấm **Download** trực tiếp file video replay.<br>• **Phương án 2 (Record):** Tự ghi hình cục bộ qua TikTok LIVE Studio hoặc OBS Virtual Camera lúc phát sóng. |
| **Dữ liệu KHÔNG lấy được** | Shopee không cung cấp API chính thức để tải tự động video replay sau khi phiên live kết thúc.                                                                                                                                                                                                                                                                                                             | TikTok tự động xóa video replay sau **~30 ngày** (nếu không tải về máy trong thời hạn này thì sẽ mất hoàn toàn).                                                                                                                                                                    |

---

### 2.2. Danh sách sản phẩm trong phiên live (Product List)

| Tiêu chí | Shopee Live | TikTok Live |
| :--- | :--- | :--- |
| **Trạng thái** | **Khả thi 100%** | **Khả thi 100%** |
| **Cách lấy chính thức** | • **Giao diện:** Xem giỏ hàng (orange bag) đã gắn vào phiên live trong Seller Centre (danh sách hỗ trợ tối đa 200 sản phẩm).<br>• **API chính thức:** Dùng *Shopee Open Platform - Product API* của shop (xác thực OAuth, Partner ID/Key) để truy xuất toàn bộ thông tin: Tên sản phẩm, Product ID, SKU, giá bán, link ảnh, mô tả. | • **Giao diện:** Xem báo cáo danh mục sản phẩm tại *TikTok Shop Seller Center > LIVE Dashboard* (phần *Product Detail* thống kê theo từng SKU gắn với live).<br>• **API chính thức:** Dùng *TikTok Shop Open API (Partner API)* với các endpoint analytics và product để lấy thông tin chi tiết sản phẩm. |
| **Dữ liệu KHÔNG lấy được** | Lịch sử biến động giá/tồn kho chi tiết theo từng phút cụ thể trong quá khứ nếu trong lúc live có điều chỉnh tức thời mà không ghi log. | Không có hạn chế đáng kể đối với danh mục hàng hóa của chính shop. |

---

### 2.3. Thời điểm sản phẩm được ghim lên live (Pin Timeline & Timestamp)

*Đây là dữ liệu then chốt để xác định đoạn video nào đang giới thiệu sản phẩm nào.*

| Tiêu chí                   | Shopee Live                                                                                                                                                                                                                                                                                                                                                                                                                          | TikTok Live                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| :------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Trạng thái**             | **KHÔNG LẤY ĐƯỢC HẬU KỲ**                                                                                                                                                                                                                                                                                                                                                                                                            | **KHẢ THI MỘT PHẦN (Dạng biểu đồ / Marker)**                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **Cách lấy**               | • Trên Shopee Live, host chỉ được ghim 1 sản phẩm nổi bật (featured) tại một thời điểm.<br>• **Thực tế:** Shopee Seller Centre **hoàn toàn không có báo cáo, bản xuất dữ liệu (export), hay API nào ghi lại mốc thời gian (timestamp) từng lần ghim sản phẩm sau khi live kết thúc**.<br>• **Cách xử lý duy nhất:** Chủ shop bắt buộc phải tự ghi nhận mốc thời gian (log timestamp) lúc bấm ghim sản phẩm ngay trong khi phát live. | • **Kênh chính thức:** Truy cập *Seller Center > LIVE Dashboard > Performance trends*.<br>• Nền tảng cung cấp các **marker màu đánh dấu các sự kiện chính (Key Events)** trực tiếp trên trục thời gian, bao gồm **thời điểm ghim sản phẩm (Product Pins)**.<br>• Chủ shop có thể chọn khoảng thời gian và **Download bảng dữ liệu xu hướng** sau phiên live.<br>• Replay trên Dashboard được liên kết trực tiếp với timeline (nhấp vào điểm ghim trên biểu đồ sẽ nhảy tới đúng thời điểm phát trên video). |
| **Dữ liệu KHÔNG lấy được** | Mọi mốc thời gian ghim sản phẩm của phiên live đã kết thúc đều **bị mất vĩnh viễn** nếu không chủ động log trước.                                                                                                                                                                                                                                                                                                                    | Không có API cung cấp file log thô (raw log) chứa danh sách mốc ghim chính xác từng mili-giây dạng JSON/CSV chuẩn để hệ thống nạp tự động.                                                                                                                                                                                                                                                                                                                                                                 |

---

### 2.4. Nội dung và Timestamp của Chat trong phiên live

*Dữ liệu phản hồi, bình luận và thắc mắc của người xem dùng để bắt đỉnh tương tác (engagement spike).*

| Tiêu chí | Shopee Live | TikTok Live |
| :--- | :--- | :--- |
| **Trạng thái** | **KHÔNG LẤY ĐƯỢC HẬU KỲ** | **KHẢ THI MỘT PHẦN (Xem lại trên console)** |
| **Cách lấy** | • Shopee **hoàn toàn không hỗ trợ tải lại hay tra cứu lịch sử chat sau khi phiên live kết thúc**.<br>• *Lưu ý về API lúc đang live:* Shopee Open Platform có API *Livestream Management* (`v2.livestream.get_latest_comment_list`), nhưng đây là API polling comment mới nhất phục vụ thời gian thực (realtime) lúc đang live (ví dụ đẩy chữ lên màn hình OBS), không phải API export lịch sử chat sau live. | • **Kênh chính thức:** Truy cập *TikTok Seller Center > LIVE Manager > Past events > View console*.<br>• Tài liệu chính thức ghi nhận giao diện này cho phép xem lại phiên live kèm theo **Session comments** (các bình luận phát sinh trong live). |
| **Dữ liệu KHÔNG lấy được** | Toàn bộ nội dung chat và timestamp chat sau khi phiên live đóng lại. | • File video replay tải từ *TikTok Studio / LIVE Center* **không nhúng kèm phụ đề chat**.<br>• Nền tảng **không có API export file log chat thô (kèm timestamp chính xác)** sau phiên live để đưa thẳng vào mô hình phân tích highlight. |

---

## 3. Kết luận & Đề xuất kiến trúc cho hệ thống Highlight

### 3.1. Kết luận thực tế
1. **Dữ liệu khả thi 100% cho hậu kỳ:**
   - **Video livestream:** Hoàn toàn chủ động do chủ shop tự lưu cục bộ bằng OBS/phần mềm phát (áp dụng cho cả 2 sàn), hoặc tải file replay từ TikTok Studio trong vòng 30 ngày.
   - **Danh mục sản phẩm:** Lấy đầy đủ qua giao diện quản lý hoặc Open Platform API chính thức của shop.
2. **Khoảng trống dữ liệu lớn nhất (Data Gap):**
   - **Shopee Live:** Là hệ thống đóng đối với dữ liệu hậu kỳ. Shopee **không xuất file log chat** và **không xuất timeline ghim sản phẩm** sau live. Mọi nỗ lực lấy dữ liệu này sau khi live đã tắt đều không khả thi qua các kênh chính thức.
   - **TikTok Live:** Hỗ trợ tốt hơn về mặt trực quan (có marker ghim sản phẩm trên biểu đồ xu hướng và mục xem lại bình luận trong View console), nhưng thiếu cơ chế xuất file log thô tự động qua API.

### 3.2. Khuyến nghị triển khai kỹ thuật cho chủ shop
Để hệ thống trích xuất clip highlight hoạt động hiệu quả và có đủ dữ liệu đồng bộ:
* **Không phụ thuộc hoàn toàn vào luồng tải hậu kỳ từ sàn:** Vì sau khi live kết thúc, cửa sổ trích xuất dữ liệu chat và mốc ghim bị đóng lại (đặc biệt là Shopee).
* **Bổ sung module tự động ghi log song song lúc phát live (Stream-side Logging):**
  - Khi chủ shop bấm ghim sản phẩm hoặc khi người xem bình luận, công cụ phát của shop (hoặc plugin tích hợp với OBS/Shopee Open API `v2.livestream.get_latest_comment_list` / TikTok Webcast) nên tự lưu một file log nội bộ gồm 3 trường: `[Thời gian thực] - [Mã sản phẩm ghim / Nội dung chat] - [Timestamp tương ứng trên video record]`.
  - Sau khi kết thúc phiên live, hệ thống chỉ cần ghép file video đã record cùng file log nội bộ này để tiến hành cắt các đoạn clip highlight chính xác theo từng sản phẩm mà không bị phụ thuộc vào hạn chế xuất dữ liệu của các sàn thương mại điện tử.
