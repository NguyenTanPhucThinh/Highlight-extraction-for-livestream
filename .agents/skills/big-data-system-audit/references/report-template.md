# Big Data System Audit Report Template

Copy and populate this structure when generating the evaluation artifact in Step 5 of `big-data-system-audit`.
Use plain hyphens `-` (never em dash `U+2014`), clickable `file://` links, and one full sentence per physical line in prose paragraphs.

```markdown
# Đánh Giá Kiến Trúc Big Data - <Tên Hệ Thống> (<Phiên Bản>)

> **Phạm vi đánh giá:** <Docs v2.0 / Codebase path>
> **Trọng số phân tích:** 70% Kỹ thuật Hệ thống Big Data - 30% Giao điểm AI-Data
> **Mốc quy mô đối chiếu:** Mốc 1 (<VPS/SE363>) và Mốc 2 (<Production Stress-test>), kèm profile scale-down (<Local budget>)
> **Tài liệu nguồn chính:** <clickable file:// links>

---

## Tóm Tắt Điều Hành (Executive Summary)

<Verdict tổng thể, số lượng P0/P1/P2, kết luận Root-Cause-First (có cần thêm hạ tầng mới không), trạng thái ở từng mốc quy mô, và ghi chú chưa sửa docs/code chờ duyệt.>

---

## Phần 1: Khung Tiêu Chí Đánh Giá Hệ Thống Xử Lý Big Data

### 1.1. Ánh xạ 5Vs
| Chiều (V) | Biểu hiện thực tế (có số liệu) | Rủi ro Big Data tương ứng |
| :--- | :--- | :--- |

### 1.2. Tám trụ cột Streaming Engineering
| # | Trụ cột | Ngưỡng Mốc 1 | Ngưỡng Mốc 2 |
| :-: | :--- | :--- | :--- |

---

## Phần 2: Ma Trận Chấm Điểm Tổng Quan (Scorecard)

| Trụ cột | P1 (Mốc 1) | P1 (Mốc 2) | P2 (Mốc 1) | P2 (Mốc 2) | P3 (Mốc 1) | P3 (Mốc 2) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |

*Đánh giá scale-down local:* <Score / 5 + RAM estimate>.

---

## Phần 3..N: Đánh Giá Chuyên Sâu Từng Pipeline

### X.1. Điểm mạnh đã thiết kế đúng
- <Cite exact mechanism and file link>

### X.2. Điểm gãy và rủi ro ẩn
#### `[P0-k]` <Tiêu đề ngắn, cụ thể>
- **Vị trí tài liệu:** <file:// link + section>
- **Vấn đề:** <Exact mismatch or missing invariant>
- **Hệ quả:** <Quantitative impact at Mốc 1 & Mốc 2>
- **Hướng sửa từ nguyên nhân gốc:** <Minimal, concrete fix inside existing stack where possible>

---

## Phần N+1: Kiến Trúc Mở Rộng Theo Profile & Kiểm Chứng Nhu Cầu Hạ Tầng Mới

### Root-Cause Audit Table (Có thật sự cần thêm thành phần mới?)
| Bài toán | Nguyên nhân gốc thật sự | Giải pháp ngay trong stack hiện có | Có cần hạ tầng mới không? |
| :--- | :--- | :--- | :---: |

### Ma trận 3 Profile Triển khai (`local` / `vps` / `production`)
| Thành phần | Profile `local` | Profile `vps` | Profile `production` |
| :--- | :--- | :--- | :--- |

---

## Phần N+2: Bảng Tổng Hợp Rủi Ro (P0 / P1 / P2) & Lộ Trình Sửa Đề Xuất

| ID | Mức | Pipeline | Vấn đề cốt lõi | Tác động (Mốc 1 -> Mốc 2) | Hướng sửa từ nguyên nhân gốc | File cần sửa khi duyệt |
| :--- | :---: | :---: | :--- | :--- | :--- | :--- |
```
