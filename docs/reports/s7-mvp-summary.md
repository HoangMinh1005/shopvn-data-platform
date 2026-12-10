# Tóm tắt bàn giao ShopVN Data Platform

**10/12/2026 · Bản MVP local để demo và review.** Ba pipeline nguồn đã chạy đến lớp phục vụ phân tích; portal tiếng Việt đọc dữ liệu đã công bố, hỗ trợ lọc, phân trang, tải CSV và xem trạng thái vận hành. Chưa nghiệm thu 100% yêu cầu gốc và chưa đạt SLA D−1 trên nguồn hiện tại.

| Phạm vi | Kết quả chính |
|---|---|
| Tài chính | FIN02 direct **1.648.602.104.364 VND** trong tháng 6; FIN05 marketplace **606.161.750.704 VND** trên 85/90 file hợp lệ. Hai chỉ số khác cơ sở và không cộng thành doanh thu chung. |
| Giao vận | Kiểm thử ngày flash sale 07/06: **17.730 đơn**, 15.065 có shipment, 2.665 không tìm thấy, 0 lỗi truyền tải còn lại. Mất khoảng 8 phút 7 giây trong lượt chạy thử. |
| Khách hàng, sản phẩm, tồn kho | 14 subject marts sau đối soát; có lịch sử hạng quan sát, đánh giá theo danh mục/kênh direct, giá bán dưới giá vốn và EOD hợp lệ. Tồn hiện tại 2.000 sản phẩm, 5.053.681 đơn vị; không tái tạo EOD tháng 6. |
| Chất lượng và giao diện | DQ cố ý lỗi giữ nguyên bản đã công bố; recovery direct **228,47 giây**. Kiểm tra Edge desktop/mobile; 145 tests tự động pass. Restore catalog + kho object từ fixture sang volume riêng đọc lại đúng số dòng, tổng và khóa; CI core trên GitHub pass. |

**Cần làm để nghiệm thu cuối:** có đủ ba nguồn D−1 và đo lịch thực trước 08:00 với tải ×3; hoàn tất backfill Logistics tháng 6 và duyệt định nghĩa OPS07; bổ sung lịch sử/giao dịch cần cho cohort, sell-through và tồn kho; diễn tập restore cả metadata, checkpoint và quy trình quản lý secrets. Kết quả ×3 hiện chỉ chứng minh core Spark–Iceberg–Trino trên fixture, không phải SLA toàn hệ thống.

Mở [portal local](http://127.0.0.1:18110) khi stack đang chạy. Xem [báo cáo chi tiết](s7-mvp-detailed.md), [runbook và kịch bản demo](../runbooks/stage7-mvp-local.md), [evidence tổng hợp](../verification/stage7.json).
