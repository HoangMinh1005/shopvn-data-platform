# Báo cáo bàn giao MVP local ShopVN Data Platform

**Ngày 10/12/2026, giờ Việt Nam.** Bản này bàn giao nền tảng end-to-end trong phạm vi đã kiểm chứng, gồm ba pipeline nguồn, Spark Lakehouse, orchestration, kiểm soát chất lượng, monitoring, BI và portal local. **Đủ để demo và review kỹ thuật; chưa đủ để ký nghiệm thu 100% đề bài hoặc cam kết SLA production.** [Yêu cầu gốc](../sources/01_project_requirements.md) và [kế hoạch S1–S7](../architecture/mvp-implementation-plan.md) vẫn là căn cứ nghiệm thu.

## 1. Kiến trúc chạy thực tế

```mermaid
flowchart LR
  PG["PostgreSQL nguồn · 9 bảng"] --> A["Airflow · read-only capture"]
  SFTP["SFTP · manifest + checksum"] --> A
  API["Logistics API · bounded batches"] --> A
  A --> S["Spark · Bronze / Silver / Gold"]
  S --> G{"Reconciliation và DQ"}
  G -->|"Đạt trong phạm vi đã ghi"| I["Iceberg analytics · MinIO + JDBC catalog"]
  G -->|"Lỗi"| O["Ops audit · giữ bản certified trước"]
  I --> T["Trino · reader allowlist"]
  T --> P["Portal local và Superset"]
  A --> O
  O --> M["Exporter → Prometheus / Grafana"]
  O --> P
  K["Simulator → Kafka → Spark"] --> D["Iceberg simulated_analytics"]
  D --> T
```

PostgreSQL được đọc bằng transaction chỉ đọc và snapshot nhất quán. SFTP chỉ parse file qua checksum, vẫn lưu coverage và đối soát độc lập. Logistics lấy nhóm đơn theo ngày và rate limit; cohort publish khi định danh và số lượng đối soát được, không còn lỗi truyền tải. Khách hàng đi vào analytics bằng mã HMAC, không có số điện thoại/email. Kafka và Spark Structured Streaming phục vụ giả lập riêng, không đưa dữ liệu vào mart nguồn. Giữ nguyên [ERD Gold](../data-model/gold-erd.md), [hợp đồng KPI](../business/kpi-contracts-v1.md) và [bằng chứng S1–S6](../verification/README.md).

## 2. Chức năng, mart và kiểm chứng

| Nghiệp vụ | Bảng/view chính | Kiểm chứng và cách đọc |
|---|---|---|
| UC1 · Finance | `mart_fin02_daily`, `mart_commerce_finance_daily`, `mart_direct_discount_daily`, `mart_customer_spend_monthly` | PostgreSQL tháng 6: FIN02 1.648.602.104.364 VND, đối soát 0 VND. Lọc Web 30/06 cho FIN02 30.301.714.500 VND. Marketplace FIN05 606.161.750.704 VND trên phạm vi quan sát: 85 hợp lệ, 3 thiếu, 2 sai checksum. Settlement là T+15 dự kiến; không phải tiền về ngân hàng. Refund không đủ chi tiết để phân bổ thật xuống merchandise; chỉ công bố proxy khi thích hợp. |
| UC2 · Logistics | `mart_operations_daily`, `fact_shipment`, `logistics_order_coverage` | Ngày 07/06: 17.730 đơn gồm 15.065 shipment tìm thấy và 2.665 not_found; 0 transport failed. Có 10.800 delivered trên 11.701 shipment kết thúc, 582 failed và 319 returned. Returned từ API không bằng yêu cầu hoàn trả OPS07. S3 đã đối soát 30/06: 6.298 đơn. Chưa xác minh đủ cả tháng. |
| UC3 · Marketing | `mart_campaign_daily`, `mart_customer_cohort`, `mart_customer_spend_daily`, `mart_loyalty_observed_history`, `mart_rating_category_channel_daily` | Xem số đơn, tiền hàng và giảm giá gắn voucher; không suy ROI. 50.000 phiên bản hạng quan sát (không phải 50.000 lần thay đổi). 701 nhóm ngày/danh mục/kênh, tổng 41.226 đánh giá hợp lệ; danh mục là phiên bản quan sát hiện hành, chỉ nguồn direct. Chưa đủ lịch sử để kết luận cửa sổ mua lại 30 ngày hoặc không hoạt động 90 ngày cho June. |
| UC4 · Tồn và sản phẩm | `mart_inventory_availability`, `mart_inventory_eod_daily`, `mart_product_sales_daily`, `mart_product_rank_monthly`, `mart_catalog_price_watch` | Tồn hiện tại: 2.000 sản phẩm, 5.053.681 đơn vị. EOD gần nhất có evidence là ngày 11/11, ghi nhận trễ cutoff 2,153998 giây; không tạo EOD tháng 6. Có 28.798 dòng bán dưới giá vốn quan sát (135.183 đơn vị) trong phạm vi sales hợp lệ đang công bố. Cảnh báo giá niêm yết/giá vốn khác với bán dưới giá vốn thực tế. Không xếp hạng tháng-kênh thiếu dữ liệu, không điền 0 cho sell-through hoặc velocity thiếu đầu vào. |
| Vận hành và mô phỏng | `ops.*`, 15 Prometheus rules, `simulated_analytics.mart_simulated_orders_daily`, Superset | Portal hiển thị trạng thái, open audit alerts, coverage, ngày EOD và SLA; có liên kết sang các công cụ vận hành. Luồng mô phỏng có kiểm chứng restart/replay từ S5; không dùng để tô xanh freshness hoặc thay cho dữ liệu nguồn. |

Marts S7 đọc snapshot input đã pin và đối soát trước bước publish. Lượt `manual__s7_subject_acceptance` công bố 14 mart. Báo cáo ngoại lệ ghi nhận 4.160 đơn phí giao bằng 0 không gắn freeship, 622 đơn excess discount và 4.420 dòng số lượng 0 trong phạm vi direct. Đây là cách ghi nhận vấn đề của nguồn, không phải hành động chỉnh dữ liệu nguồn. Thay bảng Iceberg đảm bảo publication ở mức bảng; chưa có commit nguyên tử chung cho toàn bộ batch nhiều bảng.

## 3. Kiểm thử tích hợp, recovery và SLA

| Ca chạy thực tế | Kết quả |
|---|---|
| Finance 07/06, lỗi DQ chủ động | 233,61 giây, validate lỗi sau ba lần thử, bước publish bị chặn, snapshot certified không đổi. Không sửa dữ liệu nguồn để tạo lỗi. |
| Finance 07/06, chạy phục hồi | 228,47 giây từ lúc phát hiện lượt fail đến lượt chạy lại kết thúc và đã verify. Đạt mục tiêu dưới 2 giờ trong ca này, không phải cam kết recovery cho mọi loại lỗi. |
| Marketplace cả tháng 6 | 71,97 giây; workflow pass trong phạm vi file kiểm chứng, coverage partial không bị đổi thành complete. |
| Inventory current | 31,41 giây, đối soát tồn từ nguồn. Chụp ngày 10/12 vào ban ngày nên không coi là EOD. |
| Logistics 07/06 | 486,58 giây; 355 batch, 376 lần gọi tính cả retry; file capture đã lọc PII 7.250.744 byte. Tải 2,82× so với cohort 30/06; không phải bài test all-sources ×3. |
| Core ×3 và restore | 6.300 so với 18.900 dòng synthetic, đủ khóa và đồng nhất tổng tiền qua Spark/Trino. Cả hai có 2 file dữ liệu. Process peak cgroup cộng dồn khoảng 628 và 660 MiB; query đọc ~0,89 giây. Spark ghi/đối soát 4,66 và 0,46 giây trong cùng một tiến trình đã warm-up; không suy ra ×3 nhanh hơn. Ba fresh replays chạy riêng cùng count 2, tổng 325,00, hai khóa; restore catalog/MinIO sang volume mới trả đúng kết quả. |

**SLA 08:00: chưa đạt trên stack đang chạy.** Nguồn giao dịch lịch sử dừng ở 30/06, trong khi ngày nghiệm thu là 10/12. Prometheus báo quá hạn direct, marketplace và Logistics. Lượt manual không được tính là scheduled success. Thử tải ×3 kiểm chứng storage/compute core, không đo lag Kafka và không chứng minh tổng thời gian all-sources D−1; recovery thử nghiệm đã qua riêng với lỗi DQ Finance. Số ngày hoặc kết quả SLA không được nội suy.

Workflow CI repository đã [pass trên GitHub](https://github.com/HoangMinh1005/shopvn-data-platform/actions/runs/48560573766). [Workflow isolated core cũng pass trên GitHub](https://github.com/HoangMinh1005/shopvn-data-platform/actions/runs/48560157311): rebuild từ checkout tách biệt, xác minh checksum build artifact, replay, tải ×3 và restore fixture. Backup toàn bộ Airflow/ops, Superset, Kafka checkpoints và secrets chưa được nghiệm thu. Retention chạy chế độ review (0 mục, 0 xóa), chưa tự động expire hoặc xóa snapshot.

| Cổng S7 | Kết quả bàn giao |
|---|---|
| 01 · Dựng lại | Core từ Compose/volumes mới pass local; rebuild từ checkout pass trên GitHub. Chưa chứng minh bootstrap toàn bộ platform sạch và rollback dữ liệu nhiều bảng. |
| 02 · CI | Repository checks và workflow rebuild/deploy core cô lập đều pass; không tự deploy nguồn hoặc production. |
| 03 · Tích hợp/DQ/replay | Pass ba nguồn ở phạm vi ngày đã nêu và DQ Finance; replay/schema evolution core pass. Backfill đủ tháng Logistics còn mở. |
| 04 · Tải và SLA | Pass core ×3 và recovery Finance trong 2 giờ; SLA D−1 và thử tải ×3 cả ba nguồn còn mở. |
| 05 · Khôi phục | Pass catalog/MinIO với fixture; restore toàn platform còn mở. |
| 06 · Retention | Có dry-run; chính sách xóa, khả năng phục hồi sau expire và lịch tự động chưa duyệt. |
| 07 · Monitoring | Có heartbeat, trạng thái, deadline alerts và runbook; chưa gửi email/Slack. |
| 08 · Tài liệu và demo | Có mapping UC→mart, evidence, sơ đồ kiến trúc, ERD và kịch bản demo. Cần nhóm review độc lập trước khi đóng S7. |

## 4. Giao diện và tiêu chí sử dụng

Portal dùng bảy nhóm điều hướng: Tài chính, Giao vận, Khách hàng, Sản phẩm, Tồn kho, Mô phỏng và Vận hành. Mỗi trang có phạm vi ngày riêng; nơi thích hợp có lọc kênh, đặt lại về kỳ có dữ liệu, phân trang và CSV cho trang hiện tại. Giao vận lọc được GHN/GHTK, với tổng và tỷ lệ tính trong cùng phạm vi. Chi tiêu bình quân theo ngày hoặc tháng dùng khách distinct trong từng kỳ. Tổng tiền trực tiếp/net marketplace được tách; biểu đồ dùng tiền hàng có cơ sở đối chiếu và hiện số ngày có dữ liệu. Màn hình tồn hiện tại chỉ nhận một ngày quan sát. EOD hiện giờ quan sát, độ trễ và phiên bản chính sách. Trạng thái rỗng và gián đoạn Trino được phân biệt.

Edge headless kiểm tra truy vấn thật qua các tab, lọc Web 30/06 và Logistics GHN, tải CSV, phân trang, màn hình rỗng và lỗi 503 giả lập. QA trực quan desktop 1440 px, mobile 390 px: bố cục không tràn ngang toàn trang; bảng dài có vùng cuộn riêng. Số tiền lớn giữ chính xác và bỏ phần thập phân toàn số 0 khỏi hiển thị, không sửa giá trị export. Không ghi nhận lỗi JavaScript chưa được xử lý trong lượt test. Đã kiểm tra 145 tests, lint và wheel có tài nguyên portal. Chưa đánh giá WCAG toàn diện, đa trình duyệt hoặc năng lực nhiều phiên đồng thời; không đồng nghĩa không có lỗi tiềm ẩn.

Portal chỉ phục vụ loopback với danh sách truy vấn cố định, bộ lọc kiểm tra kiểu và Trino reader allowlist. Không đưa ra Internet bằng port forward. Nếu triển khai cho nhiều người dùng, cần xác thực, phân quyền theo vai trò, TLS, secret storage và kiểm thử bảo mật độc lập. Các thao tác chạy/retry DAG vẫn qua Airflow, không biến portal analytics thành giao diện ghi nguồn.

## 5. Khó khăn và việc cần chốt

| Khó khăn | Xử lý hiện tại | Điều kiện đóng |
|---|---|---|
| File SFTP thiếu/sai checksum | Tách verified/partial, giữ NULL cho scope chưa đủ, cảnh báo rõ | File hợp lệ do owner nguồn cấp hoặc biên bản chấp nhận ngoại lệ |
| Nguồn Logistics có timeout/retry và cần nhiều batch | Tôn trọng rate limit, nâng giới hạn một cohort có kiểm soát; phân biệt not_found/transport | Đối soát đủ các ngày yêu cầu, duyệt OPS07 và chạy lịch với dữ liệu mới |
| Refund, tồn và lịch sử quan sát thiếu chi tiết | Nhãn proxy, không làm giả EOD, không điền KPI thiếu điều kiện | Thêm breakdown refund, lịch sử 30/90 ngày, tồn đầu kỳ và receipt đủ tin cậy |
| Nguồn không có dữ liệu D−1 hiện tại | Cảnh báo quá hạn thật, không sửa giờ/ngày để làm xanh | Nguồn có dữ liệu mới thật hoặc fixture tách biệt theo ngày hiện tại; chạy đủ 3 nguồn ở ×3, đo tài nguyên/lag và mốc 08:00 |
| Restore và phát hành mới chứng minh core | Volumes test tách khỏi nguồn, CI core, policy retention chỉ dry-run | Restore drill toàn platform có bảo vệ secrets, kiểm tra rollback và được nhóm review |

Kịch bản demo và cách xử lý sự cố: [runbook S7](../runbooks/stage7-mvp-local.md). Số tổng hợp dùng đối chiếu: [evidence S7](../verification/stage7.json). Bản dùng báo cáo nhanh: [tóm tắt bàn giao](s7-mvp-summary.md).
