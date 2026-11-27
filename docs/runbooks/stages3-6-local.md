# Vận hành local S3 đến S6

Phạm vi theo [kế hoạch đã xác nhận](../architecture/mvp-implementation-plan.md). S7 chưa triển khai. Chạy lệnh tại root repository. Không xóa source volumes, Lakehouse catalog, HMAC, EOD policy hoặc stream checkpoint để sửa lỗi. Dùng một Spark writer tại một thời điểm; máy kiểm chứng khoảng 6,77 GiB RAM Docker.

## S3 Logistics và Operations

`shopvn_logistics_operations` là DAG Airflow chạy 05:00 giờ Việt Nam nếu được unpause. `start_date`/`end_date` cho phép nạp hoặc làm mới cohort direct theo **ngày đặt đơn**. Lịch mặc định D−1; nguồn fixture chỉ có tháng 6/2026, nên có thể pause lịch sau demo để tránh liên tục gọi phạm vi rỗng. Refresh mặc định theo cohort, không giả có webhook/incremental event history của hãng. Refresh shipment mở hoặc `not_found` bằng một run mới cho ngày đó; không chỉnh lại capture lịch sử.

Capture đọc PostgreSQL read-only để chọn tất cả đơn trong ngày, sau đó gọi lô tối đa 50 ID từ một client tuần tự dưới 100 req/phút. Chỉ chạy một capture local tại một thời điểm (DAG `max_active_runs=1`); không đồng thời mở CLI cho cùng nguồn. Timeout retry 1/2/4s; 500 thử lại một lần; 429 dùng `retry_after` có giới hạn; 400/401/403 fail rõ. Chỉ `not_found` trả đúng ID được coi là không có shipment, không gán delivery failed. Lỗi transport còn lại chặn công bố, giữ mart cũ. Capture logs chứa batch aggregate và allowlist field; không lưu response raw, tracking code, tên, điện thoại hoặc địa chỉ chi tiết.

```powershell
.venv/Scripts/python.exe -m shopvn.ingestion.logistics 2026-06-30 2026-06-30 runtime/logistics/run-unique-date
docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml run --rm --no-deps spark --master 'local[2]' --driver-memory 1g /workspace/scripts/logistics_spark.py /workspace/runtime/logistics/run-unique-date --publish
```

Manifest immutable ghi snapshot PostgreSQL (chỉ chọn ID), thời điểm đọc API theo batch, SHA256 và coverage. Chia theo ngày khi cần full-month; mặc định tối đa 10.000 đơn/capture, fail thay vì tự lấy mẫu. Không coi lần đọc API nhiều batch là transaction đồng thời với PostgreSQL. Thiếu offset timestamp thì không tính timing; duration dùng instant có offset, late ETA so sánh ngày giao tại Việt Nam với `estimated_delivery_date`. OPS07 chưa công bố vì bộ return status actionable còn chờ nghiệp vụ xác nhận.

`lakehouse.analytics.mart_operations_daily` ghi các số đếm/mẫu số theo ngày, kênh, carrier, tỉnh, fetch/shipment status và nguyên nhân thất bại. Khi tổng hợp dùng `SUM(delivered)/SUM(terminal)`, `SUM(duration_seconds)/3600/SUM(duration_n)`, `SUM(late_n)/SUM(eta_n)`; không lấy trung bình các tỷ lệ sẵn. `ops.logistics_run`, `/api/status`, metric `shopvn_logistics_*` và Prometheus rule hỗ trợ điều tra. Xem failed task đầu tiên hoặc replay capture; không sửa artifact approval. Certified mart được ghi cuối với writer lock; các bảng trung gian không phải một transaction nguyên tử chung.

Xác minh bằng [S3 replay verifier](../../tests/integration/verify_stage3_replays.py) trên capture đã lưu, không gọi lại API. Negative test ép **fail**, không có cờ bỏ qua DQ.

## S4 Customer Marketing Product Inventory

Đầu vào đọc theo Iceberg snapshot IDs dưới writer lock. Fact order/day/channel phải khớp FIN02 certified; eligible sales đối soát units/merchandise/marketplace net với certified commerce trước khi công bố. Candidate được vật chất hóa và kiểm tra grain; bảng phục vụ được ghi nguyên tử **từng bảng**, không phải một transaction chung. Nếu gián đoạn giữa các bảng, chạy lại cùng cấu hình sau khi xác minh refs; không tự xóa bảng hoặc data files.

```powershell
docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml run --rm --no-deps spark --master 'local[2]' --driver-memory 1g /workspace/scripts/subject_marts_spark.py /workspace/runtime/subject-marts/release-unique --publish
```

Marts: customer spend ngày/hạng quan sát và tháng, cohort first-observed, campaign/voucher, direct discount, sản lượng/margin proxy, rating direct, xếp hạng sản phẩm theo tháng đủ dữ liệu và inventory availability. Không dùng số khách distinct cộng dồn qua ngày. `repeat_within_30_days` và `inactive_90_days` là NULL nếu không đủ observation window. Product month thiếu bất kỳ ngày verified không được xếp hạng; vẫn có observed units. Inventory days-of-stock yêu cầu 7 ngày bán hàng thực trước ngày quan sát stock và cùng scope; sell-through thiếu opening stock/receipts giữ NULL. Không dựng EOD June. Margin proxy dùng giá vốn quan sát và không phải lợi nhuận ròng. Campaign có liên hệ voucher, không phải ROI hay causal lift.

## S5 Simulator và Kafka

[Kafka JVM image](https://kafka.apache.org/39/getting-started/docker/) chạy single-node KRaft, không mở port host. [Spark Kafka integration](https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html) dùng connector khớp Spark/Scala (`3.5.9`/`2.12`); [script tải JAR](../../scripts/fetch_stream_connectors.py) xác minh checksum Maven. Tạo topic một lần và không tái tạo topic/checkpoint hoặc Reset offsets khi chưa xác định scope phục hồi.

```powershell
.venv/Scripts/python.exe scripts/fetch_stream_connectors.py
docker compose --project-name shopvn-streaming --env-file .env -f infra/platform/streaming/compose.yml up -d kafka
docker compose --project-name shopvn-streaming --env-file .env -f infra/platform/streaming/compose.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic shopvn.simulated.orders.v1 --partitions 2 --replication-factor 1
```

`scripts/simulate_orders.py` xuất key TAB JSON, cần anchor offset rõ và seed; chọn seed khác cho tập order mới, giữ seed và anchor khi replay. Trên Windows chuyển **bytes** vào subprocess stdin thay vì PowerShell text pipeline có thể thêm BOM vào key, như [stream verifier](../../tests/integration/verify_streaming.py). Simulator chỉ phát snapshot giả lập có `placed → paid → completed`, mỗi event chứa items; không ghi cơ sở nguồn. Cờ `--exercise` thêm một duplicate, một conflict và out-of-order. Stream hỗ trợ `--max-offsets` để giới hạn microbatch; dùng AvailableNow cho demo hữu hạn hoặc `--continuous` có giám sát và dừng chủ động. Đọc `runtime/streaming/orders-v1/progress.json` (offsets, processing rate) và `metrics.json` (accepted/duplicate/reject/conflict). Mỗi microbatch tính lại từ Bronze nên chỉ thích hợp demo local giới hạn; kiểm thử tải x3 và retention không nằm ở S5.

Bronze khóa theo topic/partition/offset, Silver kiểm transaction identity `event_id` và hash semantic, đưa conflict/reject riêng. Hợp đồng cả snapshot order cho phép chọn version cao nhất không theo thứ tự arrival; order có conflict không vào số chính. Bảo đảm đã kiểm thử là at-least-once với sink chống trùng, **không phải end-to-end exactly-once**. Các schema `simulated_*` và dashboard mô phỏng riêng; không thay source Finance/inventory.

## S6 Superset

```powershell
.venv/Scripts/python.exe scripts/bootstrap_superset.py
docker compose --project-name shopvn-bi --env-file runtime/superset/credentials.env -f infra/platform/superset/compose.yml up -d --build
.venv/Scripts/python.exe tests/integration/verify_superset.py
```

Mở `http://127.0.0.1:18088`, user `admin`, mật khẩu nằm trong `runtime/superset/credentials.env` (Git ignore, không đưa vào báo cáo). Superset 5.0.0 với driver Trino có metadata SQLite local riêng. [Trino ACL](https://trino.io/docs/current/security/file-system-access-control.html) cho `superset_reader` SELECT trên allowlist mart; không đọc raw/Gold, không DML. Đây là giới hạn quyền ứng dụng local, **không phải xác thực Trino đa người dùng** (loopback và mạng Docker tin cậy). Không mở ra LAN/internet hoặc dùng như production RBAC. [Superset driver docs](https://superset.apache.org/docs/databases/) tham chiếu cách đóng gói driver.

5 dashboard Finance, Operations, Customer/Marketing, Product/Inventory và Simulated. Dataset lấy từ certified marts, áp đúng bộ lọc sales/settlement và mẫu số. Time filter trên ngày đặt đơn/ngày nghiệp vụ, riêng settlement là ngày dự kiến. Các bảng hiển thị data_as_of/published_at/coverage/origin. Export API tạo `runtime/superset/dashboard-export.zip` không chứa local secrets; [assets versioned](../../infra/platform/superset/assets.py) và provision là cách tái lập mặc định. Muốn import ZIP, dùng UI Import Dashboard vào Superset tương thích sau khi cấu hình Trino read-only; không commit local metadata DB. API smoke không thay review độc lập về bố cục, hành vi cross-filter và quyền dashboard user không phải admin.
