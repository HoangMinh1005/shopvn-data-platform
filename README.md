# ShopVN Data Platform

Nền tảng phân tích thương mại điện tử hợp nhất PostgreSQL, Logistics REST API và file marketplace qua SFTP. Stack local: Spark, Iceberg/MinIO, Airflow, Trino, Kafka, Superset và portal tiếng Việt.

**Trạng thái: MVP local để demo, kiểm thử và bàn giao.** Mở [portal](http://127.0.0.1:18110) khi stack đang chạy. Chưa nghiệm thu production và chưa đạt SLA dữ liệu nguồn D−1 trước 08:00. [Bằng chứng theo scope](docs/verification/README.md) là căn cứ đánh giá.

## Đăng nhập nhanh

Trên máy đã dựng stack, mở các file bên dưới trong thư mục repo để xem mật khẩu. Các địa chỉ chỉ mở được trên máy đang chạy dịch vụ.

| Dịch vụ | Tài khoản | Vị trí xem mật khẩu |
|---|---|---|
| [ShopVN Portal](http://127.0.0.1:18110) | Không cần đăng nhập | — |
| [Superset](http://127.0.0.1:18088) | `admin` | `runtime/superset/credentials.env` → `SUPERSET_ADMIN_PASSWORD` |
| [Airflow](http://127.0.0.1:18081) | `admin` | `runtime/airflow/local-access.json` → `airflow_password` |
| [Grafana](http://127.0.0.1:13000) | `admin` | `runtime/airflow/local-access.json` → `grafana_password` |

**Máy mới:** Các file trên không đi theo Git. Sau khi [cài môi trường](#cài-đặt-và-chạy-local) và bật PostgreSQL catalog của lakehouse, chạy từ thư mục gốc repo:

```powershell
.venv/Scripts/python.exe scripts/bootstrap/bootstrap_airflow.py
.venv/Scripts/python.exe scripts/bootstrap/bootstrap_superset.py
```

Lệnh đầu chuẩn bị thông tin đăng nhập Airflow/Grafana; lệnh sau tạo secrets Superset nếu chưa có. Tiếp tục bật dịch vụ theo [Airflow runbook](infra/platform/airflow/README.md) và [Superset runbook](docs/runbooks/stages3-6-local.md#s6-superset). Thông tin truy cập PostgreSQL nguồn, Logistics API và SFTP phải được nhóm cấp riêng để điền vào `.env`. Không gửi hoặc commit `.env`, `credentials.env` hay `local-access.json`.

## Phạm vi nghiệp vụ

| Phân hệ | Đầu ra và cách đọc |
|---|---|
| Finance | FIN02 direct sau refund; FIN05 do sàn báo cáo; so sánh tiền hàng, voucher/discount và T+15. Hai chỉ số net khác cơ sở, không cộng; T+15 không phải tiền đã nhận. |
| Giao vận | Theo dõi hãng, tỉnh, trạng thái, giao lại và trễ ETA. Không tìm thấy shipment khác với giao thất bại. |
| Khách hàng | Chi tiêu, voucher, loyalty quan sát và cohort. Mã khách được HMAC; không suy lịch sử hạng trước go-live. |
| Sản phẩm và tồn | Sản lượng, giá bán dưới giá vốn, current stock và EOD đủ cửa sổ. Không dựng EOD tháng 6 hay điền 0 khi không đủ dữ liệu. |
| Mô phỏng | Đơn hoàn tất, sản lượng, ngày cao điểm và duplicate/rejection/conflict. Dữ liệu synthetic nằm ngoài Finance/tồn kho nguồn. |

## Kiến trúc

```mermaid
flowchart LR
  S["PostgreSQL · API · SFTP"] --> A["Airflow · chỉ đọc"]
  A --> B["Spark · Bronze → Silver → Gold"]
  B --> D{"Đối soát / DQ"}
  D -->|Đạt trong phạm vi| I["Iceberg · MinIO + JDBC catalog"]
  D -->|Không đạt| O["Ops audit · giữ bản đã công bố"]
  O --> G["Prometheus / Grafana"]
  Z["Simulator"] --> K["Kafka"] --> R["Spark Structured Streaming"]
  R --> N["Iceberg · simulated_analytics"]
  I --> T["Trino"]
  N --> T
  T --> U["Portal / Superset"]
```

PostgreSQL nguồn được đọc theo snapshot nhất quán; SFTP kiểm checksum trước parse; Logistics tách lỗi truyền tải với shipment không tồn tại. Chỉ công bố mart sau khi qua kiểm tra theo phạm vi. Atomic replace của một bảng Iceberg không phải giao dịch nhiều bảng. Portal chỉ bind loopback và đọc mart trong allowlist, không ghi nguồn.

## Cài đặt và chạy local

**Yêu cầu:** Python 3.11, Git, Docker Compose với Linux containers (Windows: Docker Desktop/WSL2) và đủ đĩa cho image, Kafka, Iceberg. Máy kiểm chứng cấp khoảng 6,8 GiB RAM cho Docker; chạy một Spark writer tại một thời điểm. Node và Playwright chỉ cần cho browser test.

Từ root repo, tạo môi trường Python:

```powershell
py -3.11 -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements-preparation.txt
.venv/Scripts/python.exe -m pip install -e '.[ingestion,marketplace,monitoring]'
```

Trên Linux, dùng `python3.11 -m venv .venv` và `.venv/bin/python`. Với môi trường uv không có pip, dùng `uv pip install` tương ứng.

1. **Nguồn.** Nếu chưa có `.env`, sao chép [.env.example](.env.example) và điền thông tin truy cập do nhóm cung cấp. Không ghi đè secrets/HMAC key của stack đang dùng. Nếu đang dùng bộ nguồn cũ, đọc [migration](docs/architecture/repository-migration.md) trước để tránh trùng cổng. Chỉ bật bộ nguồn mới khi cần:

   ```powershell
   docker compose --env-file .env -f infra/sources/docker-compose.yml up -d
   ```

2. **Core.** Fetch/build khi chưa có images hoặc build inputs thay đổi. Giữ nguyên tên Compose project để nối đúng network và volumes. Xem [core runbook](infra/platform/spike/README.md).

   ```powershell
   .venv/Scripts/python.exe scripts/bootstrap/fetch_spike_artifacts.py
   docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml build minio spark
   docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml up -d catalog minio trino
   ```

3. **Airflow.** Chuẩn bị PostgreSQL reader và pin host key SFTP theo [S1](docs/runbooks/stage1-postgres-inventory.md) và [S2](docs/runbooks/stage2-marketplace-finance.md). Chạy bootstrap, build và up theo [Airflow runbook](infra/platform/airflow/README.md). Không chia sẻ file local access do bootstrap tạo.
4. **Mart và portal.** Trigger các DAG nguồn theo phạm vi hợp lệ rồi chạy `shopvn_subject_marts`. Với nguồn frozen June, truyền ngày tháng 6 theo [kịch bản demo](docs/runbooks/stage7-mvp-local.md). Mở portal bằng `.venv/Scripts/python.exe -m shopvn.portal`. Tùy chọn bật [Superset](docs/runbooks/stages3-6-local.md#s6-superset).

Điểm kiểm tra bổ sung: [Trino :18080](http://127.0.0.1:18080) và [Prometheus alerts :19090](http://127.0.0.1:19090/alerts).

## Mô phỏng ngang quy mô kênh bán

Sau khi [bật Kafka, tạo topic và tải connector](docs/runbooks/stages3-6-local.md#s5-simulator-và-kafka):

```powershell
.venv/Scripts/python.exe scripts/simulation/run_simulation.py --seed 2026121001 --anchor 2026-12-09T22:00:00+07:00
```

- Mặc định `channel`: **128.000 đơn, 384.000 event**, trải trên 30 ngày và có một ngày đỉnh. Baseline đối chiếu tháng 6: Web **127.106** và App **84.700** đơn, tính tất cả trạng thái. Đây là so số lượng đơn, không phải so doanh thu, tỷ lệ hoàn tất hay lưu lượng thời gian thực.
- `--profile weekly` là demo nhỏ với duplicate, conflict và out-of-order. `--orders` chỉ dành cho `channel`. Anchor có múi giờ, không được ở tương lai; ngày cuối profile `channel` kết thúc lúc 22:00 VN.
- Runner kiểm hash connector, nạp Kafka qua bytes, xử lý tối đa 30.000 offset mỗi trigger và tổng hợp sau khi đọc xong. Dùng `--consume-only` để tiếp tục từ checkpoint nếu đã gửi input. Giữ cùng seed, anchor và profile nếu replay; dùng seed riêng cho kịch bản mới. Không chạy hai job dùng cùng checkpoint.

## Phát triển và bàn giao

| Thư mục | Trách nhiệm |
|---|---|
| `src/shopvn/` | Package ứng dụng: contracts, ingestion, transformation, marts, orchestration, portal và simulator |
| `dags/` · `infra/` | Airflow DAGs, Compose, build inputs, monitoring và BI |
| `scripts/bootstrap/` · `scripts/jobs/` | Khởi tạo môi trường; entry points cho Spark/Airflow/exporter |
| `scripts/simulation/` · `scripts/verification/` | Chạy mô phỏng; profiling, diễn tập, kiểm thử và export bằng chứng |
| `tests/` | Unit, Spark/Airflow/browser integration và fixtures |
| `docs/` · `schemas/` · `sql/` | Tài liệu/ERD/runbook, hợp đồng dữ liệu, kiểm tra SQL |

```powershell
.venv/Scripts/python.exe scripts/check_repository.py
.venv/Scripts/python.exe -m pytest -q
.venv/Scripts/ruff.exe check scripts src tests dags
```

- Vận hành: [Runbook S7](docs/runbooks/stage7-mvp-local.md) · [Hướng dẫn kiểm thử](tests/README.md).
- Thiết kế: [Kiến trúc](docs/architecture/baseline-v1.md) · [Data model/ERD](docs/data-model/README.md) · [KPI contracts](docs/business/kpi-contracts-v1.md).
- Tiến độ và đóng góp: [Kế hoạch S1–S7](docs/architecture/mvp-implementation-plan.md) · [Báo cáo bàn giao](docs/reports/s7-mvp-detailed.md) · [CONTRIBUTING](CONTRIBUTING.md).

Không đưa `.env`, PII, secrets, logs, checkpoints hay volumes vào Git. Dùng Compose `stop` để dừng và giữ dữ liệu; không dùng `down -v` làm thao tác thường ngày. Không expose stack local ra LAN/Internet.

**Cổng còn mở:** nguồn giao dịch chỉ có tháng 6/2026; thiếu dữ liệu D−1 không được thay bằng synthetic. Coverage marketplace còn partial, Logistics chưa backfill hết tháng và OPS07 chưa duyệt. Restore fixture core không thay cho restore toàn stack; HA, auth/RBAC production và retention tự động chưa nghiệm thu.
