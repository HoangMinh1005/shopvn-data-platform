# ShopVN Data Platform

Nền tảng lakehouse chạy local cho ShopVN, một doanh nghiệp thương mại điện tử giả lập. Hệ thống hợp nhất ba nguồn (PostgreSQL đơn hàng, Logistics REST API và file đối soát sàn qua SFTP), rồi công bố các mart cho Finance, Vận hành, Khách hàng và Tồn kho.

**Trạng thái: MVP local để demo, kiểm thử và bàn giao.** Chưa nghiệm thu production. Trạng thái từng stage xem ở mục [Những việc đã làm](#những-việc-đã-làm).

Repo này chỉ chứa **code**. Tài liệu đầy đủ (kiến trúc, business rules, runbook, bằng chứng kiểm chứng) nằm ở bản dự án đầy đủ và không đi kèm ở đây.

## Mục lục

- [Bài toán](#bài-toán)
- [Nguồn dữ liệu](#nguồn-dữ-liệu)
- [Pipeline](#pipeline)
- [Lịch chạy các DAG](#lịch-chạy-các-dag)
- [Cổng đối soát](#cổng-đối-soát)
- [Những việc đã làm](#những-việc-đã-làm)
- [Hạn chế và việc còn mở](#hạn-chế-và-việc-còn-mở)
- [Cấu trúc thư mục](#cấu-trúc-thư-mục)
- [Cài đặt và chạy local](#cài-đặt-và-chạy-local)
- [Kiểm thử](#kiểm-thử)

## Bài toán

Doanh thu đến từ kênh web/app và nhiều sàn, mỗi nơi định nghĩa "net" khác nhau. Trạng thái giao vận đến từ API của hãng vận chuyển. Tồn kho chỉ quan sát được tại một thời điểm. Một dashboard trông đầy đủ nhưng đầu vào thiếu sẽ dẫn tới quyết định sai. Vì vậy mục tiêu chính là biết mỗi con số có đầy đủ không, có đo cùng một cơ sở không, và một lỗi có làm hỏng số đang được công bố hay không.

| Phân hệ | Đầu ra |
|---|---|
| Finance (UC1) | FIN02 doanh thu direct sau refund; FIN05 do sàn báo cáo; so sánh tiền hàng, voucher và T+15. Hai chỉ số net khác cơ sở, không cộng với nhau |
| Vận hành (UC2) | Hãng vận chuyển, tỉnh, trạng thái, giao lại, trễ so với ETA |
| Khách hàng (UC3) | Chi tiêu, voucher, loyalty, cohort. Mã khách được HMAC; không suy lịch sử hạng trước lần quan sát đầu tiên |
| Sản phẩm và tồn kho (UC4) | Sản lượng, giá bán dưới giá vốn, tồn hiện tại, tồn cuối ngày (EOD) khi đủ cửa sổ quan sát |

Nguyên tắc: thiếu dữ liệu thì để NULL và gắn nhãn phạm vi, **không điền 0**. Không dựng lại EOD trong quá khứ từ tồn hiện tại.

## Nguồn dữ liệu

| Nguồn | Cách lấy | Ghi chú |
|---|---|---|
| PostgreSQL đơn hàng | Đọc snapshot nhất quán, 9 bảng, tài khoản chỉ đọc | Không ghi vào nguồn |
| Logistics REST API | Header `X-API-Key`, lấy theo lô tối đa 50 ID, có giới hạn tốc độ | Tách lỗi truyền tải với shipment không tồn tại |
| File đối soát sàn qua SFTP | CSV theo ngày, kiểm MD5 **trước** khi parse | Partner/ngày thiếu hoặc sai checksum được gắn nhãn partial |
| Simulator | Sinh đơn mô phỏng và đưa vào Kafka | Luồng stream, tách riêng khỏi dữ liệu nguồn |

Simulator theo kênh mặc định sinh 128.000 đơn (384.000 event) trên 30 ngày, có một ngày đỉnh. Dữ liệu này nằm ở schema `simulated_analytics` và không trộn vào số liệu nguồn.

## Pipeline

![ShopVN data platform: end-to-end data flow](docs/images/shopvn-pipeline.png)

Các lớp dữ liệu:

| Lớp | Nội dung |
|---|---|
| Bronze | Bản gốc từ nguồn, kèm snapshot, phiên bản file, checksum và lineage |
| Silver | Chuẩn hóa kiểu dữ liệu, mã trạng thái và khóa nguồn; bản ghi lỗi đưa vào quarantine |
| Gold | Star schema: `fact_order`, `fact_sales_line`, `fact_return`, `fact_shipment`; `dim_customer`, `dim_product`, `dim_channel`, `dim_date`. Dimension theo SCD2 theo thời điểm quan sát |
| Mart certified | `mart_fin02_daily`, `mart_commerce_finance_daily`, `mart_operations_daily`, `mart_customer_*`, `mart_inventory_*`. Chỉ lớp này được portal và Superset đọc |
| simulated_analytics | Dữ liệu mô phỏng, tách riêng |

Mỗi lần chạy ghi một **candidate** riêng, rồi mới được thay thế bảng đã công bố. Atomic replace áp dụng cho từng bảng Iceberg, không phải giao dịch trên nhiều bảng.

## Lịch chạy các DAG

Lịch theo giờ Việt Nam. Các DAG nguồn chạy trước; `shopvn_subject_marts` chỉ có ý nghĩa sau khi các DAG nguồn đã công bố.

| DAG | Lịch | Các task chính |
|---|---|---|
| `shopvn_inventory_observation` | 00:00 | initialize → capture_source → load_observation → verify_inventory → finalize |
| `shopvn_direct_finance` | 03:00 | initialize → extract_snapshot → transform_candidate → validate_candidate → publish_finance → verify_and_finish → finalize |
| `shopvn_marketplace_finance` | 04:00 | initialize → capture_source → prepare_candidate → validate_candidate → publish_finance → verify_and_finish → finalize |
| `shopvn_logistics_operations` | 05:00 | capture → validate_and_publish → verify_publication |
| `shopvn_subject_marts` | 06:30 | prepare → reconcile_and_publish |

DAG chạy thành công **không** chứng minh dữ liệu đúng. Cần xem kết quả đối soát trong các task `validate_*`. Nguồn hiện chỉ có dữ liệu đến 30/06/2026, nên run cho ngày sau đó sẽ fail ở bước extract. Đây là hành vi đúng theo thiết kế.

## Cổng đối soát

Đây là phần quan trọng nhất của thiết kế. Dữ liệu chỉ được công bố khi mọi kiểm tra đều đạt, và mọi kiểm tra so với **nguồn độc lập** (file gốc, PostgreSQL chỉ đọc, API đã lưu capture), không so với chính kết quả của pipeline.

1. Spark ghi candidate ở một snapshot ID riêng.
2. `validate_candidate` đọc đúng snapshot đó qua Trino và lấy số kỳ vọng từ nguồn độc lập.
3. So sánh bằng `Decimal`: số đơn, số lượng, tiền hàng, net đối tác, AOV, T+15.
4. Đạt thì ghi `validation.json` với `passed=true` và thay thế bảng certified (có writer lock). Không đạt thì giữ bản certified cũ, task fail và phát cảnh báo.

Kiểm tra theo lớp:

| Lớp | Kiểm tra | So với |
|---|---|---|
| Silver direct | Số lượng không âm; `total_price = (đơn giá − giảm) × SL`; subtotal bằng tổng dòng; total = subtotal + ship − giảm | Dữ liệu nguồn |
| Gold direct | Số dòng Gold bằng số dòng nguồn; khóa không trùng; FIN02 so sánh bằng `Decimal` | Manifest snapshot 9 bảng |
| Marketplace | Merchandise, net đối tác, số đơn đủ điều kiện, số lượng, AOV tính lại; settlement T+15 đúng ngày | File CSV đã xác thực MD5 |
| Direct trong marketplace | FIN01, FIN02 và số đơn khớp PostgreSQL | SQL chỉ đọc độc lập |
| Logistics | `not_found` + `found` bằng số đơn nguồn; lỗi truyền tải bằng 0 | API đã lưu capture |

## Những việc đã làm

### Trạng thái theo stage

| Stage | Nội dung | Trạng thái |
|---|---|---|
| S1 | PostgreSQL 9 bảng, SCD2, tồn kho thực tế | Hoàn thành trong phạm vi đã ghi nhận |
| S2 | SFTP và Finance marketplace | Code và tự kiểm thử đạt;
| S3 | Logistics API và Operations | DAG, Trino và replay đạt cho ngày 30/06; chưa full tháng, chưa định nghĩa OPS07 |
| S4 | Customer/Marketing và Product/Inventory | 9 mart công bố và đối soát local; KPI thiếu nguồn để ở trạng thái unavailable |
| S5 | Simulator, Kafka và Spark Structured Streaming | Demo giới hạn; restart, replay và conflict đã kiểm thử |
| S6 | Superset | 5 dashboard, 16 chart qua API; đã kiểm thử ACL và export; chưa nghiệm thu UX và người xem |
| S7 | Hardening local, portal, bàn giao | Bàn giao local; cổng nghiệm thu 100% yêu cầu gốc còn mở |

### Đã xây dựng

- **Ingestion:** extract snapshot PostgreSQL chỉ đọc; SFTP lấy theo chunk và kiểm MD5 trước khi parse; Logistics API lấy theo lô.
- **Lakehouse:** Iceberg trên MinIO với JDBC catalog; Trino phục vụ truy vấn; Spark chạy cả batch lẫn streaming.
- **Điều phối:** 5 DAG Airflow có deadline, pool Spark dùng chung và writer lock.
- **Portal tiếng Việt** (cổng 18110): chỉ bind loopback, chỉ đọc mart trong allowlist, không ghi vào nguồn.
- **Giám sát:** exporter trạng thái, Prometheus rules, dashboard Grafana. Cảnh báo hiện gửi qua email.
- **Kiểm thử:** 174 test pass và 1 test skip ở lần chạy gần nhất; ruff đạt. Workflow CI `s7-isolated-acceptance` dựng core, replay và restore fixture Iceberg tổng hợp trong môi trường cô lập.

### Kết quả chạy end-to-end ngày 21/12/2026

Chạy thủ công trên dữ liệu tháng 6/2026, theo thứ tự runbook:

- 5/5 DAG thành công.
- Tồn kho: 2,000 sản phẩm và 5,053,681 đơn vị, khớp nguồn.
- FIN02 tháng 6: 1,648,602,104,364.00 VND (60 ngày), không đổi so với giá trị đã đối soát trước đó.
- Ba tiến trình Spark chạy độc lập trên cùng đầu vào cho cùng số đếm và tổng.

## Hạn chế và hướng phát triển tiếp theo

- **Marketplace còn partial.** Trong tháng 6, 3 file thiếu và 2 file sai checksum trên tổng 90 file. Tổng FIN05 hiện không tái lập được từ file hiện tại; giá trị cũ được giữ và đánh dấu.
- **Replay streaming còn chậm,** khoảng 60 giây mỗi batch vì `reduce_bronze` đọc lại toàn bộ Bronze. Mục tiêu khoảng 10 giây.
- **Chưa có reviewer độc lập** cho kết quả của các stage. Các kết quả hiện là tự kiểm thử.
- **Mức local:** một người vận hành, credential nằm trong `.env`, không có vault, chưa có auth/RBAC production và chưa có HA. RPO và RTO chưa được đặt. Cảnh báo chỉ qua email, chưa cấu hình Slack.

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| `src/shopvn/` | Package ứng dụng: contracts, ingestion, transformations (bronze/silver/gold), marts, quality, orchestration, portal, monitoring, simulation |
| `dags/` | 5 DAG Airflow, chỉ điều phối. Logic nghiệp vụ nằm trong `src/shopvn/` |
| `infra/` | Compose cho nguồn (`sources/`), core lakehouse (`platform/spike/`), Airflow và monitoring (`platform/airflow/`), streaming (`platform/streaming/`), Superset (`platform/superset/`) |
| `scripts/` | `bootstrap/` khởi tạo môi trường; `jobs/` entry point cho Spark và Airflow; `simulation/` chạy mô phỏng; `verification/` profiling, diễn tập và xuất bằng chứng |
| `sql/` | View SQL cho direct và marketplace |
| `schemas/` | Schema quan sát của nguồn PostgreSQL |
| `tests/` | Unit test, integration test (Spark, Airflow, trình duyệt) và fixture tổng hợp |
| `.github/workflows/` | Workflow CI `s7-isolated-acceptance` |

## Cài đặt và chạy local

**Yêu cầu:** Python 3.11; Docker Desktop với Linux containers (Windows dùng WSL2); khoảng 6,8 GiB RAM cho Docker. Chỉ chạy một Spark writer tại một thời điểm.

1. **Tạo môi trường Python** từ thư mục gốc repo:

   ```powershell
   py -3.11 -m venv .venv
   .venv\Scripts\python.exe -m pip install -r requirements-preparation.txt
   .venv\Scripts\python.exe -m pip install -e ".[ingestion,marketplace,monitoring]"
   ```

   Trên Linux/macOS dùng `python3.11 -m venv .venv` và `.venv/bin/python`.

2. **Tạo `.env`** từ `.env.example` và điền thông tin truy cập do nhóm cấp. `.env.example` chỉ chứa placeholder. **Không commit `.env`.**

3. **Bật bộ nguồn** (tùy chọn, để có PostgreSQL, API và SFTP cục bộ):

   ```powershell
   docker compose --env-file .env -f infra/sources/docker-compose.yml up -d
   ```

4. **Core lakehouse** (MinIO, Iceberg catalog, Trino):

   ```powershell
   .venv\Scripts\python.exe scripts\bootstrap\fetch_spike_artifacts.py
   docker compose --project-name shopvn-readiness --env-file .env -f infra\platform\spike\compose.yml build minio spark
   docker compose --project-name shopvn-readiness --env-file .env -f infra\platform\spike\compose.yml up -d catalog minio trino
   ```

5. **Airflow và giám sát:** chạy `scripts\bootstrap\bootstrap_airflow.py`, sau đó build và up `infra/platform/airflow/compose.yml`. Mật khẩu được sinh cục bộ khi bootstrap và không nằm trong repo.

6. **Portal:**

   ```powershell
   .venv\Scripts\python.exe -m shopvn.portal
   ```

   Mở http://127.0.0.1:18110.

Cổng dịch vụ, chỉ mở trên máy đang chạy:

| Dịch vụ | Cổng |
|---|---|
| Portal | 18110 |
| Airflow | 18081 |
| Superset | 18088 |
| Grafana | 13000 |
| Prometheus | 19090 |
| Trino | 18080 |

Dùng `docker compose ... stop` để dừng và giữ dữ liệu. Không dùng `down -v` làm thao tác thường ngày.

**Mô phỏng:**

```powershell
.venv\Scripts\python.exe scripts\simulation\run_simulation.py --seed 2026121001 --anchor 2026-12-09T22:00:00+07:00
```

Cùng seed và anchor thì replay ra cùng kết quả; dùng seed mới cho kịch bản mới. Dùng `--consume-only` để tiếp tục từ checkpoint khi đã gửi input. Anchor phải có múi giờ và không được ở tương lai.

Thứ tự bật đầy đủ, cách xử lý lỗi và kịch bản demo nằm trong runbook của bản dự án đầy đủ.

## Kiểm thử

```powershell
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\ruff.exe check scripts src tests dags
```

Lần chạy gần nhất: 174 passed, 1 skipped (test skip là kiểm tra import DAG trong container Airflow). ruff đạt.

Unit test bao phủ business rules, contracts, đối soát bằng `Decimal`, orchestration, portal và định nghĩa DAG.
