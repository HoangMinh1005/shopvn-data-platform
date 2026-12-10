# Application package

Code hiện hành theo [bản đồ cấu trúc](../../docs/architecture/code-structure.md).

| Module | Trách nhiệm |
|---|---|
| contracts | Schema nguồn, PK, allowlist export và rule version |
| ingestion | Snapshot PostgreSQL read-only và SQL baseline được đóng gói |
| transformations/bronze | Kiểm tra landing/checksum và ghi snapshot chống trùng |
| transformations/silver | Chuẩn hóa dữ liệu theo grain nguồn |
| transformations/gold | Observed dimensions và fact builders |
| marts | FIN02 aggregation và controlled publication |
| pipelines | Kết hợp các tầng, DQ, writer lock và persistence |
| jobs | CLI/Spark-submit entry points, import-safe |
| common/config/clients | Runtime paths, env, Spark/Iceberg helpers, Trino client |
| orchestration | Airflow task adapters, operational audit và callbacks |
| monitoring | Exporter Prometheus và service health |
| quality | Data checks, exact Decimal reconciliation, acceptance references |
| portal.py, portal_cache.py, portal_assets | HTTP đọc mart, cache RAM và giao diện tiếng Việt |
| simulation.py, pipelines/simulated_stream.py | Kịch bản deterministic và consumer Kafka → Iceberg, chỉ dữ liệu synthetic |

Không import từ [scripts](../../scripts/README.md). Wrapper chạy trên Spark và host chỉ điều phối tham số; application logic ở package này. SCD2 và inventory ghi nhận lịch sử quan sát, không tái tạo sự kiện trước go-live. Chi tiết phạm vi đã kiểm chứng nằm ở [verification](../../docs/verification/README.md).
