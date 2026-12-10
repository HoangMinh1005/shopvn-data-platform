# Công cụ repository và CLI wrappers

Application logic nằm trong [src/shopvn](../src/shopvn/README.md). Không import scripts từ application.

| Thư mục | Vai trò |
|---|---|
| `bootstrap/` | Tạo cấu hình local, pin SFTP, chuẩn bị image artifacts/connector |
| `jobs/` | Entry point Spark-submit và exporter được Airflow/Compose gọi |
| `simulation/` | Chạy kịch bản Kafka có giới hạn, hoặc xuất event v1 cho replay |
| `verification/` | Read-only profiling/retention review, rehearsals, smoke tests và export evidence |
| `check_repository.py` | Lệnh kiểm tra repo độc lập, giữ nguyên đường dẫn quen dùng trong CI |
| `legacy/` | Tham chiếu lịch sử; không là dependency runtime |

Cài package trước khi chạy tool: python -m pip install --no-deps -e . (hoặc uv pip install theo [hướng dẫn](../docs/architecture/code-structure.md)). Scripts verification có thể tạo test runs/candidate tables; không chạy tùy tiện trong production. Generator ERD cũ đã bỏ, xem [lịch sử](legacy/README.md).

[Runtime evidence](../docs/verification/README.md), [Airflow runbook](../infra/platform/airflow/README.md), [spike runbook](../infra/platform/spike/README.md).
