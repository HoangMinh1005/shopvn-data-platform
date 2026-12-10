# Kiểm thử

133 unit/reference tests: business rules, contracts, runtime paths, import boundaries, exact Decimal reconciliation, Airflow callbacks/finalizer, inventory cutoff, SFTP/marketplace, Logistics HTTP/denominators và simulated order contract. Spark suites có 4 base + 15 temporal + 10 marketplace cases trên engine thật, tách khỏi host pytest. S1 còn có 3 clock checks dùng actual Pendulum trong container Airflow; đây là bằng chứng riêng, không gộp như unit host.

## Unit / CI

```powershell
python -m pip install -r requirements-preparation.txt
python -m pip install --no-deps -e .
python -m pytest -q
ruff check scripts src tests dags
python scripts/check_repository.py
```

## Spark integration — fixture tổng hợp

```powershell
docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml run --rm --no-deps spark --master "local[2]" --driver-memory 1g /workspace/tests/integration/direct_layers_spark.py
```

Suite dùng các hàm application thật: normalizing PostgreSQL boolean, reject invalid encoding/source total, fractional discount remainder, zero-quantity lines, refunded-only amount và FIN02. Không ghi vào bảng nghiệp vụ.

```powershell
docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml run --rm --no-deps spark --master "local[2]" --driver-memory 1g /workspace/tests/integration/stage1_temporal_spark.py
Get-Content -Raw tests/integration/airflow_time_runtime.py | docker compose --project-name shopvn-ops --env-file .env -f infra/platform/airflow/compose.yml exec -T airflow-scheduler python -
```

Temporal tests dùng namespace shopvn.stage1_tests: versions thay đổi/không đổi, replay/stale/same-clock conflict, overlap/missing lookups, day-boundaries, dated fact joins, late/EOD conflict và immutable policy. Clock tests không ghi metadata/source.

## Replay snapshot đã lưu

```powershell
python tests/integration/verify_direct_replay.py
```

Đọc snapshot trong runtime/direct/latest-snapshot.json, chạy toàn bộ Bronze/Silver/Gold thành candidate riêng rồi query Trino. So sánh count/amount và snapshot certified mart trước/sau để chứng minh không publish trong bài test này. Không cần PostgreSQL nguồn hoạt động; đây là replay dữ liệu đã lưu, không phải fresh extraction. Có thể truyền --snapshot-id.

Chặng 1 yêu cầu manifest contract 2 đủ 9 bảng. Không apply Finance snapshot cũ hơn observation watermark của customer/product: lấy source snapshot mới để restate, không rollback dimension. Runner `verify_stage1_replays.py` chạy 3 fresh processes trên cùng latest full snapshot; chạy ngay sau Finance test, trước lần inventory observation mới advance watermark.

`python tests/integration/verify_actual_eod_replay.py` chỉ chạy sau actual scheduled EOD success: dùng capture đã lưu, không fake timestamp và không re-extract. Sau đó `python scripts/verification/export_stage1_verification.py` xuất aggregate evidence khi tất cả gates pass.

## Airflow end-to-end

```powershell
python scripts/verification/verify_airflow.py --business-date 2026-06-30
```

Cần PostgreSQL nguồn và core/ops đang hoạt động. Negative test phải đi qua extract/transform thành công rồi fail đúng validate_candidate; lỗi nguồn không được tính thay cho DQ failure injection. Test tiếp theo fail DQ một lần, retry thành công, publish/post-check và resolve alerts.

## Phạm vi

S2 runners và negative tests:

```powershell
docker compose --project-name shopvn-readiness --env-file .env -f infra/platform/spike/compose.yml run --rm --no-deps spark --master "local[2]" --driver-memory 1g /workspace/tests/integration/marketplace_spark.py
python tests/integration/verify_marketplace_airflow.py
python tests/integration/verify_stage2_replays.py
python tests/integration/verify_marketplace_final.py
```

Spark fixtures dùng shopvn.stage2_tests với table destinations được inject: replacement bỏ dòng/empty/missing giữ bản cũ, source-aware schema evolution, seed channel bền vững, source namespace/AOV/null-vs-zero, candidate/parent/reference mutation, partial publish/retry và same-candidate no-op. Late timing dùng FakeSFTP/mock clock, không sửa source thật. Actual DAG test dùng restored SFTP và source SQL reference; 3 fresh-process candidates không publish. Direct verifier chỉ kiểm tra resolve alerts của đúng run test, không yêu cầu xóa unrelated marketplace incomplete warnings.

Các runner storage/direct trước đó đã kiểm tra 3 fresh Spark processes và persistence qua restart. CI chạy unit/reference, package build, lint và Compose validation; chưa tự dựng full stack hoặc nguồn thật. [Evidence](../docs/verification/README.md) ghi rõ phần đã chạy.

Fixtures chỉ chứa dữ liệu tổng hợp. Không commit CSV nguồn, HMAC key, passwords hoặc runtime logs. Kafka duplicate/late-event tests và source event-time history không thuộc các kiểm thử chặng 1.

## Kiểm chứng local S3 đến S6

Sau khi triển khai theo [runbook](../docs/runbooks/stages3-6-local.md), dùng các verifier trong `tests/integration/`:

- `verify_stage3_replays.py <capture-folder>`: 3 process và một negative test, không gọi lại API, assert certified snapshot không đổi.
- `verify_subject_publication.py <capture-folder> <subject-release-folder>`: đối soát Trino trên snapshot kiểm chứng 30/06 và mart đã xuất; kỳ vọng tham chiếu không áp cho nguồn mới đã thay đổi.
- `verify_stage4_replays.py <subject-release-folder>`: 3 candidate replays, assert pinned refs, counts, published snapshot IDs.
- `verify_streaming.py`: replay có chủ đích 2 lần fixture lịch sử. Test giả định topic chỉ có kịch bản gốc 100 đơn; không chạy trên topic hiện chứa kịch bản 128.000 đơn, không reset checkpoint/volume đang bàn giao để chạy test này. Các phép kiểm tra tải và no-input restart mới có evidence riêng.
- `verify_superset.py`: xác thực local, chạy các chart, kiểm tra lọc ngày, ACL âm/dương và export không có secret. Không phải nghiệm thu bằng browser/người dùng không-admin.

## Portal local: browser và ngân sách một giây

Chạy portal và các dịch vụ phụ thuộc theo [runbook S7](../docs/runbooks/stage7-mvp-local.md), đợi warmup trang mặc định hoàn tất, rồi chạy `node tests/integration/portal_browser.cjs` với Playwright. Nếu dùng bản Playwright hoặc Edge cài sẵn, đặt `PLAYWRIGHT_MODULE` và `BROWSER_BIN` trỏ vào thư viện và trình duyệt tương ứng.

- Đặt `SHOPVN_VERIFY_SPEED=1` để áp ngân sách <1.000 ms cho các thao tác đo được. Đồng hồ tính từ lúc dispatch chọn trang đến khi bảng đã có dòng và qua hai animation frame; Vận hành dùng panel thay cho bảng. Một ca Finance đo từ thao tác Áp dụng.
- Đặt `SHOPVN_VERIFY_CHANNEL_LOAD=1` khi đã nạp kịch bản 128.000 đơn vào kỳ mặc định của portal. Test xác minh tổng trên trang, đồ thị và phân trang. Đối soát đúng seed được ghi riêng trong [evidence tải](../docs/verification/streaming-channel-load.json); browser không ghi dữ liệu.
- Kết quả, số đo và ảnh QA nằm tại `runtime/s7/browser/` (không vào Git). Đây là phép đo máy local, không phải SLA chung cho query chưa cache, máy chưa khởi động hoặc tải đồng thời.
