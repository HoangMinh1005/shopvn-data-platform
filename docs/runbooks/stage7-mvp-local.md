# Vận hành và demo MVP local

Portal dùng dữ liệu đã công bố trong Trino và trạng thái audit từ bộ giám sát. Không nhập dữ liệu, kích hoạt DAG, sửa dòng nguồn hoặc cấp quyền quản trị qua portal. Dùng Airflow cho thao tác vận hành, Superset cho truy vấn và biểu đồ chuyên sâu; portal chỉ bind loopback.

## Khởi động

1. Dùng cấu hình/secrets hiện có. Nếu dựng từ checkout mới, theo [core](../../infra/platform/spike/README.md), [Airflow và giám sát](../../infra/platform/airflow/README.md) và [ba nguồn](../../infra/sources/README.md). Không dùng script reset/restore trên volume nguồn đang hoạt động. Chỉ dùng reader cho nguồn; HMAC và ngày go-live phải giữ nguyên giữa các lần dựng.
2. Kiểm tra Trino cổng 18080, exporter cổng 19108, Airflow cổng 18081. Xem [runbook S3–S6](stages3-6-local.md) để bật Kafka/Superset. Chạy các luồng nguồn trước lần refresh subject marts đầu tiên; không dùng một ứng viên chưa qua DQ để nuôi portal.
3. Trigger `shopvn_subject_marts` trong Airflow sau khi Direct, Marketplace và Inventory đã publish. DAG chạy 06:30 giờ Việt Nam, dùng pool Spark chung và snapshot input đã pin. Nó có thể refresh dữ liệu cũ; thành công của DAG này không chứng minh các nguồn đã có D−1. Nếu chưa có EOD đủ điều kiện, phần EOD để trống.
4. Cài package bằng `python -m pip install --no-deps -e .` (nếu dùng môi trường uv không có pip: `uv pip install --no-deps -e .`) rồi chạy `python -m shopvn.portal` trong môi trường đó. Mở [portal](http://127.0.0.1:18110). Tắt tiến trình portal bằng Ctrl+C; dữ liệu và các container không bị xóa.

## Demo 5 phút

1. **Finance:** chọn 30/06/2026, kênh Web. Chỉ ra FIN02, cách đổi bộ lọc, CSV trang hiện tại. Reset phạm vi để thấy FIN05 là số đối tác báo cáo, không cộng với FIN02; chỉ so tiền hàng trên biểu đồ và đọc số ngày có dữ liệu. Mở Settlement để xem T+15 là dự kiến.
2. **Giao vận:** chọn ngày đã nghiệm thu, xem shipment tìm thấy/không tìm thấy và các mẫu số. Không tính đơn API không tìm thấy thành đơn giao lỗi.
3. **Khách hàng / Sản phẩm / Tồn kho:** xem voucher, lịch sử thành viên quan sát, điểm đánh giá direct theo danh mục và kênh, bán dưới giá vốn, tồn hiện tại và EOD. Chọn tháng 6 ở EOD để thấy khoảng trống giữ nguyên. Xem độ trễ cutoff ở dòng EOD hợp lệ.
4. **Mô phỏng / Vận hành:** xem phạm vi ngày có đơn mô phỏng, ngày đỉnh, đơn hoàn tất, tiền hàng/đơn và số event trùng/xung đột. Ô chất lượng đếm tích lũy toàn luồng, không chịu bộ lọc ngày. Xem heartbeat, độ phủ, thời điểm kết thúc, đối soát và SLA trước 08:00. Một run manual tháng 6 không làm SLA hiện tại chuyển sang đạt.

## Hiệu năng và phạm vi hiển thị

Portal làm nóng trang mặc định bằng hai worker, ưu tiên các phân hệ chính. Sau khi nạp, bảng đọc từ cache RAM giới hạn 128 kết quả; lần lọc mới vẫn truy vấn Trino. Cache làm mới mặc định khoảng hai phút; bản cache cũ tối đa năm phút khi đang đọc lại hoặc Trino tạm lỗi, có cảnh báo và giờ đọc bản công bố. Trang Vận hành không dùng cache này. Giờ công bố dữ liệu và SLA nguồn không thay đổi. Nếu vừa restart hoặc dữ liệu đang chạy lại, hiệu năng của cache miss phụ thuộc Trino.

Bảng mặc định chỉ hiện các cột cần đọc thường xuyên. Mở **Phạm vi và dấu thời gian** để xem thiếu dữ liệu, thời điểm quan sát và công bố; **Thêm cột** để xem các cột chi tiết. CSV vẫn chứa mọi cột của trang đang xem.

Để chạy lại tuần mô phỏng, bật broker và tải connector theo [runbook S3–S6](stages3-6-local.md). Không chạy song song với consumer đang dùng cùng checkpoint. Ví dụ:

```powershell
python scripts/simulation/run_simulation.py --profile weekly --seed 20261210 --anchor 2026-12-10T12:00:00+07:00
```

Anchor phải có múi giờ và không ở tương lai. Dùng cùng seed **và** anchor để replay cố ý; dùng seed chưa dùng cho kịch bản mới. Lệnh thêm event vào topic mô phỏng hiện có và giữ nguyên checkpoint, không reset dữ liệu. Tuần ví dụ có 631 đơn tạo, một đơn conflict bị loại, còn 630 đơn hoàn tất.

## Xử lý sự cố

| Tình huống | Kiểm tra và hành động | Tiêu chí khép sự cố |
|---|---|---|
| DQ hoặc lệch tiền | Xem task validate và audit; giữ nguyên analytics đã chứng nhận. Đối chiếu snapshot và phạm vi trực tiếp, sửa connector/quy tắc có duyệt, rerun đúng ngày | Gate pass, delta = 0, bảng published khớp nguồn và alert được xử lý |
| SFTP thiếu/sai checksum | Kiểm tra manifest và số file theo đối tác/ngày; xin file/manifest đúng từ owner nguồn. Không bypass checksum hoặc lấy 0 cho file thiếu | Verified đúng scope; dashboard có coverage đầy đủ; nếu vẫn thiếu giữ cảnh báo |
| Logistics chậm/HTTP lỗi | Xem capture, attempts và audit; phân biệt 429/timeout với not_found. Chạy lại theo từng ngày và dưới 25.000 đơn; không tăng tốc vượt giới hạn nguồn | Tổng success + not_found bằng số đơn nguồn, transport_failed = 0, verify task pass |
| EOD trễ hoặc không có | Xem timezone, độ trễ scheduler và record quan sát; giữ nguyên current stock và EOD trước đó. Không backfill June hoặc chụp lại vào ban ngày rồi gắn nhãn EOD | Theo dõi lần cutoff hợp lệ tiếp theo, ghi nhận khoảng trống |
| Trino hoặc exporter mất kết nối | Xem container health, alert, heartbeat; giữ nguyên published data, khởi động lại đúng service sau khi xác định lỗi | Query allowlist chạy lại, heartbeat mới, số liệu kỳ cũ không thay đổi ngoài công bố hợp lệ |

## Diễn tập deploy, khôi phục và retention

Chỉ chạy một bài diễn tập trên mỗi máy vì test dùng các cổng 28080/29000. Không chạy đồng thời nhiều Spark writer trên máy giới hạn RAM. `python scripts/verification/s7_isolated_drill.py --stamp local01 --load --restore` dùng image đã build, khởi tạo catalog và object store riêng, replay ba tiến trình, thử tải core ×3, sao lưu **fixture** và dựng lại fixture sang volume khác. Chọn stamp mới cho mỗi lượt. Thêm `--build` để tải artifact, đối chiếu hash với lock và build lại. Workflow CI dùng cùng script trên runner tách biệt. Test lưu log/kết quả ở `runtime/s7/isolated`; không xóa volumes khi kết thúc.

Rollback code bằng phiên bản đã kiểm chứng trên nhánh triển khai. Với dữ liệu, dừng writer được phép, giữ snapshot đang đọc, xác nhận phiên bản/nguồn trước khi republish; không revert một bảng tách rời khi báo cáo phụ thuộc nhiều bảng. Restore production phải có kế hoạch giữ cặp catalog–MinIO nhất quán, Airflow/ops, Superset, checkpoints, manifest, HMAC và secrets được mã hóa/phân quyền, cùng kết quả count/sum/key sau restore. Bài fixture không thay thế bài này.

`python scripts/verification/retention_s7.py --aggregate-only` chỉ tìm ứng viên để review. Mốc 30 ngày cho log/candidate và 90 ngày cho landing là đề xuất review, không phải quyền xóa. Trước khi bật lịch, phải kiểm tra reference Iceberg, khả năng replay/restore và thời hạn giữ bản backup; không xóa object Iceberg trực tiếp bằng MinIO.
