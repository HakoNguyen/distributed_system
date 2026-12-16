# db/

SQL khởi tạo PostgreSQL 16. Mục cần đọc: `docs/db.md`.

- `product.sql`: danh mục NỀN (phiên bản 0, có `price`, `active`, `version`, vòng 9), nạp vào CẢ hai loại CSDL (mount
  thành `01-product.sql`). Thay đổi sau đó chỉ đi qua topic `catalog` (`docs/db.md` mục 1). Test nạp lại phần `INSERT`
  của file này mỗi test (`tests/conftest.py`).
- `branch.sql`: `inventory`, `stock_movement` (`unit_price`, có khi và chỉ khi SALE, vòng 9), `outbox`, `relay_status`,
  `handoff_rejected` (vòng 6) (mount vào `branch_db` thành `02-schema.sql`).
- `replica.sql`: `node_status` (cột `recovering`, vòng 6; `catalog_version`, vòng 9), `inventory_snapshot` (vòng 9: không
  có khoá ngoại tới `product`), `event_log` (`unit_price`, vòng 9), `sink_stats`, `sync_peer`, `peer_view` (vòng 5),
  `handoff` (vòng 6; `unit_price`, vòng 9), `dead_letter` (vòng 8)
  (mount vào `replica_db`).
- Vòng 7: `replication.sh` (mount vào `branch_db` thành `03-replication.sh`: role `replicator`, dòng `pg_hba`
  replication), `pg-start.sh` (lệnh khởi động của `branch_db` và `branch_db_standby`: thoát nếu có `minigo.fenced`,
  `pg_basebackup -R` khi thư mục trống và có `PG_PRIMARY_HOST`, rồi `docker-entrypoint.sh postgres -c wal_keep_size=256MB`).
  Chế độ đồng bộ đặt bằng `ALTER SYSTEM` (`scripts/db.sh`), không nằm trong file nào ở đây. `docs/db.md` mục 2.
- Postgres chỉ chạy các file này khi volume trống. Sửa xong phải `make reset` trên mọi máy.
- Không có migrate.py: demo dựng lại từ đầu được, không cần nâng cấp dữ liệu cũ.
- Vòng 10 (điều chuyển, PT-16): `branch.sql`: `inventory.transfer_out_total`, `transfer_in_total`; `move_type` thêm
  TRANSFER_OUT, TRANSFER_IN (CHECK giá giữ: chỉ SALE có giá); bảng `transfer` (phiếu liên quan chi nhánh, cũng là outbox
  của bước, `published_at`). `replica.sql`: `inventory_snapshot` thêm hai bộ đếm (không nằm trong dấu vân tay), bảng
  `transfer_snapshot`. Cả hai: `topic_progress` (`CREATE TABLE IF NOT EXISTS`: CSDL test chứa cả hai schema, tên bảng
  không được trùng, nên bảng phiếu ở bản sao tên khác).
- Vòng 12: `branch.sql` bảng `stock_request` (yêu cầu thêm hàng, outbox của bước gửi), `transfer.stock_request_id`;
  `replica.sql` bảng `stock_request_snapshot`, `transfer_snapshot.stock_request_id`; `reason` cả hai thêm `rejected`.

Quy tắc chung xem CLAUDE.md ở gốc repo.
