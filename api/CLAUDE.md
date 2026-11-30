# api/

Một image, bốn tiến trình (`infra/compose.yml`). Mục cần đọc: `docs/api.md`, `docs/db.md`.

- `main.py`: tạo app theo `ROLE`. `branch`: gắn `routers/branch.py`, tạo tồn ban đầu, chạy luồng heartbeat và luồng
  phục hồi (`workers/recovery.py`, vòng 6); `psycopg.OperationalError` (mất CSDL, kết nối đứt, pool hết chờ) thành 503
  `db_unavailable` (vòng 7: lượt bán đứt lúc chuyển primary là "chưa rõ", POS giữ `request_id`).
  `replica`: gắn `routers/replica.py` và header `X-Served-By`.
- `routers/<role>.py`: mỏng, gọi một hàm trong `services/<role>.py`.
- `services/branch.py`: tồn, sổ cái, outbox; ghi hộ (vòng 6, PT-14): trạng thái `recovery` (ONLINE / RECOVERING, trong
  bộ nhớ), `require_online` (router gọi trước bán, nhập: 503 `branch_recovering`), `next_recovery_state` (hàm thuần),
  `collect_handoffs`, `apply_handoffs` (qua `change_stock`), `recovery_once(pull, ack, replicas)` (bắt mọi lỗi);
  vòng 7: `db_status` (một câu SELECT: vai trò, `synchronous_standby_names`, `pg_stat_replication`, timeline) qua hàm thuần
  `summarize_db`, trả trong `/api/status` trường `db`.
  `services/replica.py`: `apply_event`, heartbeat, truy vấn dashboard; ghi hộ `store_handoff`, `query_handoff`,
  `record_handoff_ack`; vòng 8: `handle_message` (sink gọi với bytes thô: JSON lỗi, sai dạng `MovementEvent`, CSDL từ
  chối vĩnh viễn thì `record_dead_letter`; lỗi CSDL tạm thời, lỗi code thì ném ra).
- `workers/relay.py` (`python -m workers.relay`), `workers/sink.py` (`python -m workers.sink`) chạy thành container
  riêng (sink vòng 8: lỗi CSDL tạm thời thì `seek` về đúng offset, chờ 1 giây, đọc lại; `session.timeout.ms=10000`); `workers/heartbeat.py` là luồng nền trong `branch_api`; `workers/gossip.py` (gossip với bản sao khác, đối
  soát với chi nhánh khi mất broker, `view_loop` kéo góc nhìn của bản sao khác cho bộ phát hiện lỗi) là luồng nền
  trong `replica_api`; `workers/recovery.py` (vòng 6) là luồng nền trong `branch_api`: mỗi 2 giây kéo
  `GET /api/handoff` của mọi bản sao song song, gọi `recovery_once`, ack sau khi đã commit. Luật merge snapshot duy
  nhất: `merge_cells`. Trạng thái chi nhánh: `branch_state`, `majority_state` (PT-13).
- `common/db.py`: pool có `check=ConnectionPool.check_connection` (vòng 7): kết nối tới primary cũ đã chết bị thay
  lúc lấy ra. relay, sink chạm `/tmp/alive` mỗi lượt vòng lặp cho healthcheck (`infra/compose.yml`).
- Vòng 9 (danh mục, giá, PT-15): `workers/catalog.py` là luồng nền trong CẢ `branch_api` và `replica_api` (`catalog_loop`:
  `assign` phân hoạch 0 của topic `catalog` từ offset `max(product.version)` trong CSDL, không commit offset; mỗi thông
  điệp gọi `services.<role>.apply_catalog(record, offset + 1)`; lỗi CSDL thì đọc lại từ phiên bản trong CSDL; `state`
  mỗi 5 giây theo watermark) và chứa `send` (producer, `acks=all`) mà `PUT /api/catalog/{id}` gọi qua
  `replica.publish_catalog(product_id, change, send)` (không ghi CSDL; broker lỗi thì 503 `catalog_unavailable`).
  `services/branch.py`: `apply_catalog` (mặt hàng mới: tồn 0 + INIT qua outbox), `catalog_version`; `_change_stock` đọc
  `price`, `active` trong cùng transaction (409 `product_discontinued`), ghi `unit_price`; ghi hộ áp lại truyền
  `unit_price` của lượt ghi hộ vào `change_stock`. `services/replica.py`: `apply_catalog`, `catalog_version(conn)`,
  `query_catalog`, `query_revenue` (từ `event_log`, ngày theo `node_time` ở `REVENUE_TZ`); `store_handoff` chốt giá theo
  `product` của bản sao. Router ghép `catalog.status(version)` vào `/api/status` (chi nhánh) và digest (bản sao).
- Trong container, `api/` nằm ở `/app`, cạnh `common/`, `web/`, `tre.sh`. Import theo dạng
  `from common.config import ...`, `from services import branch`.

Quy tắc chung xem CLAUDE.md ở gốc repo.
