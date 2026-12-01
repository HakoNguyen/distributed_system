# API và giao tiếp giữa các tiến trình

Các kênh giao tiếp:

| Kênh | Từ → tới | Kiểu |
|---|---|---|
| HTTP qua nginx | Trình duyệt → nginx của một node bất kỳ (cổng vào, vòng 5) → bản sao, chi nhánh | Đồng bộ, yêu cầu–phản hồi; cổng không trả lời thì trang tự gọi cổng kế tiếp (`GATEWAYS`) |
| Heartbeat HTTP | `branch_api` → `/api/heartbeat` của MỌI bản sao, mỗi 5 giây | Đồng bộ, không qua broker |
| Sự kiện Redpanda | `relay` → topic `inventory.movement` → mỗi `sink` | Bất đồng bộ, bền, at-least-once |
| Danh mục Redpanda | `replica_api` (nhận `PUT /api/catalog/{product_id}` từ dashboard) → topic compacted `catalog` → luồng `catalog_loop` trong MỌI `branch_api` và `replica_api` (vòng 9, PT-15) | Bất đồng bộ, bền; áp lũy đẳng theo phiên bản = offset + 1 |
| Điều chuyển Redpanda | `replica_api` (nhận tạo, huỷ phiếu từ dashboard) và `relay` mỗi chi nhánh (bước xuất, huỷ, nhận của chính nó) → topic `transfer` → `catalog_loop` trong MỌI `branch_api`, `replica_api` (vòng 10, PT-16) | Bất đồng bộ, bền, at-least-once; áp chỉ đi tới, lũy đẳng |
| Gossip HTTP | `replica_api` → `/api/digest`, `/api/snapshot` của các bản sao khác, mỗi 10 giây | Đồng bộ, chỉ kéo; timeout 2 giây |
| Đối soát HTTP | `replica_api` → `/api/snapshot` của chi nhánh còn sống, chỉ khi mất broker quá 15 giây | Đồng bộ, chỉ đọc (PT-07); timeout 2 giây |
| Góc nhìn HTTP | `replica_api` → `/api/views` của các bản sao khác, mỗi 5 giây (vòng 5, PT-13) | Đồng bộ, chỉ kéo; timeout 2 giây |
| Ghi hộ HTTP | POS → nginx → `/replica/<X>/api/handoff` khi chi nhánh OFFLINE (vòng 6, PT-14) | Đồng bộ; chống trùng bằng `request_id` |
| Phục hồi HTTP | `branch_api` (`recovery_loop`) → `GET /api/handoff`, `POST /api/handoff/ack` của MỌI bản sao, mỗi 2 giây | Đồng bộ, chi nhánh tự kéo (PT-07); timeout 2 giây; ack sau khi commit |

Tài liệu tự sinh: `http://localhost:8001/docs` (chi nhánh), `http://localhost:8000/docs` (bản sao).

## 1. Chi nhánh (`ROLE=branch`, cổng 8001)

| Phương thức | Đường dẫn | Việc làm |
|---|---|---|
| GET | `/` | Màn hình POS (`web/pos.html`) |
| GET | `/health` | Kiểm tra sống, có chạm CSDL |
| GET | `/api/info` | `branch_id`, `branch_name`, tên các bản sao |
| GET | `/api/inventory` | Tồn của chi nhánh, kèm `version`; vòng 9 thêm `price` (giá hiện tại theo danh mục của chi nhánh, đồng), `active` (`false` = ngừng bán) |
| GET | `/api/status` | Số sự kiện chờ trong outbox, `sync_stuck`, `relay`, RTT và tình trạng tới từng bản sao |
| GET | `/api/snapshot` | Tồn kèm biến động mới nhất từng mã, đọc trong một câu lệnh: `{branch_id, cells: [{product_id, qty_on_hand, last_movement, node_time}]}`. Bản sao gọi khi đối soát; chỉ đọc |
| GET | `/api/movement/{movement_id}` | Một dòng sổ cái kèm lúc relay gửi xong: `{branch_id, movement_id, product_id, move_type, qty_delta, qty_after, node_time, sent_at}` (`node_time` = giờ chi nhánh ghi biến động; `sent_at` = `outbox.sent_at`, NULL = chưa gửi). Dashboard gọi qua `/cn<N>/` để truy vết (vòng 4); chỉ đọc (PT-07) |
| POST | `/api/sale` | Bán. Body: `{product_id, qty, version?, request_id?}` |
| POST | `/api/receipt` | Nhập, cùng body |
| POST | `/api/sale/random?count=20` | Bán nhanh `count` đơn ngẫu nhiên (dùng khi demo) |
| GET | `/api/transfer` | Phiếu điều chuyển liên quan chi nhánh này (vòng 10), 50 phiếu mới nhất theo `seen_at`: `[{transfer_id, from_branch, to_branch, product_id, name, qty, status, reason, expire_s, seen_at, movement_id, published_at}]`. Chỉ đọc |
| POST | `/api/transfer/{transfer_id}/ship` | CN nguồn xuất hàng (vòng 10, PT-16). Không có body. Trả `{transfer_id, status: "SHIPPED", movement_id, product_id, qty_on_hand}`; gửi lại trả kết quả cũ kèm `replayed: true` |
| POST | `/api/transfer/{transfer_id}/receive` | CN đích nhận hàng. Trả `{transfer_id, status: "RECEIVED", movement_id, product_id, qty_on_hand}`; gửi lại kèm `replayed: true` |

`/api/sale`, `/api/receipt` trả `{movement_id, product_id, qty_on_hand, version, elapsed_ms}`; gửi lại cùng
`request_id` thì trả kết quả cũ kèm `replayed: true`. Vòng 9: `/api/sale` thêm `unit_price` (giá lúc bán, đọc từ
`product` của chính chi nhánh trong cùng transaction) và `amount` (= `qty × unit_price`); gửi lại trả đúng giá lần đầu.
`/api/receipt` không có giá.

Snapshot (`/api/snapshot`) và mọi sự kiện mang thêm `transfer_out_total`, `transfer_in_total` của từng mã (vòng 10).
Xuất, nhận cũng qua `require_online`: đang RECOVERING thì 503 `branch_recovering`. Xuất, nhận ghi CSDL của chính chi nhánh
trong MỘT transaction, không gọi mạng (PT-01); bước đó lên topic `transfer` qua relay.

`/api/status` có `catalog` (vòng 9, PT-15): `{version, last_ok_at, failing_since, last_error}`. `version` =
`max(product.version)` (0 = danh mục nền); `last_ok_at` = lần cuối consumer danh mục hỏi được broker; `failing_since`
= lỗi đầu tiên của đợt lỗi hiện tại (NULL = đang đọc được). POS hiện "Danh mục phiên bản N" và cảnh báo P-12.

`/api/status` có `relay: {last_ok_at, failing_since, last_error}` (bảng `relay_status`): `failing_since` khác NULL
thì POS hiện "Gửi lên Redpanda: lỗi từ HH:MM:SS".

`/api/status` có `recovery` (vòng 6, PT-14): `{state, since, pending, applied, rejected, incomplete, unreachable,
last_run_at, last_error, rejected_items}`. `state` ∈ `ONLINE`, `RECOVERING`; `since` = lúc vào trạng thái đó;
`pending` = số lượt ghi hộ còn chờ ở lần kéo gần nhất; `applied`, `rejected` = số lượt đã áp, đã từ chối từ khi
`branch_api` khởi động; `incomplete` = đã tự ONLINE vì hết 60 giây mà còn bản sao không gọi được; `unreachable` = tên
các bản sao không gọi được ở lần kéo gần nhất; `last_run_at`, `last_error` = lần chạy gần nhất của `recovery_loop` và
lỗi của lần đó (NULL = chạy được); `rejected_items` = 20 dòng `handoff_rejected` mới nhất (`request_id`,
`product_id`, `qty`, `reason`, `qty_on_hand`, `rejected_at`).

`/api/status` có `db` (vòng 7, PT-12): CSDL mà `branch_api` đang nối (primary hiện tại, qua chuỗi nhiều host),
đọc bằng một câu `SELECT` (`pg_is_in_recovery()`, `synchronous_standby_names`, `pg_stat_replication`,
`pg_control_checkpoint()`): `{role, sync_mode, standby: {connected, state, lag_bytes}, timeline}`. `role` ∈ `primary`,
`standby`; `sync_mode` ∈ `sync` (`synchronous_standby_names` khác rỗng), `async`; `standby.connected` = có standby
đang `streaming`; `state` = trạng thái WAL sender (`streaming`, `catchup`, …; `null` = không có standby nào nối);
`lag_bytes` = WAL standby chưa áp (`null` khi không có); `timeline` tăng 1 sau mỗi lần promote. Không có standby
`streaming` thì POS (P-11) và dashboard (D-21) cảnh báo.

| Mã lỗi | Khi nào |
|---|---|
| 503 `db_unavailable` | Mọi endpoint của chi nhánh khi không nối được CSDL hoặc kết nối đứt giữa chừng (`psycopg.OperationalError`), ví dụ lúc primary chết, trước khi promote (vòng 7). Lượt bán đứt lúc COMMIT có thể đã ghi: chưa rõ, POS giữ `request_id` và gửi lại (PT-08) |
| 404 `product_not_found` | Không có mã hàng |
| 404 `movement_not_found` | `/api/movement/{movement_id}`: không có biến động đó ở chi nhánh này |
| 409 `version_conflict` | Gửi `version` mà tồn đã bị sửa; kèm `current_version` |
| 422 `insufficient_stock` | Bán quá tồn; kèm `qty_on_hand` |
| 409 `product_discontinued` | `/api/sale` mặt hàng đã ngừng bán (`active = false` trong danh mục của chi nhánh, vòng 9). Không ghi gì. Nhập hàng vẫn được |
| 503 `branch_recovering` | `/api/sale`, `/api/receipt`, `/api/sale/random`, `/api/transfer/{id}/ship`, `/api/transfer/{id}/receive` (vòng 10) khi chi nhánh đang RECOVERING (vòng 6), hoặc `recovery_loop` chưa chạy trong 10 giây gần nhất (`stale: true`); kèm `stale`. Không ghi gì; lời gọi đọc vẫn được |
| 404 `transfer_not_found` | `/api/transfer/{id}/ship`, `/receive`: chi nhánh chưa nhận phiếu này từ topic (vòng 10) |
| 409 `transfer_not_shippable` | `/ship`: chi nhánh này không phải CN nguồn, hoặc phiếu đã CANCELLED; kèm `status`. Không ghi gì |
| 409 `transfer_not_receivable` | `/receive`: không phải CN đích, hoặc chi nhánh chưa biết phiếu đã xuất (còn REQUESTED: hàng tới trước tin, chờ có mạng), hoặc phiếu đã CANCELLED; kèm `status`. Không ghi gì |
| 422 `insufficient_stock` (xuất) | `/ship`: tồn không đủ để xuất; kèm `qty_on_hand`. Phiếu vẫn REQUESTED |

## 2. Bản sao trung tâm (`ROLE=replica`, cổng 8000)

Mọi phản hồi có header `X-Served-By: replica-<X>`.

| Phương thức | Đường dẫn | Việc làm |
|---|---|---|
| GET | `/` | Dashboard (`web/dashboard.html`) |
| GET | `/health` | Kiểm tra sống |
| POST | `/api/heartbeat` | Nhận heartbeat. Body: `{branch_id, branch_name, node_time_ms, outbox_backlog, rtt_ms, branch_url, recovering, catalog_version}` (`branch_url` phải bắt đầu bằng `http://` hoặc `https://`; `recovering` mặc định `false`, vòng 6; `catalog_version` = phiên bản danh mục chi nhánh đang dùng, vòng 9) |
| POST | `/api/handoff` | Ghi hộ một lượt bán cho chi nhánh đang OFFLINE (vòng 6, PT-14). Body: `{branch_id, product_id, qty, request_id}` (`qty` 1–1000, `request_id` bắt buộc). Trả `{node, handoff_id, branch_id, product_id, qty, unit_price, status, qty_on_hand}` (`qty_on_hand` = tồn tạm tính sau lượt này; `unit_price` = giá trong danh mục của bản sao này lúc nhận, vòng 9); gửi lại cùng `request_id` trả lượt cũ kèm `replayed: true` |
| GET | `/api/handoff?branch_id=2` | Ghi hộ của một chi nhánh ở bản sao này: `{node, branch_id, accepting, counts: {pending, applied, rejected}, pending: [{handoff_id, request_id, product_id, qty, unit_price}], stock: [{product_id, name, unit, reorder_point, price, active, qty_on_hand, version}]}`. `accepting` = kết luận đa số của bản sao này là OFFLINE (còn nhận ghi hộ); `pending` xếp theo `handoff_id`; `stock` cùng dạng `/api/inventory` của chi nhánh, `qty_on_hand` = tồn tạm tính, `version` = null. Chi nhánh kéo khi phục hồi, POS đọc khi ghi hộ. Chỉ đọc |
| POST | `/api/handoff/ack` | Chi nhánh báo kết quả áp, sau khi đã commit. Body: `{branch_id, results: [{handoff_id, status, movement_id, reason}]}`, `status` ∈ `APPLIED`, `REJECTED`. Chỉ đổi lượt còn PENDING của đúng chi nhánh đó; trả `{node, updated}` |
| GET | `/api/overview` | Mọi thứ dashboard cần trong một lần gọi: `served_by`, `nodes`, `inventory`, `events`, `digest`; vòng 9 thêm `catalog` (như `/api/catalog`), `catalog_version` (`max(product.version)` của bản sao này), `revenue` (`{"2": {amount, sales}}`: doanh thu trong ngày theo chi nhánh từ `event_log` của bản sao này, `docs/db.md` mục 3); vòng 10 thêm `transfers` (như `/api/transfer`) |
| PUT | `/api/catalog/{product_id}` | Trụ sở thêm hoặc sửa một mặt hàng (vòng 9, PT-15). Body `CatalogChange`: `{name, unit, price, reorder_point, active}`, trạng thái ĐẦY ĐỦ (`price` số nguyên 0–100.000.000 đồng, không nhận số lẻ; `reorder_point` ≥ 0; `active` mặc định `true`). Bản sao đưa bản ghi lên topic `catalog` (`acks=all`, ngoài mọi transaction), **không** ghi CSDL của mình (consumer của nó áp như mọi node). Trả `{node, product_id, version}`, `version` = offset + 1. Lũy đẳng: nginx thử lại thì chỉ thêm một bản ghi cùng nội dung |
| GET | `/api/catalog` | Danh mục của bản sao này: `[{product_id, name, unit, reorder_point, price, active, version}]`. Chỉ đọc |
| PUT | `/api/transfer/{transfer_id}` | Trụ sở tạo phiếu điều chuyển (vòng 10, PT-16). `transfer_id` do dashboard sinh (chữ, số, `-`, `_`, 1–64 ký tự). Body `TransferRequest`: `{from_branch, to_branch, product_id, qty, expire_s}` (`from_branch ≠ to_branch`, `qty` 1–1000, `expire_s` 10–86400, mặc định 600; số nguyên). Bản sao đưa bản ghi `REQUESTED` lên topic `transfer` (`acks=all`, ngoài mọi transaction), **không** ghi CSDL. Trả `{node, transfer_id, offset}`. Lũy đẳng: nginx thử lại thì thêm một bản ghi cùng `transfer_id`, mọi node chỉ giữ bản đầu |
| POST | `/api/transfer/{transfer_id}/cancel` | Trụ sở yêu cầu huỷ phiếu chưa xuất. Bản sao kiểm phiếu trong `transfer_snapshot` của nó rồi đưa bản ghi `CANCEL_REQUESTED` lên topic; CN nguồn quyết (đã xuất thì bỏ qua lệnh). Trả `{node, transfer_id, offset}` |
| GET | `/api/transfer` | Phiếu điều chuyển bản sao này đã ghép từ topic: `[{transfer_id, from_branch, to_branch, product_id, name, qty, status, reason, cancel_requested, expire_s, requested_at, shipped_at, finished_at, age_s}]`, 100 phiếu mới nhất; `age_s` = giây từ bước gần nhất bản sao này thấy (đồng hồ bản sao). Chỉ đọc |
| GET | `/api/digest` | Dấu vân tay, tổng tồn, `last_movement_by_branch`, bộ đếm và trạng thái broker của sink, `sync_peers` |
| GET | `/api/snapshot` | Mọi ô của bảng tổng hợp, để bản sao khác gossip: `{node, cells: [{branch_id, product_id, qty_on_hand, last_movement, node_time}]}` |
| GET | `/api/views` | Góc nhìn của bản sao này về từng chi nhánh, để bản sao khác kết luận theo đa số (vòng 5, PT-13): `{node, branches: [{branch_id, state, seconds_since_seen}]}`, `state` ∈ `ONLINE`, `SUSPECT`, `OFFLINE` (ngưỡng ở `docs/spec.md` mục 4). Chỉ đọc |
| GET | `/api/trace?branch_id=2&movement_id=57&product_id=3` | Bản sao này biết sự kiện đó thế nào, để truy vết (vòng 4); xem dưới |
| GET | `/api/nodes`, `/api/inventory`, `/api/events?limit=30`, `/api/stats` | Từng phần của overview, để gọi bằng tay |

`/api/stats` (và `digest` trong `/api/digest`, `/api/overview`): `processed`, `duplicates`, `last_event_at`,
`broker_ok`, `broker_lost_at`, `lag`, `broker_checked_at`, `brokers_up` (cột `sink_stats`, `docs/db.md` mục 3);
vòng 8 thêm `dead_letters` (số thông điệp hỏng sink đã ghi vào `dead_letter`) và `last_dead_letter_at` (NULL = chưa có),
cho cảnh báo D-22.
`broker_ok = false` thì dashboard hiện "Đồng bộ dừng từ HH:MM:SS"; chi nhánh vẫn "còn sống" nếu heartbeat còn tới.
`brokers_up` (mảng mã broker sink thấy còn sống, NULL = không hỏi được) cho sơ đồ topology tô từng broker; dashboard
chỉ tính `brokers_up` của sink còn chạy và đang đọc được cụm (`broker_ok = true`), vì node bị cô lập nhận danh sách cũ
từ broker thiểu số của nó (`docs/spec.md` mục 6).

`sync_peers` (trong digest): các dòng `sync_peer` (`peer`, `channel`, `last_ok_at`, `failing_since`, `last_error`,
`cells_patched`), cho cột "Gossip" và dòng đồng bộ trên dashboard. `/api/inventory` (và `inventory` trong overview):
mỗi ô `by_branch[b]` có thêm `source` (`kafka`, `gossip`, `reconcile`; `reconcile` hiện chấm cam, chú thích "số đọc thẳng từ chi nhánh (đối soát)") và
`last_movement` (phiên bản của ô, để dashboard đọc đơn điệu).

`/api/nodes` (và `nodes` trong overview): mỗi chi nhánh có `alive` (góc nhìn của bản sao này không phải OFFLINE, như
trước vòng 5), `state` (góc nhìn của bản sao này), `views` (`{"A": "ONLINE", "B": null, "C": "OFFLINE"}`: góc nhìn của
từng bản sao cấu hình; `null` = chưa có hoặc cũ quá 15 giây) và `verdict` (kết luận theo đa số, PT-13). Dashboard tô
trạng thái chi nhánh theo `verdict`. Vòng 6 thêm `recovering` (chi nhánh tự báo trong heartbeat gần nhất): dashboard
ghi "Đang phục hồi" khi `recovering` và `verdict` khác OFFLINE.

Mã lỗi `/api/handoff` (vòng 6):

| Mã lỗi | Khi nào |
|---|---|
| 409 `product_discontinued` | Mặt hàng đã ngừng bán trong danh mục của bản sao này (vòng 9). Lượt đã nhận trước đó vẫn được chi nhánh áp |
| 404 `product_not_found` | Bản sao không có ô (chi nhánh, mã hàng) trong snapshot |
| 409 `branch_not_offline` | Kết luận đa số của bản sao này về chi nhánh không phải OFFLINE (PT-13): không ghi hộ |
| 422 `insufficient_stock` | Tồn tạm tính không đủ; kèm `qty_on_hand` (tồn tạm tính) |

Mã lỗi điều chuyển ở bản sao (vòng 10): `PUT /api/transfer/{id}`: 422 (body sai model: hai chi nhánh trùng nhau, số lẻ,
ngoài khoảng; `transfer_id` sai dạng), 404 `product_not_found` (mã hàng không có trong danh mục của bản sao này), 503
`transfer_unavailable` (broker không xác nhận trong 8 giây); `POST /api/transfer/{id}/cancel`: 404 `transfer_not_found`
(bản sao này chưa thấy phiếu), 409 `transfer_not_cancellable` kèm `status` (phiếu không còn REQUESTED: đã xuất thì không
huỷ được, K19), 503 `transfer_unavailable`.

`/api/inventory` (và `inventory` trong overview), vòng 10: mỗi mã thêm `in_transit` (hàng đang đi đường của mã đó:
Σ`transfer_out_total` − Σ`transfer_in_total` các ô); `total` = Σ tồn tại chi nhánh + `in_transit` (tồn toàn chuỗi, PT-16).

Mã lỗi `PUT /api/catalog/{product_id}` (vòng 9): 422 (body sai model, kể cả giá lẻ, giá âm, tên rỗng); 503
`catalog_unavailable` (broker không xác nhận trong 8 giây, ví dụ mất đa số broker: sửa danh mục cần đa số broker,
bán hàng thì không).

`digest` có thêm `catalog` (vòng 9): `{version, last_ok_at, failing_since, last_error}` của consumer danh mục trong
`replica_api` này (như `/api/status` của chi nhánh), cho cảnh báo D-24. `nodes` có `catalog_version` của từng chi
nhánh (theo heartbeat), cho cột "Danh mục" và cảnh báo D-23.

`digest` (trong `/api/digest`, `/api/overview`) có thêm `handoff`: `{"2": {pending, applied, rejected}}`, số lượt ghi
hộ ở bản sao này theo chi nhánh (chỉ chi nhánh có ghi hộ). Mở qua nginx thì dashboard cộng qua digest của mọi bản sao.

`/api/trace` trả `{node, branch_id, movement_id, product_id, event, cell, via}`:
- `event`: dòng `event_log` của sự kiện (`move_type`, `qty_delta`, `qty_after`, `node_time`, `received_at`,
  `kafka_partition`, `kafka_offset`, `kafka_ts`), `null` nếu bản sao này không có dòng nhật ký.
- `cell`: ô (`branch_id`, `product_id`) hiện tại (`qty_on_hand`, `last_movement`, `source`, `updated_at`), `null` nếu chưa có.
- `via`: bản sao biết sự kiện bằng đường nào.

| `via` | Khi nào |
|---|---|
| `kafka` | Có dòng `event_log`: nhận qua Redpanda lúc `received_at`. Nếu `cell.source` khác `kafka` và `cell.last_movement` = `movement_id` thì ô đã được vá trước đó (lúc `cell.updated_at`) |
| `gossip`, `reconcile` | Không có dòng nhật ký; ô đã tới `movement_id` (hoặc mới hơn) và giá trị hiện tại do kênh đó ghi |
| `superseded` | Không có dòng nhật ký; ô đã có biến động mới hơn nhận qua Redpanda (sự kiện này bị bỏ qua, ví dụ sau `rpk group seek --to end`) |
| `missing` | Không có dòng nhật ký và ô chưa tới `movement_id`: bản sao này chưa biết sự kiện |

Dashboard truy vết một sự kiện bằng cách gọi `/cn<N>/api/movement/{movement_id}` (mốc chi nhánh, `sent_at`) và
`/replica/<X>/api/trace` cho từng bản sao (qua nginx); mở thẳng một bản sao thì chỉ gọi `api/trace` của nó. Ba loại
mốc (chi nhánh, broker, bản sao) theo ba đồng hồ khác nhau: chỉ để hiển thị, không so thứ tự (PT-05).

## 3. Sự kiện trên Redpanda

- Cụm 3 broker, mỗi node một broker (mã broker = `BRANCH_ID`), mọi client dùng cửa `:19092`
  (`KAFKA_BROKERS` liệt kê cả ba).
- Topic `inventory.movement`, 3 phân hoạch, RF = số broker trong `BROKER_SEEDS` (3; chỉ 1 khi 2 máy thật),
  `write.caching=false`, `message.timestamp.type=LogAppendTime` (timestamp của thông điệp là giờ broker leader ghi,
  không phải giờ relay gửi; sink lưu vào `event_log.kafka_ts` để truy vết). Chỉ service `topic-init` (node A) tạo
  topic; broker tắt tự tạo topic.
- Khoá thông điệp `"<branch_id>:<product_id>"`: mọi sự kiện của cùng một dòng tồn vào cùng một phân hoạch.
- Giá trị (JSON, chính là `outbox.payload`):

```json
{"branch_id": 2, "movement_id": 57, "product_id": 3, "move_type": "SALE",
 "qty_delta": -1, "qty_after": 148, "node_time": "2026-11-19T08:25:39.033693+00:00", "unit_price": 6000}
```

  `unit_price` (vòng 9, PT-15): giá lúc bán, số nguyên (đồng), chỉ SALE có; INIT, RECEIPT, TRANSFER_OUT, TRANSFER_IN là
  `null`. Vòng 10: `move_type` thêm `TRANSFER_OUT` (`qty_delta` âm), `TRANSFER_IN` (dương); mọi sự kiện thêm
  `transfer_out_total`, `transfer_in_total` (số nguyên ≥ 0, bộ đếm điều chuyển của dòng tồn ngay sau biến động; thiếu thì
  coi là 0), ví dụ `..., "unit_price": null, "transfer_out_total": 12, "transfer_in_total": 0}`.

- **Topic `catalog`** (vòng 9, PT-15): **1 phân hoạch** (mọi thay đổi xếp một hàng nên phiên bản danh mục của một node là
  một số), RF như trên, `cleanup.policy=compact` (giữ bản ghi mới nhất của từng mã), `write.caching=false`. Chỉ
  `topic-init` tạo. Khoá `"<product_id>"`; giá trị là trạng thái đầy đủ của mặt hàng (model `CatalogRecord`):

```json
{"product_id": 21, "name": "Bánh bao nhân thịt", "unit": "cái", "price": 15000, "reorder_point": 10, "active": true}
```

  Phiên bản = offset + 1 (leader Raft cấp, không dùng đồng hồ), không nằm trong JSON; 0 = danh mục nền `db/product.sql`.
  Producer: `replica_api` khi nhận `PUT /api/catalog/{product_id}`, `acks=all`, `enable.idempotence=true`,
  `message.timeout.ms=8000`. Consumer: luồng `catalog_loop` (`api/workers/catalog.py`) trong mọi `branch_api` và
  `replica_api`, `group.id` `catalog-cn<BRANCH_ID>` / `catalog-<NODE_NAME>` chỉ để đặt tên (librdkafka bắt buộc có),
  **không commit offset**: `assign` phân hoạch 0 từ offset `max(product.version)` lấy trong CSDL, áp bằng
  `apply_catalog` (`docs/db.md` mục 1); offset ngoài khoảng thì đọc lại từ đầu. Mỗi 5 giây hỏi watermark để biết còn đọc
  được broker (`catalog` trong `/api/status`, digest).

- **Topic `transfer`** (vòng 10, PT-16): **1 phân hoạch** (mọi bước của mọi phiếu xếp một hàng: lệnh huỷ luôn sau bản ghi
  tạo phiếu), RF như trên, `write.caching=false`, `retention.ms=-1` (giữ vô hạn: chi nhánh mất mạng lâu vẫn đọc được bước
  nó lỡ; topic nhỏ), **không compact** (bản ghi là một bước, không phải trạng thái đầy đủ: compact có thể bỏ `SHIPPED` chỉ
  giữ `CANCEL_REQUESTED` đến sau). Chỉ `topic-init` tạo. Khoá `"<transfer_id>"`; giá trị (model `TransferRecord`):

```json
{"transfer_id": "a1b2c3d4", "step": "SHIPPED", "from_branch": 1, "to_branch": 2, "product_id": 2, "qty": 30,
 "expire_s": 600, "reason": null}
```

  `step` ∈ `REQUESTED`, `CANCEL_REQUESTED` (bản sao gửi, theo lệnh dashboard), `SHIPPED`, `CANCELLED` (CN nguồn gửi qua
  relay; `reason` `cancelled` hoặc `expired`), `RECEIVED` (CN đích gửi qua relay). Producer bản sao như topic `catalog`;
  relay chi nhánh dùng producer sẵn có (`acks=all`, idempotent). Consumer: `catalog_loop` (cùng consumer với `catalog`,
  `assign` thêm phân hoạch `transfer/0` từ `topic_progress.next_offset` trong CSDL, không commit offset của group); mỗi bản
  ghi gọi `services.<role>.apply_transfer(record, offset)`; bản ghi hỏng thì bỏ qua, đọc tiếp. `catalog` trong
  `/api/status`, digest phản ánh consumer chung này (đọc được cả hai topic hay không).

- Producer: `acks=all`, `enable.idempotence=true` (gửi lại không trùng, không đảo thứ tự trong phân hoạch),
  `message.timeout.ms=8000`. Write caching tắt nên `acks=all` nghĩa là đa số broker đã ghi đĩa (fsync).
- Consumer: mỗi bản sao group `replica-<NODE_NAME>`, `auto.offset.reset=earliest`, tự commit offset sau khi ghi CSDL.
  Vòng 8: `session.timeout.ms=10000`, `heartbeat.interval.ms=3000` (mặc định 45 giây; mỗi group chỉ một thành viên nên
  bị coi là chết nhầm chỉ là tham gia lại và đọc lại từ offset đã commit, bản trùng bị bỏ qua). Thông điệp không đúng
  dạng dưới (JSON lỗi, thiếu trường, sai kiểu) hoặc bị CSDL từ chối vĩnh viễn thì ghi vào bảng `dead_letter` rồi commit
  qua; lỗi CSDL tạm thời thì đọc lại đúng offset đó (`docs/db.md` mục 3).
  Mỗi 5 giây sink hỏi metadata topic, offset đã commit và high watermark từng phân hoạch:
  `lag = Σ(high watermark − offset đã commit)`; hỏi lỗi hoặc quá hạn thì coi là mất broker. Cùng lần hỏi đó sink
  ghi các broker còn sống theo metadata vào `sink_stats.brokers_up` (vòng 4).

## 4. Đường đi qua nginx (mọi máy, `infra/nginx/default.conf.template`)

Từ vòng 5 mỗi máy chạy một nginx (cổng vào), cấu hình giống hệt nhau: vào cổng nào cũng tới được mọi bản sao và mọi
chi nhánh. Tên upstream được phân giải động (`resolve`, `resolver 127.0.0.11`, cần nginx ≥ 1.27.3), nên nginx khởi
động được cả khi node khác chưa chạy hoặc đang bị rút mạng (tên chưa có thì đường đó trả 502). Mọi phản hồi có
`Access-Control-Allow-Origin: *`; `OPTIONS` trả 204 (cho phép `GET`, `POST`, `PUT` (vòng 9: sửa danh mục), header `Content-Type`), để trang mở từ
cổng này gọi được cổng khác khi chuyển cổng. Không dùng cookie hay xác thực.

| Đường dẫn | Tới | Ghi chú |
|---|---|---|
| `/` và mọi đường dẫn khác | upstream `replicas` (round-robin A, B, C) | Bản sao lỗi bị gạch 10 giây; GET tự thử bản kế tiếp, tối đa 3 lần |
| `/lb/replicas.json` | nginx trả thẳng | Danh sách tên bản sao cho bảng so sánh |
| `/lb/gateways.json` | nginx trả thẳng | Một chuỗi JSON, các cổng vào trong `GATEWAYS` cách nhau dấu phẩy: `"http://localhost,http://localhost:8012,http://localhost:8022"`. Dashboard và POS đọc một lần lúc mở trang |
| `/replica/<X>/...` | đúng bản sao X | Để dashboard so dấu vân tay từng bản |
| `/cn1/`, `/cn2/`, `/cn3/` (đúng đường gốc) | POS của chi nhánh tương ứng | Chi nhánh không trả lời (502, 504) thì nginx trả chính trang POS từ file mount `/usr/share/nginx/pos.html` (`@pos_page`, vòng 6) để quầy ghi hộ được |
| `/cn1/...`, `/cn2/...`, `/cn3/...` (đường con, API) | Chi nhánh tương ứng | Chi nhánh mất liên lạc thì trả trang 503 báo rõ (`@branch_offline`) |
