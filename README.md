# MiniGo: hệ thống kho phân tán trên 2–3 máy thật

Demo cho môn Các hệ thống phân tán. Một chuỗi cửa hàng tiện lợi có nhiều chi nhánh; mỗi chi nhánh bán hàng
trên CSDL của chính nó, trụ sở xem tồn kho toàn chuỗi qua nhiều bản sao trung tâm.
Đặc tả và kiến trúc: [docs/spec.md](docs/spec.md). Kịch bản demo: [docs/demo.md](docs/demo.md).
Tiến độ và thứ tự làm: [docs/plan.md](docs/plan.md).

| Tính chất | Cơ chế | Kịch bản |
|---|---|---|
| Trong suốt vị trí | Nginx ở mọi máy là cổng vào, chia yêu cầu cho các bản sao; vào máy nào cũng thấy cả hệ | K2 |
| Chịu lỗi, failover | Mỗi máy một bản sao trung tâm; nginx bỏ qua bản sao chết | K3 |
| Tự phục hồi | Outbox giữ sự kiện, Redpanda giữ vị trí đọc, nginx tự thử lại | K4 |
| Chịu lỗi broker | Cụm 3 broker Raft, RF=3; mất đa số thì POS, dashboard báo "đồng bộ dừng", quầy vẫn bán | K7a–K7c |
| Bản sao tự vá lẫn nhau | Gossip: so dấu vân tay mỗi 10 giây, kéo snapshot, merge từng ô theo `movement_id` | K8 |
| Phục hồi từ nguồn sự thật | Mất broker quá 15 giây thì bản sao đối soát thẳng với chi nhánh qua API | K9 |
| Đồng bộ dữ liệu | Sự kiện đi qua Redpanda tới mọi bản sao; so bằng dấu vân tay | K1, K4 |
| Chịu được độ trễ mạng | Bán tại chỗ, đồng bộ bất đồng bộ; đo RTT trực tiếp | K5 |
| Đọc đơn điệu (monotonic reads) | Dashboard chỉ nhận phản hồi mà mọi ô có `movement_id` không cũ hơn số đang hiện; bản sao trễ thì giữ số cũ và gắn nhãn | K11 |
| Truy vết sự kiện | Bấm một sự kiện: mốc ở chi nhánh, ở broker (timestamp Kafka), ở từng bản sao (qua Redpanda hay vá bằng gossip, đối soát) | K12 |
| Cổng vào không có điểm chết | Nginx ở mọi máy, cấu hình giống nhau; trang đang mở tự chuyển sang cổng khác khi cổng đang dùng chết (như `bootstrap.servers` của Kafka) | K13 |
| Chi nhánh sập vẫn bán (ghi hộ) | POS ghi hộ lượt bán lên một bản sao khi đa số kết luận chi nhánh OFFLINE; chi nhánh khởi động lại ở RECOVERING, tự kéo về áp đúng một lần, theo thứ tự; lượt vượt tồn thật thành REJECTED và hiện trên POS, dashboard (PT-14) | K15 |
| Mất primary CSDL chi nhánh (vòng 7) | Mỗi node có standby (streaming replication); `make promote` fence primary cũ rồi nâng standby, chi nhánh tự nối sang qua chuỗi nhiều host. Chế độ đồng bộ: không mất lượt bán nào đã báo thành công (PT-12); mặc định bất đồng bộ (quầy không treo khi standby chết, RPO > 0) | K10a, K10b, K10c |
| Phát hiện lỗi theo đa số | Mỗi bản sao tự đánh giá chi nhánh ONLINE → SUSPECT → OFFLINE theo tuổi heartbeat; chỉ kết luận OFFLINE khi 2/3 bản sao cùng thấy (PT-13) | K14 |
| Danh mục và giá do trụ sở quản lý (vòng 9) | Trụ sở sửa danh mục ở tab Danh mục; bản sao đưa bản ghi lên topic compacted `catalog` (một nguồn ghi, phiên bản = offset); mọi chi nhánh, bản sao tự áp lũy đẳng; lượt bán ghi giá lúc bán; POS có tổng tiền, dashboard có doanh thu theo chi nhánh trong ngày; chi nhánh mất mạng bán bằng danh mục cũ rồi tự cập nhật (PT-15) | K16, K17 |
| Điều chuyển hàng giữa chi nhánh, Saga biên đạo (vòng 10) | Dashboard gợi ý chuyển từ chi nhánh thừa sang chi nhánh thiếu, tạo phiếu qua bản sao (topic `transfer`); CN nguồn bấm Xuất, CN đích bấm Nhận ở POS, mỗi bước một transaction cục bộ; huỷ hoặc quá hạn trước khi xuất thì bù, đã xuất thì không huỷ được; tồn toàn chuỗi (tại chi nhánh + đang đi đường) không đổi trong lúc chuyển, kể cả khi CN đích mất mạng (PT-16) | K18, K19, K20 |
| Thông điệp hỏng không làm dừng đồng bộ (vòng 8) | Sink ghi thông điệp hỏng vào bảng `dead_letter` rồi commit qua; lỗi CSDL tạm thời thì đọc lại đúng offset (PT-06); dashboard báo D-22 | `docs/demo.md` |

Dashboard có **sơ đồ topology sống**: 3 node, mỗi node chi nhánh, broker, bản sao; cạnh relay → cụm, cụm → sink,
gossip giữa bản sao, đối soát bản sao → chi nhánh, đổi màu theo trạng thái và nhấp nháy khi có dữ liệu đi qua.

## Kiến trúc

Mọi máy chạy cùng một file compose; máy nào chạy gì do file `.env` quyết định.

| Container | Cổng | Máy | Vai trò |
|---|---|---|---|
| `branch_db` | | mọi máy | PostgreSQL của chi nhánh: tồn, sổ cái, outbox. Lần đầu là primary |
| `branch_db_standby` | | mọi máy | Standby của CSDL chi nhánh (vòng 7). Tên service không còn là vai trò sau `make promote`: xem `make db-status` |
| `branch_api` | 8001 | mọi máy | FastAPI `ROLE=branch`: màn hình POS, bán, nhập (giá lúc bán), xuất / nhận điều chuyển; gửi heartbeat; khởi động ở RECOVERING, tự kéo ghi hộ từ các bản sao; luồng nền áp danh mục từ topic `catalog`, phiếu điều chuyển từ topic `transfer`, tự huỷ phiếu quá hạn |
| `relay` | | mọi máy | Đẩy outbox lên cụm Redpanda (và bước điều chuyển của chi nhánh lên topic `transfer`, vòng 10), ghi trạng thái gửi cho POS |
| `replica_db` | | mọi máy | PostgreSQL của bản sao: bảng tồn toàn chuỗi dựng từ sự kiện |
| `replica_api` | 8000 | mọi máy | FastAPI `ROLE=replica`: dashboard (doanh thu, tab Danh mục, Điều chuyển), nhận heartbeat; gossip với bản sao khác, đối soát với chi nhánh khi mất broker; đưa thay đổi danh mục lên topic `catalog`, lệnh tạo / huỷ phiếu lên topic `transfer`, và tự áp |
| `sink` | | mọi máy | Đọc Redpanda, áp sự kiện vào `replica_db`; kiểm broker mỗi 5 giây cho dashboard |
| `redpanda` | 19092, 33145 | mọi máy | Một broker (tương thích Kafka); ba máy thành cụm 3 broker, topic RF=3 |
| `topic-init` | | máy A | Tạo topic `inventory.movement`, `catalog` (compacted, vòng 9) và `transfer` (1 phân hoạch, giữ vô hạn, vòng 10) một lần khi cụm đủ broker, rồi thoát |
| `console` | 8080 | máy A | Redpanda Console: xem topic, từng sự kiện |
| `nginx` | 80 | mọi máy | Cổng vào (một máy: A 80, B 8012, C 8022), chia tải các bản sao, tới POS mọi chi nhánh |

```
docs/      đặc tả, CSDL, API, kịch bản demo, kế hoạch (nguồn sự thật)
db/        SQL khởi tạo: product.sql (danh mục nền có giá, dùng chung), branch.sql, replica.sql; replication.sh, pg-start.sh
common/    cấu hình, pool CSDL, model
api/       main.py, routers/ (mỏng), services/ (SQL và quy tắc), workers/ (relay, sink, heartbeat, gossip, recovery, catalog)
web/       pos.html, dashboard.html (HTML + JS thuần, không build; dashboard tự kiểm bằng ?selftest=1)
infra/     compose.yml, compose.local.yml (3 node một máy), compose.test.yml, nginx/, env/ (máy thật, local)
tests/     pytest trên PostgreSQL thật, chạy trong container
scripts/   tre.sh: giả lập độ trễ mạng trong container; net.sh: 3 node một máy, cut/heal;
           db.sh: standby (promote, rejoin, sync-mode, backup, db-status); k10.sh: bán liên tục và đối chiếu (K10)
```

## Chạy

Cần Docker Desktop và một mạng overlay (Tailscale hoặc ZeroTier) nối các máy; chi tiết ở
[docs/demo.md](docs/demo.md) mục 1.

1. Trên mỗi máy, chép file env của máy đó thành `.env` ở gốc repo, rồi điền IP overlay thật và hai mật khẩu
   `DB_PASSWORD`, `REPLICATION_PASSWORD` (chữ và số; mẫu `infra/env/secrets.env.example`; `.env` không commit):
   `cp infra/env/may-a.env .env` (máy B: `may-b.env`, máy C: `may-c.env`).
2. Trên cả ba máy: `make up` (cụm broker lập khi đủ ba máy). Đã chạy bản một broker trước đó thì `make reset`.
3. Trên máy bất kỳ mở http://localhost/ (dashboard qua cổng vào của máy đó), http://localhost:8001 (POS CN1 trên máy A).
   Lên từ bản trước vòng 5: `make reset` một lần trên mọi máy (bảng mới `peer_view`).
   Lên từ bản trước vòng 9: `make reset` (một máy: `make local-reset`) một lần, vì schema danh mục, giá đổi và có topic
   `catalog` mới. Lên từ bản trước vòng 10: cũng `make reset` / `make local-reset` một lần (bảng `transfer`, bộ đếm điều
   chuyển trong tồn, topic `transfer`).

| Lệnh | Việc làm |
|---|---|
| `make up` | Build và chạy mọi container của máy này |
| `make down` | Dừng, giữ dữ liệu |
| `make reset` | Xóa dữ liệu và dựng lại từ đầu |
| `make ps`, `make logs S=relay` | Trạng thái, log |
| `make db-status`, `make sync-mode MODE=sync\|async`, `make promote`, `make rejoin`, `make backup` | Standby CSDL chi nhánh (vòng 7; một máy thêm `N=<node>`): xem vai trò, bật/tắt đồng bộ, nâng standby khi mất primary, đưa primary cũ về làm standby, `pg_dump` vào `backups/` |

**Chỉ có một máy:** `make local-up` dựng 3 node (A, B, C) trên cùng máy, nối nhau qua docker network `minigo-wan`
thay cho mạng overlay; không cần `.env` (mật khẩu CSDL tự sinh lần đầu vào `infra/env/local-secrets.env`, không commit). Mở http://localhost/ (cổng vào A; B, C ở 8012, 8022), POS CN1/CN2/CN3 ở cổng 8001/8011/8021,
dashboard bản sao A/B/C ở 8000/8010/8020. `make cut N=b` rút mạng node B, `make heal N=b` cắm lại;
`make local-down`, `make local-reset` (bắt buộc một lần khi lên từ bản một broker, và khi lên vòng 4: thêm cột
`event_log.kafka_ts`, `sink_stats.brokers_up`, topic `LogAppendTime`; và khi lên vòng 5: bảng `peer_view`, mạng `minigo-wan` có IP cố định; và khi lên vòng 7: standby, user `replicator`, mật khẩu mới; và khi lên vòng 8: bảng `dead_letter`). Dừng một broker cho K7:
`docker stop minigo-b-redpanda-1`; K13, K14: `make pause|unpause|kill|start N=<x> S=<service>`. Chi tiết: [docs/demo.md](docs/demo.md) mục 3, phần "Chạy trên một máy".

Không có `make` thì dùng thẳng `docker compose up -d --build`: file `.env` đã chỉ tới `infra/compose.yml`
qua biến `COMPOSE_FILE`, nên mọi lệnh `docker compose ...` gõ từ gốc repo đều chạy được.
Tài liệu API tự sinh: http://localhost:8001/docs (chi nhánh), http://localhost:8000/docs (bản sao).


## Có HA không: đo bằng `make chaos-check`

Trên 3 node một máy đang chạy sạch (nên `make local-reset` trước; script không tự reset), `make chaos-check` tự chạy 9
kịch bản (cut/heal, K7a, K7b, K9, K8, K13, K14, K15, K10a) trong khoảng 15–20 phút; `make chaos-check K="k7b k9"` chạy
một phần. Mỗi kịch bản vừa bán liên tục ở CN2 vừa xem dashboard qua cổng vào, gây lỗi, phục hồi, rồi in ĐẠT / KHÔNG
ĐẠT. Bảng kết quả lưu ở `chaos-results/chaos-<giờ>.md` (không commit), dán thẳng vào báo cáo. Đọc các cột:
- **Phát hiện**: bao lâu sau khi gây lỗi server thấy (đa số kết luận chi nhánh OFFLINE, sink mất broker).
- **Quầy không bán được**, **Dashboard qua cổng vào không xem được**: tổng thời gian các lượt bán / lượt xem bị lỗi.
- **Khớp lại sau**: bao lâu sau khi phục hồi thì 3 bản sao bằng đúng số của 3 chi nhánh (so dấu vân tay).
- **Sink đọc tiếp** (K7b, K9): bao lâu sau khi có lại broker thì sự kiện bán lúc mất broker vào nhật ký mọi bản sao.
- **Mất**: lượt đã báo thành công mà không có trong sổ cái chi nhánh. Phải là 0.

Bảng HA theo từng tầng (broker, bản sao, cổng vào, chi nhánh, CSDL chi nhánh) kèm số của lượt chạy chính thức, và câu
trả lời "có HA không, ở tầng nào, còn điểm chết nào": [docs/tests.md](docs/tests.md) mục 4.

## Phát triển

Mỗi vòng trong [docs/plan.md](docs/plan.md) đi bốn bước bằng lệnh dự án của Claude Code:
`/plan-task` → `/test-first` → `/implement` → `/self-review`.

| Lệnh | Việc làm |
|---|---|
| `make test` | pytest trong container, trên CSDL test riêng; chỉ cần Docker. Một thư mục: `make test T=tests/replica` |
| `make config` | Kiểm tra file compose hợp lệ với env mẫu; với 3 node một máy: cổng không trùng, đủ alias, nginx đủ địa chỉ; cụm 3 broker ở mọi file env; `REPLICA_URLS`, `BRANCH_URL` cho gossip và đối soát; nginx ở mọi node, `GATEWAYS`, IP cố định trên `minigo-wan`; vòng 7: mỗi node có standby, chuỗi kết nối nhiều host, mọi service có healthcheck, giới hạn RAM/CPU và log, không còn mật khẩu viết cứng, file bí mật không bị track; vòng 8: có `chaos-check.sh`, lệnh make, `chaos-results/` không commit |
| `make check` | `config` + `test`; chạy trước khi báo xong một vòng |
| `make chaos-check` | Đo HA trên 3 node một máy đang chạy (vòng 8); xem mục "Có HA không" ở trên |

Quy ước code và làm việc với AI: [CLAUDE.md](CLAUDE.md). Quy ước kiểm thử: [docs/tests.md](docs/tests.md).
