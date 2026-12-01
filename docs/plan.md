# Kế hoạch triển khai

File này cho biết dự án đang ở đâu và việc tiếp theo là gì. Đọc mục 1 trước khi làm bất cứ việc gì.
Mục tiêu trước mắt (đã xong ở vòng 8): xử lý hai câu hỏi của thầy (mục 3), trên **một máy**, và trả lời "có HA không" bằng số.

## 1. Tiến độ

**Kế hoạch chính (vòng 0–8), vòng 9, 10 đã xong, đã merge; vòng 11 (không chặn quầy sau `heal` khi không có ghi hộ)
xong trên nhánh, chờ merge. Không còn lỗi mở (mục 6.3).** Vòng 9, 10 tăng tính ứng dụng thực tế (danh mục và giá do trụ sở
quản lý, doanh thu, điều chuyển hàng giữa chi nhánh). Còn lại là mục 7 "Để sau" và chạy lại trên 2–3 máy thật.

| Vòng | Phạm vi | Nhánh | Việc | Quy tắc | Kịch bản | Trạng thái |
|---|---|---|---|---|---|---|
| 0 | khung | `base/restructure-workflow` | Gộp về một bản theo cấu trúc mới; quy trình 4 bước; hạ tầng test, 5 test nền | PT-02, 04, 05, 08, 09 | K1, K6 trên 1 node | xong, đã merge (PR #1) |
| 1 | `infra` | `infra/local-multi-node` | Mô phỏng 3 máy trên một máy, `make cut/heal` | — | K1–K6 trên 3 node | xong, đã merge (PR #2) |
| 2 | `infra`, `branch`, `replica`, `web` | `broker/redpanda-cluster` | Cụm 3 broker; trạng thái đồng bộ trên POS và dashboard | PT-03, PT-06, PT-11 | K7a, K7b, K7c | xong, đã merge (PR #3); 16 test, K1–K7c đạt trên 3 node một máy |
| 3 | `replica`, `branch`, `web` | `replica/gossip-reconcile` | Gossip giữa bản sao; đối soát với chi nhánh | PT-04, PT-05, PT-07, PT-10 | K8, K9 | xong, đã merge (PR #4); 43 test, K1–K9 đạt trên 3 node một máy |
| 4 | `web`, `replica`, `branch` | `web/sync-dashboard` | Topology sống, đọc đơn điệu, truy vết sự kiện, POS | — | chạy tay K1–K9; K11, K12 | xong, đã merge (PR #5); 58 test, selftest dashboard 22/22, POS 5/5; K1–K9, K11, K12 đạt trên 3 node một máy |
| 4b | `web` | `web/ui-polish` | Chỉnh giao diện trước vòng 5: tràn ngang trên điện thoại, cột giờ tab Sự kiện, dải sự cố hệ thống ở Tổng quan, bớt nhiễu, ghi máy A/B/C trên sơ đồ, trang không bị cache | — | chạy tay trên 3 node | xong, đã merge (PR #7); selftest dashboard 24/24, POS 5/5; 58 test |
| 5 | `infra`, `replica`, `web` | `ha/entry-failure-detector` | HA cổng vào (nginx ở mọi node, client tự chuyển); bộ phát hiện lỗi có trạng thái, kết luận theo đa số bản sao | PT-13 | K13, K14 | xong, đã merge (PR #8); 83 test, selftest dashboard 33/33, POS 10/10; K1–K14 đạt trên 3 node một máy; sửa hai lỗi hạ tầng (IP gắn cứng sau `heal`, `topic-init` lặp) |
| 6 | `branch`, `replica`, `web` | `ha/hinted-handoff` | Chi nhánh sập vẫn bán: ghi hộ ở bản sao, chi nhánh phục hồi ở RECOVERING rồi kéo về áp theo thứ tự | PT-14 | K15 | xong, đã merge (PR #9); 131 test, selftest dashboard 38/38, POS 19/19; K1–K15 (cả biến thể REJECTED, hai nơi cùng ghi) đạt trên 3 node một máy |
| 6b | `web`, `replica`, `branch` | `web/failure-alerts` | Cảnh báo đủ mọi trường hợp lỗi trên dashboard và POS, nhật ký sự cố, danh mục cảnh báo trong `docs/` | — | K3–K15 hiện đúng cảnh báo | xong, đã merge (PR #10); danh mục D-01..D-20, P-01..P-10 (`docs/demo.md` mục 5); selftest dashboard 78/78, POS 35/35; 131 test (không đổi server); K1–K15 chạy tay trên 3 node một máy, số đo ở `docs/tests.md` |
| 7 | `infra`, `docs` | `infra/production-local` | Standby đồng bộ cho CSDL chi nhánh; vệ sinh vận hành; giám sát (tuỳ chọn); kiến trúc mục tiêu production trên giấy | PT-12 | K10a, K10b, K10c | xong, đã merge (PR #11); 142 test (131 + 11), `make config` đạt (thêm kiểm vòng 7); selftest dashboard 80/80, POS 40/40; K10a thiếu 0/113 lượt đã báo thành công, K10b sync p50 3,3 ms / async 2,7 ms, K10c đạt; K1–K15 chạy lại trên 3 node một máy (`docs/tests.md`); RAM 1,36 GB lúc nghỉ (28 container); giám sát đã cắt, ghi lên giấy (`docs/spec.md` mục 9) |
| 8 | `replica`, `scripts`, `docs` | `chore/hardening` | `dead_letter`, `scripts/chaos-check.sh` có đo thời gian gián đoạn, chốt tài liệu | PT-06 | `chaos-check.sh` | xong, đã merge (PR #12); 163 test (142 + 21), `make config` đạt; selftest dashboard 83/83, POS 44/44; `make chaos-check` ĐẠT 9/9, mất 0 lượt đã báo thành công (bảng HA ở `docs/tests.md` mục 4); sink đọc tiếp sau khi có lại broker 14–15 giây (trước: 55–91 giây khi mất broker lâu); ba lỗi còn mở đã sửa, mục 6 gọn thành ba nhóm |
| 9 | `branch`, `replica`, `infra`, `web` | `feat/catalog-pricing` | Trụ sở quản lý danh mục và giá, phát qua topic compacted `catalog`; lượt bán ghi giá tại thời điểm bán; tổng tiền ở POS, doanh thu theo chi nhánh trên dashboard | PT-15 | K16, K17 | xong, đã merge (PR #13); 205 test (163 + 42), `make config` đạt; selftest dashboard 92/92, POS 51/51; 375px không tràn; K16 đạt (3 POS thấy danh mục mới sau 196–273 ms), K17 đạt (CN2 bán giá cũ lúc cut, tự lên phiên bản mới 10,1 giây sau heal, doanh thu giữ giá cũ); `make chaos-check` 8/9, cut/heal KHÔNG ĐẠT vì quầy gián đoạn 2,7–4,6 giây do RECOVERING sau heal (mục 6.3), mất 0 lượt; ngoài kế hoạch đã duyệt: nginx cho CORS `PUT` |
| 10 | `branch`, `replica`, `web` | `feat/transfer-saga` | Điều chuyển hàng giữa chi nhánh bằng Saga: gợi ý điều chuyển, xuất, đang đi đường, nhận, huỷ và bù (có thể tách 10a luồng chính, 10b huỷ/quá hạn/giao diện) | PT-16 | K18, K19, K20 | xong, đã merge (PR #14); 258 test (205 + 53), `make config` đạt (thêm kiểm topic `transfer`); selftest dashboard 99/99, POS 54/54; 375px không tràn; K18 đạt (tổng mã 2 giữ 394 ở 3 bản sao suốt xuất, đi đường, nhận), K19 đạt (quá hạn tự huỷ ở giây 33, huỷ trước khi xuất không đổi tồn, huỷ sau khi xuất 409), K20 đạt (cut lúc đi đường: tổng giữ nguyên 70 giây, heal thì CN2 nhận một lần sau 3,6 giây); K1, K2, K6, K16, K17 chạy lại đạt; `make chaos-check` 8/9 như vòng 9 (cut/heal KHÔNG ĐẠT vì RECOVERING sau heal, mục 6.3), mất 0; ngoài danh sách file đã duyệt: `scripts/net.sh` (kiểm hạ tầng topic `transfer`) |
| 11 | `branch`, `docs` | `fix/recovering-after-heal` | Không chặn quầy sau `heal`/`unpause` khi không có ghi hộ: chi nhánh đang ONLINE chỉ quay lại RECOVERING khi thấy lượt PENDING; PT-14 viết lại (ngoại lệ thứ hai: ghi hộ tới sau khi ONLINE áp muộn theo cùng luật) | PT-14 | K3, K4, K14, K15, `chaos-check.sh` | xong trên nhánh, chờ merge; 263 test (258 + 5); `make chaos-check` **ĐẠT 9/9** (cut/heal quầy 0,0, mất 0; chạy lại cut 0,0); K3/K4: 98/98 lượt bán, không RECOVERING; K14 không ghi hộ ONLINE ngay (trước 5,0 giây), có ghi hộ như cũ (4,6), cửa sổ áp muộn đo được 1,7–1,9 giây; K15 ba biến thể đạt; chỉ sửa `next_recovery_state`, cộng `docs/demo.md` K4, K14 (đã duyệt) |

Xong một vòng thì sửa cột "Trạng thái" ở bảng này, dòng "Vòng tiếp theo" ở trên, và các bảng trạng thái trong
[tests.md](tests.md).

## 2. Cách làm việc

Mỗi vòng đi đủ bốn bước bằng lệnh của dự án (`.claude/commands/`):

1. `/plan-task <vòng>`: đọc tài liệu, lập kế hoạch chi tiết, đề xuất tên mới, liệt kê test và giả định,
   **dừng chờ duyệt**.
2. `/test-first <vòng>`: tạo nhánh, ghi tên đã duyệt vào `docs/`, viết test; chạy và xác nhận test đỏ vì thiếu
   chức năng.
3. `/implement <vòng>`: viết code tới khi `make check` xanh; dựng lên và chạy tay kịch bản của vòng.
4. `/self-review`: đối chiếu checklist `.github/pull_request_template.md`, báo cáo; không tự sửa ở bước này. Đạt
   hết thì `git add` các file của vòng và viết commit message; **người dùng tự commit và push** (CLAUDE.md mục Git).

Tài liệu đi trước code: tên mới (bảng, endpoint, trường sự kiện, biến môi trường) được duyệt ở `/plan-task` và ghi
vào `docs/` ở `/test-first`, trước khi viết code xử lý.

## 3. Hai câu hỏi của thầy

### 3.1. Redpanda gặp sự cố thì xử lý thế nào?

**Hiện trạng (sau vòng 2).** Cụm 3 broker, mỗi máy một broker, topic RF=3, write caching và bỏ-fsync đã tắt.

| Khi Redpanda chết | Đã có chưa |
|---|---|
| Quầy vẫn bán, outbox giữ sự kiện | Có |
| Bật lại: relay gửi bù, sink đọc tiếp từ offset; container tự khởi động lại | Có |
| Dashboard báo "đồng bộ dừng từ HH:MM:SS" tách khỏi "còn sống" (heartbeat HTTP thẳng); POS báo "Gửi lên Redpanda: lỗi từ HH:MM:SS" | Có (vòng 2, K7b) |
| Mất 1/3 broker: tự bầu leader mới, không mất sự kiện | Có (vòng 2, K7a) |
| Mất dữ liệu Redpanda: sự kiện bản sao chưa kịp đọc mất hẳn, dấu vân tay lệch mãi | Có (vòng 3): số tồn dựng lại bằng gossip (K8) hoặc đối soát (K9); chỉ mất nhật ký các sự kiện đó |
| `dev-container` bật write caching và bỏ fsync: `acks=all` chưa chắc đã ghi đĩa | Đã sửa (vòng 2): bỏ `--mode=dev-container`, `--unsafe-bypass-fsync=false`, `write_caching_default=false` |

**Trả lời theo ba tầng.**
1. **Phòng**: cụm 3 broker, mỗi node một broker, topic RF=3. Raft: mất 1/3 vẫn còn đa số, tự bầu leader mới,
   producer và consumer tự chuyển (vòng 2).
2. **Chống** (mất đa số broker): quầy bán bình thường; dashboard ghi rõ "Đồng bộ dừng từ HH:MM:SS"; bản sao đối
   soát thẳng với chi nhánh (vòng 3).
3. **Phục hồi**: tự động như K4. Mất dữ liệu broker thì bản sao dựng lại từ sổ cái chi nhánh hoặc từ bản sao khác.

> Câu chốt: "Redpanda là đường nhanh, không phải nguồn sự thật. Nguồn sự thật là sổ cái từng chi nhánh. Broker
> chết thì chỉ chậm, không mất; mất dữ liệu broker thì dựng lại từ sổ cái."

### 3.2. ReplicaA và ReplicaB trao đổi thông tin bằng cơ chế gì?

**Trước vòng 3: hai bản sao không gọi nhau trực tiếp.** Mỗi bản sao một consumer group (`replica-A`, `replica-B`),
cùng đọc một log có thứ tự trong từng phân hoạch, áp bằng hàm tất định, lũy đẳng → cùng trạng thái (nhân bản máy
trạng thái qua log chung; giao tiếp gián tiếp, bền, bất đồng bộ). Việc so dấu vân tay do trình duyệt làm.

**Sau vòng 3: ba kênh, cùng một luật merge (PT-10).**

```
 Kênh 1 (chính, giữ nguyên):  Chi nhánh ─outbox/relay─▶ Redpanda ─┬▶ sink A ▶ Replica A
                                                                  └▶ sink B ▶ Replica B
 Kênh 2 (gossip):             Replica A ◀── trao digest, merge snapshot ──▶ Replica B
 Kênh 3 (đối soát):           Replica X ── GET /api/snapshot ──▶ Chi nhánh (nguồn sự thật)
```

Luật "movement_id lớn hơn thắng" áp cho **từng ô** (chi nhánh, mã hàng): giao hoán, kết hợp, lũy đẳng (CRDT dạng
trạng thái, LWW-register với phiên bản do chính chi nhánh cấp). Thứ tự nhận, nhận trùng, đến từ kênh nào đều hội
tụ. So theo từng ô chứ không theo từng chi nhánh, vì sự kiện của một chi nhánh nằm rải trên nhiều phân hoạch và
`movement_id` có thể có lỗ.

## 4. Mẫu file cho một vòng

Mỗi vòng chỉ tạo hoặc sửa các chỗ sau; file nào ngoài mẫu thì nêu lý do ở `/plan-task`.

| Việc | Vị trí |
|---|---|
| Tên mới, quy tắc mới (PT-xx), kịch bản mới (Kxx) | `docs/spec.md`, `docs/db.md`, `docs/api.md`, `docs/demo.md` |
| Bảng, cột mới | `db/*.sql` (sửa xong `make reset`) |
| Model Pydantic | `common/models.py` |
| SQL và quy tắc | `api/services/<module>.py` |
| Endpoint mỏng | `api/routers/<module>.py` |
| Tiến trình, luồng nền | `api/workers/` |
| Container, mạng, nginx, env | `infra/` |
| Lệnh tiện dụng | `Makefile`, `scripts/` |
| Giao diện | `web/pos.html`, `web/dashboard.html` |
| Test, hàm dựng dữ liệu | `tests/<module>/`, `tests/fixtures.py` |
| Tiến độ | `docs/plan.md` mục 1, `docs/tests.md` |

## 5. Chi tiết từng vòng

Docker hiện có 10,7 GB, stack `market-*` đang chiếm ~6 GB. Ba node MiniGo (3 broker × ~1 GB, 6 Postgres,
12 tiến trình Python) cần ~4–5 GB: **tắt stack market-\* trước khi chạy 3 node**.
Đo ở vòng 1 (1 broker, 21 container): khoảng 1,1 GB. Đo ở vòng 2 (3 broker `--memory=512M`, 23 container): khoảng 1,23 GB,
mỗi broker ~130 MB.

### Vòng 1 – Mô phỏng 3 máy trên một máy (`infra/local-multi-node`)

Mỗi "máy" là một compose project (`minigo-a`, `minigo-b`, `minigo-c`) chạy cùng `infra/compose.yml`. "Mạng overlay"
là một docker network chung `minigo-wan`. "Rút mạng máy B" là tách mọi container của B khỏi `minigo-wan`: B vẫn chạy
bình thường bên trong, chỉ mất liên lạc với máy khác, đúng như rút dây mạng.

| Việc | File |
|---|---|
| Cổng host đọc từ env (`BRANCH_PORT`, `REPLICA_PORT`) để 3 node không đụng cổng | `infra/compose.yml` |
| File ghép thêm cho chế độ một máy: gắn các service liên máy vào `minigo-wan` với alias riêng từng node (`branch-b`, `replica-b`, `redpanda-b`). Chế độ nhiều máy thật không dùng file này | `infra/compose.local.yml` (mới) |
| Nginx đọc địa chỉ đầy đủ `host:port` (`REPLICA_A/B/C`, `BRANCH_A/B/C`) thay vì ghép `${IP_B}:8000`. Máy thật: `100.64.0.2:8000`; một máy: `replica-b:8000` | `infra/nginx/default.conf.template`, `infra/env/may-*.env` |
| Env cho 3 node trên một máy | `infra/env/local-a.env`, `local-b.env`, `local-c.env` (mới) |
| Lệnh: `make local-up`, `local-down`, `local-reset`, `make cut N=b`, `make heal N=b` | `Makefile`, `scripts/net.sh` (mới) |
| Mục "Chạy trên một máy"; K3/K4 dùng `make cut/heal` thay cho rút Wi-Fi | `docs/demo.md` |

Test viết trước: `make config` kiểm cả 3 env local (cổng không trùng, mỗi node đủ alias, nginx đủ địa chỉ).
Xong khi: K1–K6 chạy được với 3 node trên một máy; `make cut N=b` cho đúng hiện tượng K3, `make heal N=b` cho K4.

### Vòng 2 – Redpanda chịu lỗi (`broker/redpanda-cluster`)

| Việc | File |
|---|---|
| Mỗi node chạy một broker (A, B, C = broker 1, 2, 3 = `BRANCH_ID`; `--seeds` trỏ cả ba). `KAFKA_BROKERS` liệt kê cả ba | `infra/compose.yml`, `infra/env/*` |
| Topic RF=3, tạo ở một chỗ (service `topic-init` chạy `rpk topic create` một lần) thay vì `common/kafka.py`. Tắt write caching để `acks=all` nghĩa là đã ghi đĩa trên đa số | `infra/compose.yml`, xoá `common/kafka.py` |
| Relay ghi `relay_status` (lần gửi được cuối, lỗi cuối); POS hiện "Gửi lên Redpanda: lỗi từ HH:MM:SS" | `db/branch.sql`, `api/workers/relay.py`, `api/services/branch.py`, `api/routers/branch.py`, `web/pos.html` |
| Sink kiểm tra broker mỗi 5 giây, ghi `broker_ok`, `broker_lost_at`, `lag` vào `sink_stats`; dashboard tách "đồng bộ dừng" khỏi "chi nhánh còn sống" | `db/replica.sql`, `api/workers/sink.py`, `api/services/replica.py`, `web/dashboard.html` |
| Relay `enable.idempotence=True` để không đảo thứ tự khi gửi lại | `api/workers/relay.py` |

Test viết trước: tách phần ghi trạng thái của relay và sink thành hàm trong `services/`, test ghi đúng mốc mất / có
lại kết nối (PT-11); tách phần đánh dấu `sent_at` khỏi lời gọi Redpanda để test PT-03.

Kịch bản mới:
- **K7a** – dừng 1/3 broker: bán tiếp, dashboard vẫn cập nhật, Console thấy leader chuyển sang broker khác.
- **K7b** – dừng 2/3 broker (mất đa số): quầy vẫn bán, outbox tăng, dashboard báo "Đồng bộ dừng từ …"; bật lại thì
  tự đồng bộ bù.
- **K7c** – `make cut N=a`: mất nginx và broker A, nhưng B và C vẫn đồng bộ với nhau qua 2 broker còn lại (xem thẳng
  dashboard của B, C).

Xong khi: K7a không mất sự kiện nào; sau K7b và K7c, dấu vân tay 3 bản sao khớp mà không thao tác tay.

### Vòng 3 – Kênh trực tiếp giữa các bản sao (`replica/gossip-reconcile`)

| Việc | File |
|---|---|
| Tách câu upsert snapshot trong `apply_event` thành `merge_cells(conn, rows)`, dùng chung cho sink, gossip, đối soát | `api/services/replica.py` |
| Bản sao: `GET /api/snapshot` (các ô kèm `last_movement`) | `api/routers/replica.py` |
| Chi nhánh: `GET /api/snapshot` (tồn kèm `movement_id` mới nhất mỗi mã, trong một câu lệnh nên nhất quán) | `api/routers/branch.py`, `api/services/branch.py` |
| Gossip: luồng trong `replica_api`, mỗi 10 giây gọi digest của các bản sao khác (`REPLICA_URLS` bỏ chính mình); lệch thì kéo snapshot và merge. Ghi lần trao đổi cuối với từng bản sao, số ô đã vá | `api/workers/gossip.py` (mới), `db/replica.sql` |
| Đối soát: heartbeat gửi kèm `branch_url`; broker mất quá 15 giây thì bản sao kéo snapshot thẳng từ chi nhánh | `api/workers/gossip.py`, `common/models.py`, `api/workers/heartbeat.py` |
| Panel "Đồng bộ" trên dashboard thêm cột gossip | `web/dashboard.html` |

Test viết trước: `merge_cells` giao hoán (merge A rồi B bằng merge B rồi A), lũy đẳng (merge hai lần như một lần),
không ghi đè ô mới hơn (PT-10, PT-05); `apply_event` vẫn đạt các test cũ sau khi tách hàm; snapshot của chi nhánh
khớp `inventory` và `stock_movement` (PT-07: bản sao chỉ đọc qua API).

Kịch bản mới:
- **K8** – gossip tự vá: dừng sink B, bán vài đơn, `rpk group seek replica-B --to end` (B bỏ lỡ các sự kiện đó),
  bật sink B. Dấu vân tay B lệch, trong ≤ 10 giây gossip vá, "số ô đã vá" tăng.
- **K9** – đối soát: dừng cả 3 broker, bán ở CN2. Sau ~15 giây các bản sao kéo snapshot thẳng từ chi nhánh,
  dashboard cập nhật kèm nhãn "qua đối soát".

Xong khi: K8, K9 cho dấu vân tay khớp mà không thao tác tay.

### Vòng 4 – Giao diện (`web/sync-dashboard`)

HTML + JS thuần như hiện tại. Panel "Đồng bộ" đã có từ vòng 2–3; vòng này thêm:

1. **Sơ đồ topology sống (SVG)**: 3 node, mỗi node có chi nhánh, bản sao, broker; cạnh relay→broker, broker→sink,
   bản sao↔bản sao (gossip), bản sao→chi nhánh (đối soát). Cạnh đổi màu theo trạng thái, nhấp nháy khi có dữ liệu
   đi qua. Đây là chỗ trả lời câu 3.2 bằng hình.
2. **Thẻ chi nhánh tách hai trạng thái**: "còn sống" (heartbeat) và "đồng bộ" (outbox, broker).
3. **Đọc đơn điệu**: nhớ phiên bản cao nhất đã thấy; bản sao trễ trả lời thì gắn nhãn "bản sao B trễ N sự kiện"
   thay vì để số "lùi lại".
4. **Truy vết sự kiện**: bấm một sự kiện → mốc thời gian ở chi nhánh, ở broker (timestamp Kafka), ở từng bản sao
   (nhận qua Redpanda hay được vá bằng gossip).
5. **POS**: ô nhập số lượng tuỳ ý thay cho chỉ "Bán 1" và "Nhập 10".

Test viết trước: endpoint mới phục vụ truy vết (nếu có) theo quy ước pytest; phần hiển thị kiểm bằng chạy tay.
Xong khi: chạy tay K1–K9 nhìn đúng trên giao diện.

### Vòng 5 – HA cổng vào và bộ phát hiện lỗi (`ha/entry-failure-detector`)

Bỏ điểm chết duy nhất ở cổng vào và làm cho việc kết luận "chi nhánh chết" đáng tin hơn. Vòng 6 (ghi hộ) dựa vào
kết luận này. Tham khảo repo cùng môn `4ustintr/BTL_Distributed_Application` (Health Monitor, trạng thái
ONLINE/OFFLINE/RECOVERING, demo `docker pause` so với `docker kill`). MiniGo khác ở chỗ không có HQ điều phối, nên
kết luận được rút ra từ đa số bản sao ngang hàng.

| Việc | File |
|---|---|
| **A. Cổng vào không còn điểm chết:** nginx chạy ở cả 3 node, cấu hình giống nhau (upstream đủ 3 bản sao, `/cnX/` đủ 3 chi nhánh). Dashboard và POS biết danh sách cổng vào; một cổng không trả lời thì tự chuyển sang cổng kế tiếp (failover phía client, cùng ý với `bootstrap.servers` của Kafka) | `infra/compose.yml`, `infra/compose.local.yml`, `infra/env/*`, `infra/nginx/`, `web/*.html` |
| **C. Bộ phát hiện lỗi có trạng thái:** mỗi bản sao tự đánh giá từng chi nhánh theo tuổi heartbeat: ONLINE → SUSPECT → OFFLINE (hai ngưỡng); gửi đánh giá của mình qua gossip; chỉ kết luận OFFLINE khi **đa số bản sao** (2/3) cùng thấy OFFLINE. RECOVERING chỉ khai báo trong spec, làm hẳn ở vòng 6 | `api/services/replica.py`, `api/workers/gossip.py`, `db/replica.sql`, `common/models.py` |
| Dashboard: hiện trạng thái theo đa số và đánh giá riêng của từng bản sao (thấy rõ các bản sao có thể nhìn khác nhau); cổng vào đang dùng | `web/dashboard.html` |
| Lệnh demo: dừng hoặc tạm dừng (`docker pause`) một chi nhánh, một nginx | `Makefile`, `scripts/` |

Quy tắc mới, ghi vào `docs/spec.md` mục 8 ở `/test-first`: **PT-13** một chi nhánh chỉ bị coi là OFFLINE khi đa số
bản sao cùng thấy OFFLINE; một bản sao mất liên lạc riêng lẻ chỉ đổi góc nhìn của chính nó.

Test viết trước: hàm thuần tính trạng thái từ tuổi heartbeat (đúng hai ngưỡng); hàm kết luận theo đa số từ đánh giá
của các bản sao (2/3 OFFLINE thì OFFLINE, 1/3 thì không; thiếu đánh giá của bản sao đã chết thì tính thế nào); `make
config` kiểm nginx có ở mọi node và danh sách cổng vào giống nhau. Logic chọn cổng vào ở JS kiểm bằng selftest
trong trình duyệt như vòng 4.

Kịch bản mới:
- **K13** – mất cổng vào: dashboard đang mở qua nginx A; dừng nginx A (hoặc `make cut N=a`). Dashboard tự chuyển sang
  cổng của node khác, vẫn làm mới được; POS mở qua cổng vào cũng vậy.
- **K14** – chậm hay chết: `docker pause` chi nhánh B (chậm, vẫn sống) rồi `docker kill` (chết). Cả hai đều đi qua
  SUSPECT rồi OFFLINE: timeout không phân biệt được chậm với chết. Biến thể: chỉ cắt đường giữa chi nhánh B và một bản
  sao, bản sao đó thấy OFFLINE nhưng kết luận đa số vẫn là ONLINE.

Xong khi: K13, K14 đạt; K1–K12 vẫn đạt; `make check` xanh.

### Vòng 6 – Chi nhánh sập vẫn bán: ghi hộ (`ha/hinted-handoff`)

Hiện chi nhánh chỉ "cô lập lỗi": server chi nhánh chết thì quầy dừng. Vòng này cho quầy bán tiếp bằng **ghi hộ**
(hinted handoff, store-and-forward như Amazon Dynamo; tương tự `pending_txn` và Replay Worker của repo tham khảo).
Đổi lại phải chấp nhận khả năng bán quá tồn, phát hiện lúc áp lại (chọn A trong CAP).

| Việc | File |
|---|---|
| POS mở được khi server chi nhánh sập: trang POS do nginx (hoặc bản sao) phục vụ, không chỉ do `branch_api` | `infra/nginx/`, `web/pos.html` |
| POS gọi chi nhánh lỗi và kết luận đa số là OFFLINE (vòng 5) thì gửi lượt bán lên bản sao (ghi hộ), kèm `request_id`. Bản sao kiểm "tồn tạm tính" = snapshot trừ các lượt ghi hộ chưa áp, lưu vào bảng ghi hộ | `api/routers/replica.py`, `api/services/replica.py`, `db/replica.sql`, `web/pos.html` |
| Chi nhánh khởi động lại ở **RECOVERING**: chưa nhận bán mới; **tự kéo** ghi hộ từ các bản sao (PT-07 giữ nguyên: bản sao không ghi vào CSDL chi nhánh), áp theo thứ tự qua đúng đường bán hàng (`change_stock`, `request_id` chống trùng, PT-08); lượt không đủ tồn ghi REJECTED; xong thì báo bản sao đánh dấu đã áp, chuyển ONLINE | `api/services/branch.py`, `api/workers/` (mới), `db/branch.sql`, `api/main.py` |
| POS hiện rõ đang "ghi hộ qua trung tâm" hay "đang phục hồi"; dashboard hiện số lượt ghi hộ chờ áp, đã áp, bị từ chối | `web/pos.html`, `web/dashboard.html` |

Quy tắc mới, ghi vào `docs/spec.md` mục 8 ở `/test-first`: **PT-14** mỗi lượt ghi hộ được áp vào chi nhánh đúng một
lần, theo thứ tự ghi hộ, trước khi chi nhánh nhận lượt bán mới; lượt không áp được thì REJECTED và hiện ra, không mất
lặng lẽ.

Test viết trước: ghi hộ bị từ chối khi tồn tạm tính không đủ; ghi hộ trùng `request_id` chỉ lưu một lần; áp ghi hộ
hai lần chỉ trừ tồn một lần; áp đúng thứ tự; lượt vượt tồn thật thành REJECTED; ở RECOVERING lượt bán mới bị từ chối
với mã lỗi rõ ràng; gom ghi hộ từ nhiều bản sao không trùng không sót.

Kịch bản mới:
- **K15** – chi nhánh sập vẫn bán: dừng `branch_api` và `branch_db` của B; đa số bản sao kết luận OFFLINE; POS B chuyển
  sang ghi hộ, bán 5 đơn. Bật lại B: RECOVERING, áp đủ 5 lượt, gửi lại lần hai không trừ thêm, rồi ONLINE; 3 dấu vân
  tay khớp. Biến thể: một lượt ghi hộ vượt tồn thật thì REJECTED và hiện trên POS, dashboard.

Giới hạn phải ghi vào `docs/spec.md` mục 6: phân vùng mạng làm POS không gọi được chi nhánh trong khi chi nhánh vẫn
sống (và vẫn bán ở quầy khác) thì hai nơi cùng ghi; có thể bán quá tồn, chỉ phát hiện lúc áp lại. PT-13 làm giảm khả
năng này nhưng không loại bỏ. Cách triệt để (lease kèm fencing token) ghi vào "kiến trúc mục tiêu production".

Xong khi: K15 đạt cả biến thể REJECTED; K1–K14 vẫn đạt; `make check` xanh.

### Vòng 6b – Cảnh báo mọi trường hợp lỗi (`web/failure-alerts`)

Vòng 6 chỉ hiện đủ trạng thái của chính tính năng ghi hộ (đang ghi hộ, đang phục hồi, REJECTED, chưa gom đủ). Vòng
này làm cho **mọi** trường hợp lỗi đã có trong K3–K15 đều có cảnh báo rõ trên dashboard và POS, có ghi lại để xem lại
sau, và có danh mục trong tài liệu để lúc bảo vệ chỉ được "lỗi này hiện ở đâu, nói gì".

| Việc | File |
|---|---|
| Danh mục cảnh báo: mỗi loại lỗi (chi nhánh mất liên lạc / nghi ngờ, đang phục hồi, ghi hộ chờ áp / bị từ chối / chưa gom đủ, broker, cụm mất đa số, sink dừng, gossip lỗi, đối soát, bản sao không liên lạc được, cổng vào chuyển, relay lỗi) một dòng: điều kiện, nơi hiện (dashboard, POS), mức (đỏ, vàng), chữ hiện ra, kịch bản Kxx | `docs/spec.md` hoặc `docs/demo.md` (mục mới) |
| Dashboard và POS hiện đủ danh mục; cảnh báo tự tắt khi hết lỗi | `web/dashboard.html`, `web/pos.html` |
| Nhật ký sự cố: lúc bắt đầu, lúc hết của từng cảnh báo, xem lại được sau khi lỗi đã qua | `web/dashboard.html`; nếu cần lưu phía server thì `api/services/replica.py`, `db/replica.sql` |

Test viết trước: hàm thuần sinh cảnh báo từ trạng thái (selftest dashboard, POS) cho từng dòng của danh mục; phần
server (nếu có) theo pytest. Kịch bản: chạy lại K3–K15, mỗi kịch bản hiện đúng cảnh báo trong danh mục, hết lỗi thì
cảnh báo tắt và còn trong nhật ký.

Xong khi: K3–K15 hiện đúng cảnh báo; K1–K15 vẫn đạt; `make check` xanh.

### Vòng 7 – Production local (`infra/production-local`)

Đưa các thực hành production vào chạy trên một máy, chỉ dùng phần mềm mã nguồn mở, không cloud, không dịch vụ trả
phí. Mỗi phần gắn với một ý lý thuyết. Giới hạn cần nói rõ: một máy vẫn là một miền lỗi. Vòng này cải thiện độ bền
dữ liệu và cách vận hành, không biến một máy thành hệ sẵn sàng cao thật.

| Việc | File |
|---|---|
| Mỗi node thêm standby cho CSDL chi nhánh (`branch_db_standby`), streaming replication có sẵn của Postgres, `synchronous_commit` với `synchronous_standby_names` trỏ standby: lượt bán chỉ báo thành công khi standby đã nhận WAL | `infra/compose.yml`, `infra/compose.local.yml`, `db/` (cấu hình, user replication) |
| `branch_api` và `relay` dùng chuỗi kết nối nhiều host (`host=branch_db,branch_db_standby target_session_attrs=read-write`) để tự nối sang primary mới sau khi promote; không đổi code nghiệp vụ | `infra/compose.yml`, `infra/env/*` |
| Lệnh `make promote N=<x>` (nâng standby thành primary), `make sync-mode N=<x> MODE=sync\|async` | `Makefile`, `scripts/` |
| Vệ sinh vận hành: mật khẩu CSDL ra `.env` (bỏ `app/app` viết cứng), healthcheck cho mọi service, giới hạn RAM/CPU, giới hạn kích thước log, `make backup N=<x>` (`pg_dump` vào `backups/`, thêm vào `.gitignore`) | `infra/compose.yml`, `infra/env/*`, `Makefile`, `.gitignore` |
| ~~Giám sát~~ **cắt ở vòng 7** (duyệt ở `/plan-task`), chỉ ghi vào `docs/spec.md` mục 9. Mô tả cũ: (tuỳ chọn, cắt được nếu thiếu thời gian): profile `observability` gồm Prometheus và Grafana, đọc metrics của Redpanda và Postgres (exporter); một dashboard Grafana dựng sẵn: consumer lag từng bản sao, leader từng phân hoạch | `infra/compose.yml`, `infra/observability/` (mới) |
| "Kiến trúc mục tiêu production" trên giấy: sơ đồ và bảng đánh đổi (CDC thay relay, Kubernetes, LB kép, mTLS, nhiều vùng, Merkle tree) | `docs/spec.md` (mục mới) |
| Nhặt từ vòng 5 vào "kiến trúc mục tiêu": cổng vào bằng một tên DNS trỏ nhiều địa chỉ (nhiều bản ghi A, hoặc VIP/anycast trước các nginx) để cả lần mở trang đầu cũng không phụ thuộc một máy; CORS liệt kê đúng origin thay cho `*` (`docs/spec.md` mục 6) | `docs/spec.md` (mục mới) |
| Nhặt từ rà soát tính thực tế (28/11/2026) vào "kiến trúc mục tiêu": (1) tách edge/core: cửa hàng chỉ chạy `branch_db`, `branch_api`, `relay`; bản sao, broker, nginx đặt ở cloud hoặc datacenter rải nhiều vùng, một cửa hàng mất mạng không làm cụm mất quorum (code đã tách theo `ROLE` và `.env`, chủ yếu đổi compose); (2) hàng đợi tại máy POS khi server cửa hàng chết, gửi lại bằng `request_id`; (3) lease kèm fencing token chống hai nơi cùng ghi (`docs/spec.md` mục 6); (4) TLS cho API và PostgreSQL, khóa riêng từng chi nhánh; (5) triển khai hàng loạt cửa hàng (Ansible, Kubernetes ở edge), NTP bắt buộc; (6) phạm vi: MiniGo chỉ mô phỏng phần tồn kho của POS, không có giá, thanh toán, hóa đơn, nhiều quầy, phân quyền | `docs/spec.md` (mục mới) |

Quy tắc mới, ghi vào `docs/spec.md` mục 8 ở `/test-first`: **PT-12** ở chế độ đồng bộ, lượt bán chỉ báo thành công
khi standby đã nhận WAL; mất primary không mất lượt bán nào đã báo thành công.

Test viết trước: `make config` kiểm mỗi node có standby và chuỗi kết nối nhiều host, mọi service có healthcheck và
giới hạn tài nguyên, compose không còn mật khẩu viết cứng. pytest giữ xanh (CSDL test không cần standby).

Kịch bản mới:
- **K10a** – mất primary chi nhánh: bán liên tục ở CN2, dừng primary, `make promote N=b`. Mọi lượt bán POS đã báo
  thành công vẫn còn (đối chiếu `stock_movement` với kết quả POS); relay đọc outbox từ primary mới và gửi tiếp; dấu
  vân tay 3 bản sao khớp.
- **K10b** – đánh đổi đồng bộ / bất đồng bộ (PACELC): đo `elapsed_ms` của lượt bán ở hai chế độ. Chế độ đồng bộ mà
  dừng standby thì lượt bán treo (chọn nhất quán); chuyển `MODE=async` thì bán lại được, nhưng chấp nhận mất các
  lượt chưa kịp sang standby nếu primary hỏng (RPO > 0).
- (tuỳ chọn) chạy K7a khi bật `observability`, xem leader chuyển và lag tăng giảm trên Grafana.

Xong khi: K10a không mất lượt bán nào đã báo thành công; K10b đo được và ghi số độ trễ hai chế độ vào
`docs/demo.md`; K1–K9 vẫn đạt; `make check` xanh.

### Vòng 8 – Dọn và chốt (`chore/hardening`)

- Sink: thông điệp hỏng (JSON lỗi, thiếu trường) hiện làm sink chết rồi khởi động lại mãi. Ghi vào bảng
  `dead_letter`, commit qua. Test: thông điệp hỏng vào `dead_letter`, sink không ném lỗi.
- `scripts/chaos-check.sh`: tự chạy cut/heal, K7b, K8, K10a, K13, K15 rồi so dấu vân tay 3 bản sao, in ĐẠT / KHÔNG ĐẠT.
  Đo và in thời gian gián đoạn (bao lâu không bán được, không xem được dashboard) và thời gian phục hồi (tới khi 3 dấu
  vân tay khớp) của từng kịch bản, để trả lời "có HA không" bằng số (học theo `scripts/measure` của repo tham khảo
  cùng môn `4ustintr/BTL_Distributed_Application`).
- Sửa các lỗi còn mở ở mục 6: `clock_offset_ms` đổi `::int` sang `bigint` (kèm test heartbeat lệch giờ lớn); POS chỉ
  chuyển cổng khi chính cổng chết (dò `/lb/gateways.json` trước khi chuyển), chi nhánh chậm thì báo chậm chứ không
  chuyển cổng; thử giảm `session.timeout.ms` của sink rồi đo lại K7b, K9.
- Gọn mục 6 thành ba nhóm: "Giả định chưa kiểm", "Giới hạn đã biết", "Lỗi còn mở".
- Cập nhật `docs/spec.md` (ba kênh, cụm broker, giới hạn mới), `db.md`, `api.md`, `demo.md`.

### Vòng 9 – Danh mục và giá do trụ sở quản lý (`feat/catalog-pricing`)

Vì sao: chuỗi bán lẻ thật quản danh mục và giá tập trung (dữ liệu chủ), cửa hàng chỉ bán theo danh mục được phát xuống,
mất mạng vẫn bán bằng danh mục cũ. Hiện MiniGo nạp danh mục cố định từ `db/product.sql`, lượt bán không có giá, nên không
có tổng tiền, không có doanh thu: thiếu tính ứng dụng. Vòng này cũng dựng sẵn phần "chi nhánh nhận sự kiện từ Redpanda"
mà vòng 10 cần.

| Việc | File |
|---|---|
| Danh mục có giá (số nguyên, đồng), trạng thái bán/ngừng bán, phiên bản; nguồn ghi duy nhất là topic compacted `catalog` (khoá = mã hàng). Dashboard gửi thay đổi qua bản sao, bản sao đưa vào topic; chi nhánh và mọi bản sao có consumer `catalog`, chỉ áp phiên bản mới hơn | `db/*.sql`, `common/models.py`, `api/services/*.py`, `api/routers/replica.py`, `api/workers/` (consumer catalog), `infra/compose.yml` (`topic-init` tạo `catalog` với `cleanup.policy=compact`) |
| Lượt bán (kể cả ghi hộ, vòng 6) ghi **giá tại thời điểm bán** vào sổ cái và sự kiện; đổi giá sau không sửa phiếu cũ | `db/branch.sql`, `api/services/branch.py`, `api/services/replica.py` (event_log, ghi hộ) |
| POS: hiện giá, tổng tiền phiếu, không cho bán mặt hàng đã ngừng bán; ghi rõ phiên bản danh mục đang dùng | `web/pos.html` |
| Dashboard: tab **Danh mục** (thêm mặt hàng, đổi giá, ngừng bán, sửa ngưỡng đặt hàng); **doanh thu theo chi nhánh trong ngày** ở Tổng quan; chi nhánh nào đang dùng danh mục cũ | `web/dashboard.html` |
| Chi nhánh mới hoặc mất dữ liệu đọc lại topic compacted từ đầu là có danh mục mới nhất | `api/workers/`, `docs/demo.md` |

Quy tắc mới, ghi vào `docs/spec.md` mục 8 ở `/test-first`: **PT-15** danh mục chỉ có một nguồn ghi (topic `catalog`);
mỗi node áp thay đổi theo phiên bản tăng dần, áp lại hay nhận lệch thứ tự không đổi kết quả; lượt bán ghi giá tại thời
điểm bán, đổi giá sau không sửa phiếu đã có.

Test viết trước: áp thay đổi danh mục lũy đẳng, bỏ phiên bản cũ đến sau; lượt bán và lượt ghi hộ ghi đúng giá lúc bán;
doanh thu tính đúng khi giá đổi giữa ngày; mặt hàng ngừng bán bị chặn bán với mã lỗi rõ ràng; chi nhánh dựng lại danh
mục từ topic.

Kịch bản mới:
- **K16** – trụ sở thêm mặt hàng mới và đổi giá khuyến mãi; quầy ở cả 3 chi nhánh thấy trong vài giây; bán thì tổng tiền
  và doanh thu theo giá mới.
- **K17** – CN2 mất mạng (`make cut N=b`) đúng lúc trụ sở đổi giá: CN2 vẫn bán bằng giá cũ, dashboard ghi CN2 dùng danh
  mục cũ; `make heal` thì CN2 tự cập nhật; doanh thu ghi đúng giá cũ cho các lượt bán lúc mất mạng.

Ngoài phạm vi (ghi vào `docs/spec.md` mục "phạm vi"): thanh toán, hoá đơn, thuế, khuyến mãi theo điều kiện, nhiều quầy.

Xong khi: K16, K17 đạt; K1–K15, K10a–c vẫn đạt; `make chaos-check` vẫn ĐẠT; `make check` xanh.

### Vòng 10 – Điều chuyển hàng giữa chi nhánh bằng Saga (`feat/transfer-saga`)

Vì sao: chi nhánh này sắp hết hàng, chi nhánh kia còn thừa thì chuyển hàng qua lại thay vì đặt nhà cung cấp; phần mềm
quản lý kho thật có "hàng đang đi đường" cho việc này. Đây là **giao dịch trải trên hai chi nhánh**: không dùng được
transaction CSDL, 2PC thì chặn khi một bên mất mạng, nên dùng **Saga** (chuỗi bước, mỗi bước một transaction cục bộ, có
bước bù). Lấp khoảng trống giao dịch phân tán so với repo tham khảo `4ustintr/BTL_Distributed_Application`.

| Việc | File |
|---|---|
| Phiếu điều chuyển với các trạng thái chỉ đi tới: tạo → CN nguồn **xuất** (trừ tồn, biến động `TRANSFER_OUT`) → **đang đi đường** → CN đích **nhận** (cộng tồn, `TRANSFER_IN`); huỷ hoặc quá hạn **trước khi xuất** thì bù (không để lại giữ chỗ); **đã xuất thì không huỷ được** (bước then chốt), muốn trả thì tạo phiếu ngược | `db/*.sql`, `common/models.py`, `api/services/*.py`, `api/routers/*.py`, `api/workers/` |
| Dashboard: **gợi ý điều chuyển** từ bảng "Cần đặt thêm" (chi nhánh thiếu, chi nhánh thừa), nút tạo phiếu; tồn toàn chuỗi tính cả **hàng đang đi đường**; theo dõi phiếu | `web/dashboard.html` |
| POS: CN nguồn thấy phiếu cần xuất, bấm Xuất; CN đích thấy phiếu sắp đến, bấm Nhận | `web/pos.html` |

Quy tắc mới: **PT-16** tổng tồn toàn chuỗi (tại chi nhánh cộng đang đi đường) bảo toàn qua điều chuyển: hàng không mất,
không nhân đôi; mỗi bước áp đúng một lần (gửi lại không trừ hay cộng thêm); trạng thái phiếu chỉ đi tới; sau khi xuất
không huỷ.

Kịch bản mới:
- **K18** – luồng chính: dashboard gợi ý chuyển mì từ CN1 sang CN2, tạo phiếu, CN1 xuất, CN2 nhận; tồn toàn chuỗi không
  đổi trong suốt quá trình.
- **K19** – huỷ hoặc quá hạn trước khi xuất: bước bù chạy, không để lại giữ chỗ; thử huỷ sau khi xuất thì bị từ chối.
- **K20** – CN2 mất mạng lúc hàng đang đi đường: phiếu chờ, CN1 và trung tâm vẫn chạy; có mạng lại thì CN2 nhận được,
  hàng không mất, không nhân đôi.

Cần chọn ở `/plan-task`: biên đạo qua Redpanda (chi nhánh nghe sự kiện của nhau, hợp kiến trúc không có HQ) hay điều
phối (một bên nắm trạng thái phiếu); ai tạo phiếu; nếu quá lớn thì tách 10a (luồng chính, K18, K20) và 10b (huỷ, quá
hạn, giao diện, K19).

Đã chọn ở `/plan-task` (1/12/2026): **Saga biên đạo** qua Redpanda (không có HQ; mỗi bước một chủ: CSDL CN nguồn quyết
`REQUESTED → SHIPPED | CANCELLED` bằng một câu `UPDATE` có điều kiện, CSDL CN đích quyết `SHIPPED → RECEIVED`); dashboard
tạo và huỷ phiếu qua bản sao, bản sao chỉ đưa bản ghi lên topic `transfer` (1 phân hoạch, không compact,
`retention.ms=-1`); chi nhánh phát bước của mình bằng bảng `transfer` làm outbox (relay gửi); `catalog_loop` đọc thêm
topic `transfer`, tiến độ ở `topic_progress`; không giữ chỗ (chỉ trừ lúc xuất); "đang đi đường" là bộ đếm
`transfer_out_total`, `transfer_in_total` trong từng ô, merge cùng ô (tổng toàn chuỗi bảo toàn ở mọi bản sao, dấu vân
tay không đổi); cảnh báo D-25, D-26; làm một vòng, không tách 10a/10b. Tên ở `docs/db.md`, `docs/api.md`, PT-16 và bảng
phương án ở `docs/spec.md`.

Xong khi: K18–K20 đạt; K1–K17 vẫn đạt; `make chaos-check` giữ 8/9 như vòng 9 (cut/heal KHÔNG ĐẠT vì lỗi mở ở mục 6.3,
có từ vòng 6; các kịch bản khác ĐẠT, mất 0); `make check` xanh.

### Vòng 11 – Không chặn quầy sau `heal` khi không có ghi hộ (`fix/recovering-after-heal`)

Vì sao: lỗi mở ở mục 6.3. Sau `make heal N=b`, CN2 vào RECOVERING vài giây (đa số bản sao còn kết luận OFFLINE) và trả
`503 branch_recovering` 2–5 giây, dù không có lượt ghi hộ nào; `make chaos-check` cut/heal vì vậy KHÔNG ĐẠT từ vòng 9.
Hai hướng đã cân nhắc:
- Chi nhánh chỉ vào (hoặc ở lại) RECOVERING khi có ghi hộ PENDING thật ở một bản sao gọi được; `accepting` một mình
  không đủ. Phải đổi PT-14 ở `docs/spec.md` (và chấp nhận một lượt ghi hộ tới đúng lúc chi nhánh vừa ONLINE sẽ áp sau
  lượt bán mới), sửa `next_recovery_state` và test chuyển trạng thái.
- Hoặc nới tiêu chí cut/heal của `scripts/chaos-check.sh`, kèm lý do: trong lúc chia mạng quầy đã bán tại chỗ, chặn thêm
  3–5 giây sau `heal` không thêm bảo đảm nào.

Đã chọn ở `/plan-task` (01/12/2026): hướng thứ nhất, sửa đúng gốc, không nới chaos-check. Chi nhánh **đang ONLINE**
chỉ quay lại RECOVERING khi thấy lượt PENDING; **đang RECOVERING** (vừa khởi động, K15) giữ luật cũ: còn bản sao
`accepting` thì chờ. K14 (`unpause`) theo cách (a): không phân biệt "bị cô lập" với "bị đóng băng"; lượt ghi hộ đang bay
lúc `unpause` được áp ở lần kéo kế tiếp, sau lượt bán mới (ngoại lệ thứ hai của PT-14, `docs/spec.md` mục 6), vẫn đúng
một lần, thiếu hàng thì REJECTED. Chỉ đổi `next_recovery_state`; bản sao (`accepting`, PT-13), POS, `chaos-check.sh`
giữ nguyên.

Xong khi: `make check` xanh; `make chaos-check` ĐẠT 9/9 (cut/heal: quầy gián đoạn 0, mất 0); K3, K4, K14 (không và có
ghi hộ), K15 (cả biến thể REJECTED, hai nơi cùng ghi) chạy tay, có số cửa sổ áp muộn.

## 6. Giả định, giới hạn, lỗi còn mở

Gọn lại ở vòng 8 thành ba nhóm. Mỗi giới hạn có phần giải thích ở `docs/spec.md` mục 6; số đo HA ở `docs/tests.md` mục 4.
Lịch sử từng lần kiểm nằm trong git (bản trước vòng 8 của file này) và `docs/tests.md` mục 3.

### 6.1. Giả định chưa kiểm

- **Máy thật: container gọi được IP overlay của chính máy mình.** Relay máy A gọi broker máy A qua `KAFKA_BROKERS`, bản
  sao A đối soát CN1 qua `BRANCH_URL`, nginx mọi máy gọi `REPLICA_*`, `BRANCH_*` bằng IP overlay, kể cả máy của chính
  nó. Chưa kiểm vì chỉ có một máy.
- **Chạy 2–3 máy thật chỉ cần đổi file env** (mục 7). Mọi số đo hiện có là 3 node trên một máy (một miền lỗi).

### 6.2. Giới hạn đã biết (đã kiểm, giữ nguyên)

- **Redpanda** (vòng 2, 4): `--memory=512M` chạy được nhờ `developer_mode` của image (tắt thì đòi ≥ 1 GB); `developer_mode`
  làm rpk tự thêm `--unsafe-bypass-fsync=true`, phải ghi rõ `=false`; write caching tắt bằng `write_caching_default=false`
  và `-c write.caching=false`; timestamp Kafka là giờ broker nhờ `message.timestamp.type=LogAppendTime`.
- **Metadata Redpanda** (vòng 4, 6b): broker dừng biến khỏi `brokers` ngay, bật lại có lại sau ~6 giây; ISR không dùng
  được; mất đa số thì sau ~2 giây không hỏi được metadata; node bị cô lập nhận danh sách cũ; metadata có thể bỏ sót broker
  còn sống tới 22 giây và lúc bầu leader sink, relay báo lỗi 6–10 giây, nên cảnh báo chờ 30 giây (broker không chạy) và
  15 giây (`BROKER_ALERT_S`).
- **Chế độ một máy** (vòng 1, 5, 6, 6b): compose tự thêm tên service làm alias trên mọi network, nên các node gọi nhau
  bằng alias riêng; `make cut N=a` không làm trình duyệt cùng máy mất cổng A (K13 dùng kill/pause nginx); phân giải tên
  mất ~8 giây khi cut (dashboard có thể chuyển cổng; spec mục 6). Nginx cần ≥ 1.27.3 cho `resolve`.
- **Bộ phát hiện lỗi** (vòng 5): chỉ dựa timeout (SUSPECT từ 8 giây, OFFLINE từ 15 giây), đa số 2/3 trên tổng số bản sao
  cấu hình, góc nhìn cũ quá 15 giây không tính; `docker kill` không bị `restart: unless-stopped` bật lại.
- **Ghi hộ** (vòng 6): dồn về một bản sao (`/replica/<X>/api/handoff`, thứ tự A, B, C), chỉ chuyển khi lỗi mạng hoặc 5xx;
  RECOVERING mà vẫn có bản sao không gọi được thì tự ONLINE sau 60 giây kèm `incomplete` (ngoại lệ của PT-14); mạng chia
  cắt thì hai nơi cùng ghi.
- **Standby CSDL chi nhánh** (vòng 7): chuỗi nhiều host đủ để nối sang primary mới khi có pool `check` và `dns_opt
  timeout:1`; promote bằng tay; mặc định bất đồng bộ (RPO > 0, sự kiện "ma"); đồng bộ mà standby chết thì quầy treo;
  `docker pause` standby không làm mất WAL (muốn thấy RPO > 0 phải cắt mạng standby); mất primary thì lượt bán chờ pool
  30 giây và có thể được ghi vào primary mới sau khi client bỏ cuộc, nên giữ `request_id` là bắt buộc; `make local-up`
  khi đang fence thì báo lỗi `depends_on`: chạy `make rejoin` trước.
- **Vòng 8**: dashboard vẫn chuyển cổng khi quá 4 giây (chỉ POS dò cổng trước); sự kiện thật bị CSDL bản sao từ chối
  (`apply_error`) làm lệch ô đó, đối soát cũng không vá được; không có lệnh phát lại `dead_letter`.
- **Sink đọc tiếp sau khi có lại đa số broker** (vòng 8): ~14 giây với `session.timeout.ms=10000` (trước: 10–13 giây nếu
  mất broker dưới ~45 giây, 55–91 giây nếu lâu hơn). Số tồn không phải chờ: đối soát đã làm 3 bản sao khớp từ lúc mất
  broker; chỉ nhật ký sự kiện đến muộn.

- **Danh mục** (vòng 9): sửa cần đa số broker; hai người sửa cùng mặt hàng thì bản ghi sau thắng (không compare-and-set);
  mất dữ liệu đa số broker thì phải `make local-reset`; compaction không thấy trong lúc demo; doanh thu tính theo dữ liệu
  bản sao đã nhận (K8 thấp hơn mãi); nginx thử lại `PUT` khi 503 (tối đa ~24 giây). Giải thích ở `docs/spec.md` mục 6.
- **Điều chuyển** (vòng 10): CN đích chưa đọc được tin đã xuất thì chưa nhận được (hàng tới trước tin); huỷ từ trụ sở là
  yêu cầu bất đồng bộ, bấm đúng lúc quầy Xuất thì Xuất gần như luôn thắng; hạn đếm từ lúc CN nguồn nhận phiếu, CN nguồn
  chết hẳn thì không ai đếm; "đang đi đường" tạm âm khi tin nhận tới trước tin xuất; dựng lại riêng một chi nhánh hay
  promote bất đồng bộ làm lệch bộ đếm; gợi ý, tạo phiếu không chặn trùng; topic `transfer` giữ vô hạn. Giải thích ở
  `docs/spec.md` mục 6.

### 6.3. Lỗi còn mở

Không còn lỗi mở. Lỗi đã sửa gần nhất:
- ~~**cut/heal của `make chaos-check` không còn "quầy không gián đoạn"** (vòng 9, đo 30/11/2026: 4,0; 2,7; 4,6 giây, 3/3
  lần; mất 0). Sau `make heal N=b`, bản sao A, C còn kết luận CN2 OFFLINE vài giây nên chi nhánh vào RECOVERING (PT-14,
  vòng 6) và trả `503 branch_recovering` 2–4 giây.~~ Sửa ở vòng 11: chi nhánh đang ONLINE chỉ quay lại RECOVERING khi
  thấy lượt ghi hộ PENDING (`next_recovery_state`, PT-14 viết lại); cut/heal quầy gián đoạn 0 (`docs/tests.md` mục 4).

Ba lỗi giao cho vòng 8 đã xử lý:
- (a) `query_nodes` ép `clock_offset_ms` `::int` (đồng hồ chi nhánh lệch quá ~24 ngày thì tràn): đổi sang `bigint`, kèm
  `lag_ms` của `query_events` cùng lỗi (`tests/replica/test_clock_skew.py`).
- (b) POS chuyển cổng vòng quanh khi chi nhánh bị pause (coi "chi nhánh chậm" là "cổng chết"): POS dò `/lb/gateways.json`
  trước khi chuyển (`switchGate`, selftest); K14 pause qua cổng vào giờ đi đường chờ rồi ghi hộ (`docs/demo.md` K14).
- (c) Sink đọc tiếp chậm ~55 giây sau khi có lại đa số broker: khớp giả thuyết consumer group chờ hết phiên. Đo bằng
  `chaos-check` (giữ lỗi 30, 60, 90 giây): với mặc định 45 giây, giữ 30 giây thì 10,6–13,3 giây, giữ 60 giây (K7b) 91,4
  giây, giữ 90 giây (K9) 55,1 giây; đặt `session.timeout.ms=10000`, `heartbeat.interval.ms=3000` thì 14,5 và 14,0 giây.

Việc tiếp theo nằm ở mục 7.

## 7. Để sau, không làm

Để sau (khi xong mục 3), theo thứ tự đề xuất sau vòng 8 (rà soát tính thực tế 28/11/2026). Tên mới (bảng, biến
môi trường, loại biến động) đặt ở `/plan-task` như mọi vòng:
1. Cho bán khi tồn âm ở quầy, kể cả ghi hộ: lượt bán luôn áp, gắn cờ chênh lệch, thêm biến động điều chỉnh kiểm kê;
   vẫn chặn xuất, chuyển kho. Lý do: khách cầm hàng ra quầy là hàng có thật, POS thật không chặn bán. Phải đổi PT-09,
   PT-14 ở `docs/spec.md` trước; đụng K15 biến thể REJECTED, `test_change_stock`, `test_handoff`, POS, dashboard.
2. Khóa nội bộ dùng chung cho heartbeat, ghi hộ, snapshot, digest (hiện không có xác thực nào); đăng nhập thu ngân ở POS.
3. ~~Chuyển kho giữa chi nhánh bằng Saga~~ Thành vòng 10 (mục 5).
4. Migration đánh số thay cho `make reset` khi đổi schema.
5. Gossip so dấu vân tay theo từng chi nhánh, chỉ kéo phần lệch; script sinh nhiều mã hàng để đo lại.
6. ~~Danh mục sản phẩm phát từ trung tâm qua topic compacted `catalog`~~ Thành vòng 9 (mục 5), kèm giá và doanh thu.

- Chạy lại toàn bộ trên 2–3 máy thật khi có máy: chỉ đổi file env, code giữ nguyên.

Không làm:
- keepalived/VIP cho nginx: không chạy qua Docker Desktop trên Windows. Vòng 5 bỏ điểm chết ở cổng vào bằng nginx ở
  mọi node và client tự chuyển cổng, thay cho VIP.
- Nút gây lỗi trên giao diện web: cần mount docker socket vào container, mở lỗ bảo mật. Dùng `make cut/heal`.
- Debezium, Kubernetes, Merkle tree, mTLS: nặng, không trả lời thêm câu hỏi nào; chỉ ghi vào "kiến trúc mục tiêu
  production" (vòng 7). Prometheus/Grafana chuyển thành phần tuỳ chọn của vòng 7.
