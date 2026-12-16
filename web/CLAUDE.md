# web/

HTML + JS thuần, mỗi màn hình một file, không framework, không bước build. FastAPI phục vụ trực tiếp (file nằm
trong image: sửa xong phải build lại, `make local-up` hoặc `make up`).

- `pos.html`: màn hình quầy, do `branch_api` phục vụ. Bố cục thanh bên như dashboard: tên chi nhánh, menu Bán hàng / Nhập hàng
  (`.seg`, `data-mode`), Chuyển hàng, Công cụ demo; phần chính có tiêu đề theo chế độ, ba ô số liệu (`#kpi-items`, `#kpi-low`,
  `#kpi-tr`), bảng hàng; chi nhánh chết thì nginx trả chính file này cho `/cnX/`
  (`@pos_page`, vòng 6, file mount vào nginx nên sửa xong không cần build lại cho đường này). Gọi API bằng đường dẫn
  TƯƠNG ĐỐI (`api/inventory`, không có `/` đầu), vì nginx mở trang này dưới tiền tố `/cn2/`. Dạng phiếu: chế độ Bán hàng / Nhập hàng, ô tìm (gõ mã rồi
  Enter như máy quét), phiếu với số lượng 1–1000 (đúng giới hạn `StockChange`). Thanh toán gửi từng dòng một
  `api/sale` (hoặc `api/receipt`); mỗi dòng giữ một `request_id`: lỗi mạng hoặc mọi lỗi 5xx (vòng 7: 500, 503
  `db_unavailable` lúc chuyển primary) thì giữ mã và khoá dòng để gửi lại không trừ hai lần (PT-08), server từ chối
  (4xx) thì bỏ mã (`settle`). Giữ: dải trạng thái gửi (từ vòng 6b là danh sách cảnh báo), chip RTT, câu "Xử lý tại chỗ trong
  … ms", nút "Bán 20 đơn ngẫu nhiên" (mục Công cụ demo), vì kịch bản K1–K9 dùng. Tự kiểm: `?selftest=1`.
- `dashboard.html`: dashboard trụ sở, do `replica_api` phục vụ. Người dùng là quản lý chuỗi, không phải kỹ thuật viên:
  chữ ở các tab nghiệp vụ và cảnh báo Tổng quan viết bằng từ thường (máy chủ trụ sở, giao dịch, bảng giá, bán hộ…),
  không dùng tên công nghệ (Redpanda, sink, gossip, outbox, heartbeat…); thuật ngữ chỉ còn ở tab Kỹ thuật (`#he-thong`)
  và tooltip ở góc phải trên. Tên tab hiển thị: Tổng quan, Tồn kho, Chuyển hàng, Mặt hàng & giá,
  Lịch sử bán, nhập, Kỹ thuật (hash giữ nguyên). Góc phải trên `.topbar`: chấm `#side-sync` (số liệu chi nhánh) và vệt chữ máy chủ đã trả lời `#served`, chi tiết máy chủ, đường truy cập (`gateText`) nằm ở tooltip. Thanh bên (menu,
  selftest) và bốn tab `#tong-quan` (ô số liệu, bảng chi nhánh, cần đặt thêm hàng), `#ton-kho` (tìm, lọc dưới
  ngưỡng), `#su-kien` (danh sách, truy vết; khung truy vết là thẻ nổi bên phải `#trace` (ẩn tới khi chọn dòng, bảng chiếm cả chiều ngang), đóng bằng nút Đóng, bấm ra ngoài hoặc Esc (`closeTrace`; Esc khi chuông đang mở chỉ đóng chuông)), `#he-thong` (đồng bộ của bản sao đang trả lời, sơ đồ, bảng kỹ thuật
  chi nhánh, bảng bản sao). Tab đang mở nằm trong `location.hash`; `docs/demo.md` mục 5 dùng các tên này. Tab ẩn bằng
  thuộc tính `hidden` (luật `[hidden]` có `!important` vì panel có `display` riêng); mọi tab vẫn được vẽ mỗi lần làm
  mới. Mỗi lần làm mới gọi một `api/overview` để số không bị trộn giữa hai bản sao. Đọc đơn điệu
  (`docs/spec.md` mục 5): chỉ nhận phản hồi mà mọi ô có `last_movement` không cũ hơn số đang hiện (`compareViews`),
  không thì giữ nguyên phản hồi cũ và gắn nhãn bản sao trễ. Phần chỉ có khi mở qua nginx: bảng bản sao và sơ đồ gọi
  `/lb/replicas.json`, `/replica/<X>/api/digest`, `/cn<N>/api/status`; truy vết gọi `/cn<N>/api/movement/{id}` và
  `/replica/<X>/api/trace`. Mở thẳng một bản sao thì chỉ có góc nhìn của bản sao đó.
- Cổng vào (vòng 5): nginx chạy ở mọi node. Mở qua nginx thì trang đọc `/lb/gateways.json` một lần; cổng đang dùng
  không trả lời thì gọi cổng kế tiếp (`gateList`, `nextGate`; khác origin, nginx bật CORS), không tự quay về. Dashboard:
  mọi lời gọi đi qua `getJSON` → `url()` (còn ở cổng đầu thì URL giữ nguyên), `api/overview` chờ tối đa 4 giây,
  chuyển cổng khi lỗi mạng, quá giờ hay 502–504; tooltip vệt máy chủ ghi đường truy cập. POS: mọi lời gọi qua `call()` (chờ 4 giây;
  lỗi mạng hay quá giờ thì dò `/lb/gateways.json` của cổng đó trước, vòng 8: dò được là chi nhánh chậm, không chuyển,
  lỗi tính vào `fails`, P-04 ghi "cổng vào vẫn sống"; dò lỗi mới chuyển, `switchGate`), URL = `apiUrl(cổng, posPrefix(pathname), "api/sale")`; mở thẳng chi nhánh
  thì không có tiền tố, như cũ. Lượt bán lỗi giữa chừng giữ `request_id` (PT-08), không tự gửi lại POST.
- Ghi hộ (vòng 6, PT-14), chỉ khi mở qua nginx: `refresh()` lỗi `HANDOFF_AFTER_FAILS` (2) lần liên tiếp thì hỏi
  `/replica/<X>/api/nodes` (đúng bản sao sẽ ghi hộ). Chế độ `posMode(fails, verdict, recovery.state)`: `local`,
  `waiting` (kết luận chưa OFFLINE: khoá Thanh toán, giữ phiếu), `handoff` (bán qua `/replica/<X>/api/handoff`, bảng hàng
  là tồn tạm tính `stock`, khoá Nhập hàng và Bán 20 đơn), `recovering` (chi nhánh trả 503 `branch_recovering`: khoá
  Thanh toán). Bản sao: thứ tự `/lb/replicas.json`, giữ nguyên tới khi lỗi mạng hoặc 5xx (`nextGate`). Số chi nhánh lấy
  từ `/cnX/` khi `api/info` không trả lời (`branchFromPrefix`). `settle` giữ `request_id` cả khi gặp `branch_recovering`,
  `branch_not_offline`, 502–504. Lượt ghi hộ bị từ chối, phục hồi chưa đủ: cảnh báo P-08, P-07 (vòng 6b).
  Dashboard: `branchState` ghi "Đang phục hồi (cập nhật đơn bán hộ)" khi `recovering`; bảng chi nhánh thêm cột "Bán hộ khi
  mất mạng" (chờ, xong, bị từ chối, `handoffTotals` cộng `digest.handoff` qua các bản sao); phục hồi, ghi hộ chờ áp, bị từ chối là cảnh báo
  D-12..D-15 (vòng 6b, dưới).
- Trạng thái chi nhánh theo kết luận đa số `verdict` (PT-13) ở bảng chi nhánh, ô "Chi nhánh hoạt động", cảnh báo;
  bảng kỹ thuật chi nhánh (tab Hệ thống) có thêm góc nhìn từng bản sao (`views`) và kết luận. SUSPECT ghi "Kết nối chập chờn".
  `alive` (góc nhìn riêng của bản sao đang trả lời) vẫn dùng cho nhãn "số cũ" và sơ đồ.
- Logic thuần (`compareViews`, `relayEdge`, `sinkEdge`, `brokerState`, `gossipEdge`, `branchState`, `alertsFrom`,
  `sortAlerts`, `trackAlerts`, `gateList`, `nextGate`, `handoffTotals`, `handoffText`; POS `settle`, `match`, `posPrefix`,
  `apiUrl`, `gateList`, `nextGate`, `switchGate`, `posMode`, `branchFromPrefix`, `posAlerts`, `loadAcked`, `ackRejected`; vòng 9:
  dashboard `money`, `parseMoney`, `revenueTotal`, `latestCatalog`, `catalogLag`, POS `money`, `canSell`, `ticketTotal`) nhận `now` hoặc
  dữ liệu làm tham số, kiểm bằng `?selftest=1` (chạy tay trong trình duyệt, không nằm trong `make check`). Thêm logic
  thì thêm `check(...)`.
- Màu và font đặt bằng biến CSS ở `:root`.
- Màn hình hẹp: cột grid chứa bảng phải là `minmax(0, 1fr)` (không dùng `1fr` trần), bảng rộng cuộn trong
  `.table-wrap`; nếu không, bảng `white-space: nowrap` kéo cả trang tràn ngang. Kiểm ở cỡ 375px.
- Cảnh báo (vòng 6b, danh mục D-01..D-28, P-01..P-16 ở `docs/demo.md` mục 5): dashboard `alertsFrom(input, now)` tính
  cảnh báo gốc từ overview, digest mọi bản sao, `/cn<N>/api/status`, dò cổng; mỗi sự cố một id cố định, hệ quả (`parent`)
  gộp vào "kéo theo"; `trackAlerts(state, alerts, now)` chống nháy (`ALERT_CONFIRM`), mốc "từ" (server, hoặc "~" trang
  thấy), `hold`/`ttl`, nhật ký sự cố (`localStorage` `minigo.incidents`, thẻ "Nhật ký sự cố" ở tab Hệ thống). Danh sách
  `#sys-alert` nằm trong khung thả xuống của nút chuông `#bell` (góc phải trên, `#bell-count` đỏ khi có lỗi nặng, `setNotif`); nút × ẩn từng thông báo, "Ẩn tất cả", "Hiện lại" (`visibleAlerts`, khoá `alertKey` = id + `start` của dòng nhật ký do `trackAlerts` trả, `localStorage` `minigo.dismissed`, bỏ sau 1 ngày): sự cố mới hoặc nặng lên thì hiện lại; D-19 ở `#conn-error`, D-20 ở `#mono`. Lúc D-19 (`connSince`) `refresh` dừng sớm: giữ nguyên màn hình, cảnh báo đang có, chỉ thêm D-19 (có thể chính máy đang xem mất mạng: không báo giả cổng, bản sao); chấm `#side-sync` xám; kết nối lại thì xoá `gateDown`, dò lại. Dò cổng `probeGates` mỗi `GATE_PROBE_S` giây
  (`GET <cổng>/lb/gateways.json`). POS: `posAlerts(ctx, now, seen)` vẽ vào `#link` trong khung thả xuống của nút chuông
  `#bell` (cùng chip RTT `#links`; đầu trang chỉ còn nhãn `#sync` viết bằng lời thường, người dùng là thu ngân), "Đã biết" cho
  lượt ghi hộ bị từ chối (`loadAcked`, `ackRejected`, `localStorage` `minigo.rejectedAck`). Thêm cảnh báo: thêm dòng danh
  mục, thêm `check` trong selftest, không gọi mạng trong hàm thuần. Vòng 7: D-21 (`standby:<N>`), P-11 (`standby`) từ
  `status.db`: primary không có standby `streaming`; vàng khi async, đỏ khi sync (lượt bán treo). Vòng 8: D-22 (`deadletter`)
  từ `dead_letters`, `last_dead_letter_at` trong digest: thông điệp hỏng trong 5 phút, một dòng cho mọi bản sao; tổng số
  ở thẻ đồng bộ tab Hệ thống.
- Tab Sự kiện xếp theo lúc bản sao nhận (`received_at`), nên cột giờ cũng là lúc nhận, kèm ngày khi không phải hôm
  nay; giờ chi nhánh ghi nằm ở tooltip và truy vết.
- Danh mục và giá (vòng 9, PT-15): POS cột Giá, nhãn "Ngừng bán" (nút Thêm khoá ở chế độ Bán, `canSell`), mỗi dòng phiếu
  "giá × số lượng", "Tổng tiền" (`ticketTotal`, tiền là số nguyên, `money`), thông báo sau thanh toán theo `unit_price`
  server trả, "Danh mục phiên bản N" ở đầu trang (`#catver`), cảnh báo P-12 (gộp vào P-01 khi relay cũng lỗi). Dashboard:
  tab `#danh-muc` (form thêm/sửa, bảng danh mục, nút Sửa / Ngừng bán / Bán lại; `PUT api/catalog/{id}` qua `putJSON`,
  cùng cơ chế cổng `url()`; `parseMoney` nhận "15.000"); ô `#kpi-revenue` "Doanh thu hôm nay" ghi "n lượt bán trên toàn chuỗi"
  (`revenueTotal`); bảng chi nhánh thêm cột Doanh thu hôm nay, Bảng giá ("bản 2 (chưa cập nhật)"); phiên bản mới nhất
  `latestCatalog` (bản sao đang trả lời và mọi digest), chi nhánh cũ `catalogLag`; cảnh báo D-23 (gộp vào `branch:N`),
  D-24 (gộp vào `sink-lost:X`). Tồn kho gắn nhãn "Ngừng bán".
- `routers/*.py` trả trang với `Cache-Control: no-cache`: build lại image là trình duyệt thấy giao diện mới.
- Điều chuyển (vòng 10, PT-16): dashboard tab `#dieu-chuyen` (form tạo phiếu `#tr-form`: từ, tới, mặt hàng, số lượng,
  hạn xuất; ô mặt hàng ghi tồn CN gửi, CN nhận theo `overview.inventory` (`trProductText`, `fillTrProducts`, dòng `#tr-stock` dưới form); `PUT api/transfer/{id}` qua `putJSON`, id do trang sinh `newTransferId`; bảng `#tr-table`, nút Huỷ chỉ khi
  phiếu còn chờ xuất: `POST api/transfer/{id}/cancel` qua `sendJSON`); thẻ "Cần đặt thêm hàng" có nút gợi ý dưới tên mặt
  hàng (`suggestTransfers`: nguồn thừa nhiều nhất, giữ lại gấp đôi ngưỡng; bỏ chỗ đã có phiếu đang mở), bấm thì điền form
  và mở tab; tab Tồn kho cột "Đang đi đường" (`in_transit`), "Toàn chuỗi" gồm hàng đang đi đường; ô `#kpi-total` ghi "gồm n
  đang đi đường"; chữ trạng thái `transferText`; cảnh báo D-25 (`transfer-stuck:<id>`, `TRANSFER_STUCK_S` 60, gộp vào
  `branch:<CN đích>`), D-26 (`transfer-expired:<id>`, ttl 5 phút). POS: thẻ `#transfers-card` trên bảng hàng (ẩn khi không có phiếu), và màn Chuyển hàng riêng (`#nav-transfer`, `view = "transfer"`,
  lớp `body.view-transfer` ẩn bảng hàng, luôn hiện thẻ kèm dòng trống); số phiếu cần bấm ở `#tr-count` (thanh bên) và ô `#kpi-tr` (`transferActions`:
  CN nguồn nút Xuất khi phiếu chờ xuất, CN đích nút Nhận khi đã biết phiếu đã xuất), đọc `api/transfer` sau khi
  inventory, status trả lời (lỗi thì giữ danh sách cũ, không tính là chi nhánh lỗi), chi nhánh không trả lời thì ẩn; nút
  khoá khi không ở chế độ `local`. Xuất/Nhận lũy đẳng theo phiếu: lỗi mạng thì bấm lại an toàn.
- Lịch sử bán, nhập: dashboard tab `#su-kien` có nút lọc `.ev-filter` Bán / Nhập / Điều chuyển (`TRANSFER`: so tiền tố, gồm cả hai chiều; đang lọc thì `loadFiltered` gọi `api/events?move_type=`, lọc trong CSDL; `filterEvents` chỉ tạm lọc 30 dòng của overview; bấm lại nút đang chọn thì
  về danh sách chung); POS màn riêng `#nav-history` (`view` = `pos` | `transfer` | `history`, lớp `body.view-history`,
  thẻ `#history-card`, nút `.h-filter` Bán / Nhập / Điều chuyển, `filterMoves`, `renderPager` dùng chung với bảng hàng), đọc `api/movements` khi mở màn
  và mỗi lần làm mới lúc đang mở; chi nhánh không trả lời thì không hiện số cũ. Cả hai: số lượng không ghi dấu, nền đỏ
  nhạt là hàng ra (`.q.out`), xanh nhạt là hàng vào (`.q.in`); chữ loại `MOVE_TEXT`; dòng chuyển hàng ở dashboard ghi cột Chi nhánh theo chiều đi "CN gửi → CN nhận" (chi nhánh của dòng đậm, bên kia nhạt; `transferPartner` đoán theo `overview.transfers`: cùng chi nhánh, mặt hàng, số lượng, chỉ ghi khi các phiếu khớp về một chi nhánh, không thì chỉ ký hiệu `⇄` `.tr-ico`); POS cột Loại "Chuyển cho CNx" / "Nhận từ CNx" theo `partner_branch` của `api/movements` (chính xác, nối `transfer.movement_id`).
- Biểu đồ Tổng quan (`#sales-card`, dưới ô số liệu): doanh thu theo ngày (cột HTML, `.colchart`) và 8 mặt hàng bán chạy
  (thanh ngang `.hbar`), một màu `--accent`; lọc chi nhánh, mặt hàng (`fillSalesFilters` từ overview), khoảng ngày (nút
  Hôm nay / 7 / 30 ngày hoặc chọn ngày, `lastDays`); `loadSales` gọi `api/sales` qua `fetchWithTimeout` khi đổi lọc và mỗi
  `SALES_EVERY_MS`; trục `niceMax`, tiền rút gọn `compact` ("1,5 triệu"); chú thích `#chart-tip` khi rê chuột hoặc Tab qua
  cột; "Xem dạng bảng" `#days-table`.
- Yêu cầu thêm hàng (vòng 12): POS màn Chuyển hàng thẻ `#request-card` (form `#request-form`: mặt hàng, số lượng;
  `POST api/stock-request`, mã `reqId` giữ khi lỗi mạng/5xx để gửi lại không tạo yêu cầu thứ hai; danh sách `#requests`, chữ
  `requestText`: chỉ ba tình trạng Chờ xử lý / Đã duyệt / Đã huỷ, chi tiết phiếu ở tooltip); đọc `api/stock-request` mỗi lần làm mới (như `api/transfer`); P-13 (`stock-declined:<id>`) khi trụ sở báo
  không đủ hàng; phiếu cần xuất có thêm nút Từ chối (`data-reject`, hỏi `confirm`, `POST api/transfer/{id}/reject`).
  POS báo CN nhận (chỉ phiếu `to_branch` = mình, theo `age_s` của `api/transfer`): P-14 (`transfer-shipped:<id>`, mức `info`:
  viền xanh, không tính là sự cố ở nhãn `#sync`) khi phiếu đã xuất, P-15 (`transfer-cancelled:<id>`) khi phiếu huỷ, chữ lý do
  theo `reason`; P-16 (cùng id) báo CN gửi khi trụ sở huỷ phiếu (`reason` = `cancelled`). Form tạo phiếu chặn số lượng lớn hơn tồn CN gửi theo overview (`sourceQty`; server cũng 422
  `insufficient_stock`), Tạo phiếu từ yêu cầu điền số lượng không quá tồn CN gửi.
  Dashboard tab Chuyển hàng thẻ `#req-card` (`renderRequests(mergeRequests(cũ, mới))`: gộp qua các bản sao, giữ bước
  xa nhất từng thấy (trạng thái chỉ đi tới), bản sao code cũ không có `stock_requests` thì giữ nguyên; đang trỏ chuột/focus trong bảng thì không vẽ lại; `requestState`: chờ trụ sở / đang chuyển / đã nhận x/y / đã
  báo; nút Tạo phiếu điền form, CN gửi `requestSource`, `trRequest` gắn `stock_request_id` khi vẫn đúng CN nhận, mặt hàng;
  nút Báo không đủ hàng `POST api/stock-request/{id}/decline`, `#req-msg`); `transferText` có "CNx từ chối"; cảnh báo D-27
  (`transfer-rejected:<id>`), D-28 (`stock-request:<id>`); chấm tab vàng khi có yêu cầu chờ.
- POS ẩn thông báo: nút × mỗi dòng, "Ẩn tất cả" (`#notif-hide-all`), "Hiện lại" (`visiblePos(list, dismissed, prune)`:
  nhớ id kèm mức, `localStorage` `minigo.posDismissed<tiền tố /cnX/>`; nặng lên thì hiện lại; hết thì quên, chỉ xét khi chi
  nhánh trả lời). Lượt ghi hộ bị từ chối không có ×, vẫn tắt bằng "Đã biết".

Quy tắc chung xem CLAUDE.md ở gốc repo.
