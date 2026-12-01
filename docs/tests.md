# Kiểm thử

Một việc chỉ coi là xong khi test của nó xanh và kịch bản demo của nó chạy tay đạt. Kết quả khác mong đợi thì sửa
code, không sửa kỳ vọng.

## 1. Quy ước

- pytest chạy trong container (ảnh `test` của `api/Dockerfile`), trên PostgreSQL thật `kho_test`
  (`infra/compose.test.yml`). Lý do: các quy tắc PT-02, PT-04, PT-05, PT-09 được ép bằng transaction, khoá chính và
  câu `UPDATE` có điều kiện; giả lập CSDL không bắt được lỗi ở đúng chỗ đó.
- Lệnh: `make test` (một thư mục: `make test T=tests/replica`); `make check` = kiểm tra file compose + pytest.
- `tests/conftest.py`: dựng schema từ `db/*.sql` mỗi phiên; mỗi test bắt đầu với CSDL trống. Chi tiết ở
  `tests/CLAUDE.md`.
- Đặt tên: `tests/<module>/test_<thành_phần>.py`, `<module>` trùng tên file trong `api/services/` (`branch`,
  `replica`). Docstring mỗi test ghi mã quy tắc (`"""PT-04: ..."""`).
- Không `sleep`, không gọi mạng thật. Phần gọi node khác tách thành hàm nhận dữ liệu đã lấy về.
- Hạ tầng (compose, nginx, script) kiểm bằng `make config` và kịch bản chạy tay ở `docs/demo.md`. `make config` chạy
  `docker compose config -q` với 3 file `may-*` (kèm `infra/env/secrets.env.example`) và `compose.test.yml`, rồi
  `scripts/net.sh check` (các hàm `check`, `cluster`, `prod`, `secrets`):
  - Mạng một máy: 3 file `local-*` hợp lệ, cổng host không trùng; mỗi node có alias riêng `branch-<x>`, `replica-<x>`,
    `redpanda-<x>` trên `minigo-wan`, không gọi node khác bằng tên service; mọi service nối `minigo-wan` có
    `ipv4_address` trong `10.210.0.2`–`.127`, không trùng giữa các node; console, topic-init nối `minigo-wan`.
  - Cụm broker (cả `local-*` lẫn `may-*`): `KAFKA_BROKERS`, `BROKER_SEEDS` đủ 3 broker, cùng host, giống nhau ở 3 file;
    `BROKER_HOST` mỗi node khác nhau và nằm trong danh sách; `COMPOSE_PROFILES` có `broker`; một máy: `--node-id` =
    `BRANCH_ID`, broker không publish cổng.
  - Kênh trực tiếp: `replica_api` có `REPLICA_URLS`, `dns_opt timeout:1`; `BRANCH_URL` là `http://branch-<x>:8000`
    (một máy) hoặc `http://<BROKER_HOST>:8001` (máy thật).
  - Cổng vào: nginx ở mọi node (không thuộc profile), đủ 6 địa chỉ `REPLICA_*`, `BRANCH_*` (`may-*`: IP overlay);
    `GATEWAYS` giống nhau ở 3 file mỗi chế độ và chứa cổng của chính node; template có `resolver 127.0.0.11`, mọi
    `server ${...}` có `resolve`, `proxy_pass` chỉ trỏ upstream, CORS, `/lb/gateways.json`, `location = /cnX/` với
    `@pos_page`; compose mount `web/pos.html` vào nginx.
  - Production local (6 file env): `branch_db_standby` (volume, `PG_PRIMARY_HOST=branch_db`), cả hai Postgres chi nhánh
    chạy `pg-start.sh`, `branch_db` mount `replication.sh`; `DATABASE_URL` của `branch_api`, `relay` là chuỗi nhiều host
    `target_session_attrs=read-write`, có `dns_opt timeout:1`; mọi service trừ `topic-init` có healthcheck (api không
    gọi `/health`, relay/sink kiểm `/tmp/alive`), `mem_limit`, `cpus`, log `max-size`; redpanda 1g; image Postgres
    `postgres:16.16-alpine`; không còn `app:app`, mật khẩu lấy từ `${DB_PASSWORD:?`, `${REPLICATION_PASSWORD:?`;
    `may-*.env` có hai dòng mật khẩu trống, file mẫu đủ khoá.
  - Script và file không commit: có `db/*.sh`, `scripts/db.sh`, `scripts/k10.sh`, `scripts/chaos-check.sh`; lệnh make
    `promote rejoin sync-mode backup db-status chaos-check`; `infra/env/local-secrets.env` không bị track;
    `.gitignore` bỏ qua `local-secrets.env`, `backups/`, `.k10-*.log`, `chaos-results/`.
- Đo HA: `make chaos-check` (vòng 8) chạy trên hệ 3 node một máy đang chạy, khoảng 15–20 phút, nên không nằm trong
  `make check`. Kết quả và bảng HA theo tầng ở mục 4.
- Giao diện: repo không có công cụ test JavaScript. Logic thuần của `web/dashboard.html` và `web/pos.html` (danh sách
  hàm ở `web/CLAUDE.md`: đọc đơn điệu, màu cạnh sơ đồ, trạng thái chi nhánh, chọn cổng vào, chế độ ghi hộ, kết quả gửi
  một dòng phiếu, danh mục cảnh báo D-01..D-22, P-01..P-11 mỗi dòng ít nhất một kiểm) kiểm bằng `?selftest=1`: mở
  `http://localhost/?selftest=1` hoặc `http://localhost/cn2/?selftest=1`, thanh bên / dưới phiếu ghi "Selftest: n/n đạt"
  (và in ra console). **Chạy tay, không nằm trong `make check`.** Phần hiển thị kiểm bằng kịch bản chạy tay; phần server
  phục vụ giao diện (`/api/trace`, `/api/movement/{movement_id}`, `kafka_ts`, `brokers_up`, `last_movement`,
  `dead_letters`) có pytest như mọi phần khác.

## 2. Quy tắc và test chứng minh

| Mã | Test | Trạng thái |
|---|---|---|
| PT-01 | — (kiểm khi tự duyệt: không có lời gọi mạng trong `services/branch.py`) | — |
| PT-02 | `tests/branch/test_change_stock.py`: `test_sale_writes_inventory_ledger_and_outbox_together`, `test_oversell_is_rejected_and_leaves_no_event` | xanh |
| PT-03 | `tests/branch/test_relay.py`: `test_relay_marks_sent_only_after_send_succeeds`, `test_relay_send_failure_marks_nothing`, `test_event_written_during_send_stays_unsent`, `test_empty_outbox_does_not_call_send`; `tests/branch/test_movement.py` (vòng 4): `test_movement_shows_ledger_row_not_yet_sent`, `test_movement_sent_at_set_after_relay_confirms` | xanh |
| PT-04 | `tests/replica/test_apply_event.py`: `test_duplicate_event_is_ignored`, `test_event_already_patched_by_gossip_is_logged_without_overwrite`; `tests/replica/test_merge_cells.py::test_merge_is_idempotent`; `tests/replica/test_trace.py` (vòng 4): `test_kafka_timestamp_is_stored_and_traced`, `test_duplicate_keeps_first_kafka_position`, `test_event_logged_after_patch_shows_both` | xanh |
| PT-05 | `tests/replica/test_apply_event.py`: `test_older_event_arriving_late_does_not_overwrite_newer`, `test_newer_event_from_kafka_takes_over_patched_cell`; `tests/replica/test_merge_cells.py::test_merge_does_not_overwrite_newer_or_equal_cell`; `tests/replica/test_gossip.py::test_cell_where_this_replica_is_ahead_is_never_patched`; `tests/replica/test_trace.py` (vòng 4): `test_unknown_event_is_missing`, `test_skipped_event_is_superseded`, `test_inventory_exposes_cell_version`; vòng 8: `tests/replica/test_clock_skew.py` (3 trường hợp: heartbeat lệch giờ ±30 ngày không tràn `clock_offset_ms`, sự kiện có `node_time` cách 30 ngày không tràn `lag_ms` ở `/api/events`, `/api/overview`; đồng hồ chỉ để hiển thị) | xanh |
| PT-06 | `tests/replica/test_dead_letter.py` (vòng 8, 18 trường hợp): JSON lỗi, thiếu trường, sai kiểu (7 ca: chuỗi thay số, `move_type` lạ, `node_time` không phải thời điểm, mã 0, mảng, `null`, chuỗi), CSDL từ chối vĩnh viễn (mã hàng không có) vào `dead_letter` kèm phân hoạch, offset, nội dung thô, lý do, không áp gì; nhận lại cùng thông điệp chỉ lưu một lần; thông điệp đúng vẫn áp; lỗi CSDL tạm thời (`OperationalError`, `PoolTimeout`, `InterfaceError`) và lỗi code (`ProgrammingError`) ném ra, không vào `dead_letter`; byte NUL, UTF-8 hỏng ghi được; `/api/stats`, `digest` có `dead_letters`. Thứ tự "ghi CSDL rồi mới commit", "lỗi tạm thời thì seek về đúng offset" nằm trong `workers/sink.py`: kiểm bằng K6, K7a, K7b (không mất sự kiện, bản trùng bị bỏ qua) và chạy tay mục "Thông điệp hỏng" (`docs/demo.md`) | xanh; chạy tay xem `docs/tests.md` mục 3 (vòng 8) |
| PT-07 | `tests/branch/test_snapshot.py`: `test_branch_snapshot_matches_inventory_and_ledger`, `test_branch_snapshot_writes_nothing`; `tests/replica/test_gossip.py::test_branch_snapshot_with_wrong_branch_id_is_rejected`; vòng 4: `tests/branch/test_movement.py`: `test_unknown_movement_is_404`, `test_movement_writes_nothing`, `tests/replica/test_trace.py::test_cell_patched_by_reconcile`; phần "không ghi về chi nhánh, không gọi CSDL chi nhánh" kiểm khi tự duyệt (`workers/gossip.py` chỉ `GET`) | xanh |
| PT-08 | `tests/branch/test_change_stock.py::test_same_request_id_is_applied_once` | xanh |
| PT-09 | `tests/branch/test_change_stock.py::test_oversell_is_rejected_and_leaves_no_event` | xanh |
| PT-10 | `tests/replica/test_merge_cells.py` (4 test: giao hoán, lũy đẳng, không ghi đè ô mới hơn hoặc bằng, đếm ô vá và `source`); `tests/replica/test_gossip.py`: vá sau 2 lần kiểm (`test_first_mismatch_only_remembers_cells_ahead`, `test_sink_catching_up_between_checks_patches_nothing`, `test_cell_still_behind_after_two_checks_is_patched_with_latest_value`, `test_normal_sink_lag_never_counts_as_patched`), ghi trao đổi (`test_replica_snapshot_merge_records_exchange_and_counts_patched`, `test_peer_error_keeps_last_ok_and_first_failure`, `test_invalid_cell_from_peer_is_rejected_and_writes_nothing`), đối soát (`test_branch_snapshot_merge_marks_reconcile`, 4 test `reconcile_targets`: chưa kiểm/đang được, mất < 15 giây, chỉ chi nhánh sống có `branch_url`, sink chết), endpoint và dashboard (`test_snapshot_endpoint_lists_cells`, `test_heartbeat_stores_branch_url`, `test_heartbeat_rejects_non_http_branch_url`, `test_digest_and_inventory_expose_sync_state`, `test_source_is_not_part_of_fingerprint`); truy vết ô vá không có dòng `event_log` (vòng 4, `tests/replica/test_trace.py`: `test_cell_patched_by_gossip_has_no_log_row`, `test_older_event_covered_by_gossip_patch`) | xanh |
| PT-12 | Nhân bản đồng bộ là cấu hình Postgres, không có pytest (CSDL test một Postgres): chứng minh bằng K10a (`scripts/k10.sh verify`: thiếu 0 lượt đã báo thành công). pytest phần ứng dụng: `tests/branch/test_db_status.py` (vòng 7, 6 trường hợp: `summarize_db` primary/async không standby, sync có standby streaming, `catchup` chưa tính, mọi chuỗi khác rỗng là sync, `role` standby; `/api/status` trường `db` trên CSDL thật); `tests/branch/test_db_unavailable.py` (PT-08 lúc chuyển primary, 5 trường hợp: `OperationalError` ở `/api/sale`, `/api/receipt`, `/api/inventory` thành 503 `db_unavailable`; COMMIT xong mà mất trả lời thì gửi lại cùng `request_id` ra `replayed`, trừ một lần; pool thay kết nối đã bị giết trước khi dùng). POS `settle` giữ `request_id` với mọi 5xx, P-11, dashboard D-21: `?selftest=1` | xanh |
| PT-13 | `tests/replica/test_failure_detector.py` (vòng 5, 25 trường hợp): ngưỡng theo tuổi heartbeat (`test_state_thresholds_follow_heartbeat_age`: 0 và 7,9 giây ONLINE, 8 và 14,9 SUSPECT, 15 và 60 OFFLINE); đa số trên tổng số bản sao (`test_two_of_three_offline_is_offline`, `test_one_of_three_offline_is_not_offline`, `test_two_offline_with_dead_replica_is_still_offline`, `test_isolated_replica_cannot_conclude_offline`, `test_no_quorum_either_way_is_suspect`, `test_two_online_with_dead_replica_is_online`); endpoint (`test_views_endpoint_reports_own_state`, `test_views_endpoint_writes_nothing`); góc nhìn bản sao khác (`test_peer_view_upserts_latest_state`, `test_invalid_peer_view_writes_nothing`: trạng thái lạ, tuổi âm, thiếu trường, một dòng hỏng thì không ghi dòng nào); `query_nodes` (`test_nodes_show_own_state_views_and_verdict`, `test_only_this_replica_lost_contact_keeps_verdict_online`, `test_stale_peer_view_is_ignored`, `test_isolated_replica_without_peer_views_is_only_suspect`, `test_peer_view_of_other_branch_does_not_leak`). Các test `reconcile_targets` cũ giữ nguyên: đối soát vẫn theo góc nhìn riêng (K9 không đổi) | xanh |
| PT-14 | `tests/branch/test_handoff.py` (vòng 6, 33 trường hợp; vòng 11 thêm 5, thành 38): áp đúng một lần (`test_apply_twice_deducts_once`, `test_applied_handoff_goes_out_like_a_sale`), thứ tự (`test_apply_follows_handoff_order_within_replica`, `test_handoff_id_not_list_position_decides_order`, `test_replicas_applied_in_configured_order`), vượt tồn thật thành REJECTED và quyết định chốt (`test_real_oversell_becomes_rejected_and_is_recorded`, `test_rejected_decision_is_final_even_after_restock`, `test_unknown_product_is_rejected`), gom nhiều bản sao (`test_collect_from_many_replicas_no_duplicate_no_loss`), ack sau commit (`test_ack_only_after_commit_and_to_every_holder`, `test_unexpected_error_stops_and_acks_only_done`, `test_ack_failure_for_one_replica_does_not_block_others`), dữ liệu hỏng (`test_invalid_data_from_replica_is_not_applied`), luồng không chết (`test_recovery_once_survives_any_error_and_records_last_run`), RECOVERING chặn ghi (`test_sale_rejected_while_recovering` ×3, `test_sale_rejected_when_recovery_loop_is_stale`, `test_reads_still_work_while_recovering`), chuyển trạng thái (`test_recovery_state_transitions`, 16 trường hợp; vòng 11: đang ONLINE thì `accepting` một mình không kéo về RECOVERING (vừa `unpause`, sau `heal`, đang `cut`), có PENDING thì vẫn RECOVERING; đang RECOVERING lúc khởi động còn chờ `accepting`), sau `heal` không ghi hộ vẫn bán được (`test_sale_not_blocked_after_heal_without_handoff`), lượt ghi hộ tới sau khi đã ONLINE áp muộn theo cùng luật: sau lượt bán mới, thiếu tồn thật thì REJECTED, ghi lại, ack (`test_handoff_arriving_after_online_is_applied_late_by_same_rules`), `/api/status` (`test_status_shows_recovery_and_rejected_items`); `tests/replica/test_handoff.py` (15 trường hợp): nhận khi OFFLINE, tồn tạm tính, 409 khi chưa OFFLINE, 404, trùng `request_id`, bắt buộc `request_id`, kéo về theo `handoff_id` kèm `accepting`, `counts`, `stock`, `accepting` tắt khi chi nhánh về, ack một lần, ack sai chi nhánh, lượt đã chốt không trừ tồn tạm tính, `recovering` trong `nodes`, `digest.handoff`. Logic POS (`posMode`, `settle` giữ `request_id`) và dashboard kiểm bằng `?selftest=1` | xanh |
| PT-15 | `tests/branch/test_catalog.py` (vòng 9, 11 trường hợp): áp lũy đẳng (`test_apply_catalog_is_idempotent`), phiên bản cũ đến sau bị bỏ (`test_older_version_arriving_late_is_ignored`), mặt hàng mới có tồn 0 và đúng một INIT qua outbox kể cả khi áp lại (`test_new_product_gets_zero_stock_and_one_init_event`), chi nhánh mới dựng lại danh mục từ topic compacted, đọc trùng và đảo thứ tự, offset bắt đầu = phiên bản lớn nhất (`test_fresh_branch_rebuilds_catalog_from_topic`), bản ghi sai dạng không ghi gì (6 ca: giá âm, giá lẻ, giá chuỗi, tên rỗng, mã 0, ngưỡng âm), `/api/inventory` có giá, trạng thái, `/api/status` có `catalog`; `tests/branch/test_pricing.py` (9): giá lúc bán vào sổ cái, payload, phản hồi; đổi giá sau không sửa lượt cũ; gửi lại cùng `request_id` trả đúng giá cũ (PT-08); INIT, nhập hàng không có giá; ngừng bán thì 409 `product_discontinued`, không ghi gì; ngừng bán vẫn nhập được; Bán 20 đơn bỏ mã ngừng bán; ghi hộ áp lại bằng giá bản sao chốt, không theo giá chi nhánh; lượt ghi hộ đã nhận vẫn áp dù mặt hàng đã ngừng bán; `tests/replica/test_catalog.py` (16): bản sao áp lũy đẳng, bỏ phiên bản cũ, không tự tạo ô; `publish_catalog` gửi trạng thái đầy đủ, trả phiên bản = offset + 1, không ghi CSDL; broker lỗi thì 503 `catalog_unavailable`; `PUT /api/catalog/{id}` gọi publisher; 6 ca body sai (giá âm, lẻ, chuỗi, quá trần, tên rỗng, ngưỡng âm) và mã hàng 0, âm trả 422, không gửi gì; **lượt bán mã mới tới trước bản ghi danh mục không bị mất** (áp, không `dead_letter`, tên tạm rồi tên thật); gossip, đối soát nhận ô của mã chưa có trong danh mục; `event_log` giữ `unit_price`; heartbeat `catalog_version` vào `nodes`, overview có `catalog`, `catalog_version`, digest `catalog`; `tests/replica/test_revenue.py` (4): doanh thu theo giá lúc bán khi đổi giá giữa ngày; bỏ lượt hôm qua, INIT, nhập; sự kiện trùng tính một lần; lượt ghi hộ tính theo giá đã chốt, REJECTED không tính; `tests/replica/test_handoff.py` thêm 2: lượt ghi hộ chốt giá của bản sao lúc nhận, mặt hàng ngừng bán thì 409. `tests/replica/test_dead_letter.py`: ca `apply_error` đổi từ "mã hàng không có" (không còn là lỗi vì bỏ khoá ngoại) sang `qty_delta` tràn kiểu INT, assert giữ nguyên. POS `ticketTotal`, `canSell`, P-12, dashboard `parseMoney`, `revenueTotal`, `catalogLag`, D-23, D-24: `?selftest=1` | xanh |
| PT-16 | `tests/branch/test_transfer.py` (vòng 10, 29 trường hợp): nhận phiếu không đổi tồn (không giữ chỗ), tiến độ `topic_progress` cùng transaction; xuất trong MỘT transaction (tồn −qty, `transfer_out_total` +qty, TRANSFER_OUT không giá, outbox mang bộ đếm, bước chờ relay); **xuất hai lần, nhận hai lần chỉ áp một lần** (`replayed`); nhận khi chưa biết đã xuất: 409; chỉ CN nguồn xuất, chỉ CN đích nhận, phiếu lạ 404; thiếu tồn: 422, phiếu vẫn REQUESTED (PT-09); CN đích chưa có dòng tồn: 404, nhận lại được; RECOVERING: 503 (PT-14); CHECK sổ cái không cho TRANSFER có giá; **huỷ trước khi xuất thì bù, tồn và sổ cái không đổi, xuất sau đó 409**; **huỷ sau khi xuất bị bỏ**; CN đích bỏ qua lệnh huỷ; **chạy đua xuất và huỷ song song (12 phiếu, thread + barrier): đúng một bên thắng, số TRANSFER_OUT = số phiếu SHIPPED**; **quá hạn tự huỷ** (chỉ phiếu REQUESTED của CN nguồn đã quá hạn); **trạng thái chỉ đi tới**; CN nguồn thấy RECEIVED; phiếu của chi nhánh khác chỉ tăng tiến độ; tiến độ không lùi; 6 ca bản ghi sai dạng không ghi gì; **CN đích offline áp dồn (kể cả bản trùng) rồi nhận đúng một lần**; relay gửi đúng bước của mình rồi mới đánh dấu, gửi lỗi không đánh dấu gì (PT-03); lượt bán và snapshot mang bộ đếm. `tests/replica/test_transfer.py` (24): **tồn toàn chuỗi không đổi ở mọi bước với cả hai thứ tự nhận** (xuất trước, nhận trước: đang đi đường tạm âm), bản trùng không đổi tổng (PT-04), lượt bán sau khi xuất giữ đang đi đường, **gossip và đối soát vá ô kèm bộ đếm giữ tổng** (PT-10), bộ đếm không vào dấu vân tay, TRANSFER không vào doanh thu, sink nhận sự kiện TRANSFER, `/api/inventory` có `in_transit`; ghép trạng thái chỉ đi tới, lệnh huỷ chỉ bật cờ khi còn REQUESTED, bản ghi hỏng không ghi gì, overview có `transfers` kèm `age_s`; tạo phiếu chỉ đưa lên topic, không ghi CSDL (PT-07), 404 mã lạ, 503 broker lỗi, 6 ca body sai 422; huỷ: gửi khi REQUESTED, **409 khi đã xuất**, 404 phiếu lạ. Dashboard `suggestTransfers`, `transferText`, D-25, D-26; POS `transferActions`: `?selftest=1` | xanh |
| PT-11 | `tests/branch/test_relay.py`: `test_relay_error_keeps_first_failing_since`, `test_relay_success_clears_failure`, `test_sale_still_works_and_status_shows_relay_failure`; `tests/replica/test_broker_status.py`: `test_broker_loss_keeps_first_lost_time`, `test_broker_recovery_clears_lost_time_and_sets_lag`, `test_lag_kept_when_broker_unreachable`, `test_stats_endpoint_exposes_broker_state`, `test_brokers_up_recorded_even_when_check_fails`, `test_brokers_up_cleared_when_metadata_unreachable` (vòng 4) | xanh |

## 3. Kịch bản demo

Các bước chạy tay ở [demo.md](demo.md). "Đạt" ghi kèm ngày và cách chạy (một máy hay nhiều máy).

| Mã | Tính chất | Vòng | Trạng thái |
|---|---|---|---|
| K1 | Đồng bộ dữ liệu | 0 | đạt trên 1 node; đạt trên 3 node một máy (19/11/2026): bán ở CN2, 3 bản sao cùng dấu vân tay sau 2 giây |
| K2 | Trong suốt vị trí | 0, 1 | đạt trên 3 node một máy (19/11/2026): vệt `C A B C A B`, `/cn1/`–`/cn3/` mở đúng chi nhánh |
| K3 | Chịu lỗi, failover | 1 | đạt trên 3 node một máy (19/11/2026) bằng `make cut N=b`: vệt chỉ còn A, C; `/cn2/` báo mất liên lạc; POS B vẫn bán, outbox 20; bản sao B thấy CN2 sống, CN1, CN3 mất. Từ vòng 5 (PT-13): góc nhìn riêng của B về CN1, CN3 là OFFLINE nhưng kết luận chỉ "Nghi ngờ, chưa đủ đa số" (B không lấy được góc nhìn của A, C); phía A, C kết luận CN2 OFFLINE (2/3). Vòng 11 (01/12/2026): cut 35 giây, bán thẳng `:8011` suốt lúc cut và sau `heal`: 98/98 lượt 200, CN2 không lần nào RECOVERING |
| K4 | Tự phục hồi | 1 | đạt trên 3 node một máy (19/11/2026) bằng `make heal N=b`: outbox về 0 trong ≤ 4 giây, 3 dấu vân tay khớp sau ~17 giây, vệt có lại B. Vòng 11 (01/12/2026): sau `heal` 0 lượt 503 (vòng 6–10: RECOVERING 2–5 giây dù không có ghi hộ), bản sao A còn `accepting` ở giây 2,5 nhưng CN2 vẫn ONLINE; 3 dấu vân tay khớp |
| K5 | Độ trễ mạng | 1 | đạt trên 3 node một máy (19/11/2026) bằng `tre.sh`: RTT tới A 5 → 605 ms, bán tại chỗ 2,2 ms; tắt thì vẫn khớp |
| K6 | Chống trùng khi phát lại | 0 | đạt trên 1 node; đạt trên 3 node một máy (19/11/2026): 86 bản trùng bỏ qua, dấu vân tay không đổi; chạy lại với cụm 3 broker (vòng 2): 84 bản trùng, không đổi |
| K7a | Mất 1/3 broker | 2 | đạt trên 3 node một máy (19/11/2026): dừng broker leader, outbox 3 CN về 0 trong ≤ 4–16 giây, leader chuyển broker khác, sổ cái = event_log ở cả 3 bản sao (không mất sự kiện); bật lại cụm `Healthy: true` |
| K7b | Mất đa số broker | 2 | đạt trên 3 node một máy (19/11/2026): dừng broker 2, 3; POS "lỗi từ", outbox 20 → 40, dashboard "Đồng bộ dừng từ"; bật lại thì sau ~15 giây 3 dấu vân tay khớp, không mất sự kiện, không thao tác tay |
| K7c | Mất máy A | 2 | đạt trên 3 node một máy (19/11/2026) bằng `make cut N=a`: B, C khớp nhau sau 8–16 giây, A số cũ, POS CN1 báo lỗi; `make heal N=a` thì 3 bản sao khớp sau 3–38 giây, không mất sự kiện |
| K8 | Gossip tự vá | 3 | đạt trên 3 node một máy (22/11/2026): dừng sink B, bán 5 + 3 đơn; B khớp lại 13 giây sau khi A cập nhật (≤ 20 giây), "vá 8 ô" nhờ A; sau `seek --to end` dấu vân tay vẫn khớp, `processed` B 286 / A 294 |
| K9 | Đối soát với chi nhánh | 3 | đạt trên 3 node một máy (22/11/2026): dừng cả 3 broker, bán 5 đơn ở CN2; A, C đối soát xong +18 giây, B +22 giây sau mốc mất broker, 3 dấu vân tay khớp khi broker còn dừng, ô CN2 "qua đối soát"; bật lại: outbox về 0 sau 5 giây, sink đọc tiếp sau ~55 giây, +5 sự kiện, dấu vân tay không đổi |
| K11 | Đọc đơn điệu | 4 | đạt trên 3 node một máy (22/11/2026): dừng sink B, bán 5 đơn CN2; lấy mẫu mỗi giây 32 giây: 6 lần B trả lời bị giữ số cũ, nhãn "Bản sao B trễ 5 sự kiện ở CN2", 0 lần ô lùi phiên bản; gossip vá B sau ~22 giây, nhãn tự mất |
| K12 | Truy vết sự kiện | 4 | đạt trên 3 node một máy (22/11/2026): CN2 #22 đủ mốc chi nhánh → broker (phân hoạch 1, offset 22, LogAppendTime) → `sent_at` → A, B, C qua Redpanda; biến thể K8: B "vá bằng gossip, tới #24"; biến thể K7b: ba bản sao "nhận qua Redpanda, trước đó đã vá bằng đối soát" |
| K10a | Mất primary CSDL chi nhánh | 7 | đạt trên 3 node một máy (28/11/2026, chế độ đồng bộ): bán liên tục 70 giây (`scripts/k10.sh`), giết primary, `make promote`: 11 giây không bán được (promote 6,9 giây), `verify` thiếu **0/113** lượt đã báo thành công; 2 lượt quá giờ đã được ghi (chờ pool rồi ghi vào primary mới), gửi lại ra `replayed`, 0 dòng trùng; outbox về 0, 3 dấu vân tay khớp; kết luận đa số SUSPECT 2 giây, không OFFLINE; `make rejoin` 6,2 giây |
| K10b | Đánh đổi nhân bản đồng bộ / bất đồng bộ | 7 | đạt trên 3 node một máy (28/11/2026): `elapsed_ms` 39 lượt mỗi chế độ, bất đồng bộ p50 2,7 / p95 4,3 ms, đồng bộ p50 3,3 / p95 5,7 ms; đồng bộ mà giết standby: lượt bán treo (chưa trả lời sau 6 giây, D-21 đỏ), `MODE=async` thì xong ngay (200, một dòng sổ cái); RPO > 0 ở bất đồng bộ (cắt mạng standby, bán 7, mất primary, promote): thiếu 7, bản sao giữ 7 sự kiện ma, bước nhảy sequence (3358 > 2364) để lượt bán kế tiếp ghi đè đúng |
| K10c | Fencing, không thành hai primary | 7 | đạt trên 3 node một máy (28/11/2026): sau promote, `make start` primary cũ thì `Exited (1)` với thông báo fence, lượt bán vẫn vào primary mới; `make local-up` lúc đang fence: node B báo lỗi `depends_on`, primary cũ vẫn không chạy; `make rejoin` đưa về standby |
| K13 | Mất cổng vào, client tự chuyển | 5 | đạt trên 3 node một máy (27/11/2026, Edge headless qua DevTools): `make kill N=a S=nginx` thì dashboard chuyển sang `localhost:8012` sau 2,7 giây, vẫn làm mới mỗi 2 giây, vệt `C A B`, bảng bản sao 3 dòng khớp; `make pause` thì chuyển sau ~6 giây; POS qua cổng A bị pause: lượt bán giữ `request_id`, gửi lại qua 8012 thành công, tồn 141 → 140, một dòng sổ cái (PT-08), kể cả sau `unpause` |
| K14 | Chậm hay chết, kết luận theo đa số | 5 | đạt trên 3 node một máy (27/11/2026): pause CN2: kết luận SUSPECT ở giây 7–10, OFFLINE ở 13–17, unpause về ONLINE ≤ 4 giây; kill CN2: SUSPECT ở 3–7, OFFLINE ở 11–14, container không tự bật lại, start về ONLINE ≤ 6 giây; biến thể `tre.sh on 0 replica-a 100`: góc nhìn A SUSPECT rồi OFFLINE, kết luận ONLINE ở cả 3 bản sao suốt 30 giây; dashboard: thẻ "Mất liên lạc … (3/3 bản sao)", dải sự cố, ô 2/3. Vòng 11 (01/12/2026, pause 25 giây, mốc 0 = `unpause`): không ghi hộ: ONLINE ở mẫu đầu (0,5 giây), 0 lượt 503 (vòng 6: ONLINE ở giây 5,0); 3 lượt ghi hộ lúc pause: RECOVERING 0,6 → ONLINE 4,6, áp đủ 3; **cửa sổ áp muộn**: gửi ghi hộ mỗi 0,3 giây ngay sau `unpause`, 7 lượt lọt (0,3–2,3 giây, sau đó 409), mỗi lượt áp sau 1,7–1,9 giây, 2 lượt bán tại chỗ chen trước, rồi RECOVERING 4,1 giây; mọi lượt áp đúng một lần |
| K15 | Chi nhánh sập vẫn bán (ghi hộ) | 6 | đạt trên 3 node một máy (27/11/2026, Edge headless qua DevTools): dừng `branch_api`, `branch_db` của B; POS qua cổng A "chờ" rồi ghi hộ sau 17 giây, 5 đơn ở bản sao A; tải lại POS vẫn mở (`@pos_page`); bật lại: RECOVERING 1,3 giây sau `start`, áp đủ 5, ONLINE ở giây 5,3; tồn mỗi mã giảm đúng 2, 5 dòng sổ cái; đặt lại PENDING (gửi lại lần hai): tồn, sổ cái không đổi; 3 dấu vân tay khớp. Biến thể REJECTED: tồn thật 2, ghi hộ 10 thì REJECTED, hiện trên POS và cột Ghi hộ "từ chối 1". Biến thể hai nơi cùng ghi (`make kill N=b S=nginx`, `make cut N=b`): sau `heal`, RECOVERING ở giây 4, lượt thừa REJECTED, ONLINE ở giây 8,4. Vòng 11 (01/12/2026): 5 lượt ghi hộ (2 cái mỗi mã): RECOVERING 1,7 → ONLINE 5,7 giây sau `start`, tồn 5 mã giảm đúng 2; gửi lại lần hai: RECOVERING ~1,9 giây, tồn và 5 dòng sổ cái không đổi; REJECTED: mã 11 tồn thật 2, ghi hộ 10 thì REJECTED (`qty_on_hand` 2), mã 8 vẫn áp, RECOVERING 2,5 → ONLINE 6,7; hai nơi cùng ghi: sau `heal` RECOVERING 3,3 → ONLINE 5,4, lượt thừa REJECTED (`qty_on_hand` 1); 3 dấu vân tay khớp sau bước gửi lại và sau biến thể hai nơi cùng ghi |
| K16 | Trụ sở đổi giá, thêm mặt hàng; chi nhánh tự cập nhật | 9 | đạt trên 3 node một máy (30/11/2026, sau `make local-reset`): hai `PUT` qua cổng A do bản sao B, A nhận (phiên bản 1, 2); POS `:8001`, `:8011`, `:8021` thấy mã 21 và giá mới mã 2 sau 196, 233, 273 ms; bán ở CN2 ghi `unit_price` 15.000 và 4.000; doanh thu CN2 42.000 đ ở cả 3 bản sao; 3 dấu vân tay khớp (63 ô) |
| K17 | Chi nhánh mất mạng lúc đổi giá, bán giá cũ, có mạng lại tự cập nhật | 9 | đạt trên 3 node một máy (30/11/2026): `cut` B, đổi giá mã 2 4.000 → 3.500 (bản sao C nhận, phiên bản 3); CN1 bán ngay 3.500, CN2 bán 2 lượt 4.000 (danh mục 2, `catalog.failing_since` sau 5 giây); dashboard A: CN2 OFFLINE, phiên bản 2, mới nhất 3; `heal`: CN2 lên phiên bản 3 sau 10,1 giây, lượt sau đó 3.500; `event_log` giữ 4000 cho hai lượt lúc mất mạng; doanh thu, dấu vân tay 3 bản sao bằng nhau |
| K18 | Điều chuyển hàng: gợi ý, xuất, đang đi đường, nhận | 10 | đạt trên 3 node một máy (01/12/2026, sau `make local-reset`, chạy bằng API như lời gọi của dashboard, POS): phiếu 62 gói mã 2 CN1 → CN2 tới POS CN1 sau 0,03 giây; 249 mẫu `/api/inventory` ở 3 bản sao: tổng mã 2 luôn 394, đang đi đường 0 → 62 → 0; xuất lại, nhận lại `replayed`; một `TRANSFER_IN` không giá; dấu vân tay khớp. Giao diện: ảnh Chrome headless (gợi ý ở "Cần đặt thêm hàng", tab Điều chuyển, cột "Đang đi đường", dải phiếu trên POS) |
| K19 | Huỷ hoặc quá hạn trước khi xuất: bước bù | 10 | đạt trên 3 node một máy (01/12/2026): hạn 30 giây, CN1 tự huỷ ở giây 33,2 (`expired`), tồn CN1 không đổi, D-26; huỷ trước khi xuất: CANCELLED `cancelled` ngay; huỷ sau khi xuất: 409 `transfer_not_cancellable` SHIPPED; gửi huỷ và Xuất song song 5 phiếu: 5/5 Xuất thắng (lệnh huỷ đi vòng qua topic; chạy đua thật chứng minh bằng pytest) |
| K20 | Chi nhánh đích mất mạng lúc hàng đang đi đường | 10 | đạt trên 3 node một máy (01/12/2026): `cut` B rồi CN1 xuất 20 chai; CN2 vẫn bán, Nhận trả 409 (chưa biết đã xuất); 70 giây bản sao A, C giữ (tổng, đang đi đường) = (426, 20), `age_s` 73 (D-25); `heal`: CN2 thấy SHIPPED sau 1,6 giây, Nhận được ở giây 3,6 (trước đó 4 lần 503 RECOVERING, mục 6.3 của plan), nhận lại `replayed`, dấu vân tay khớp sau 1,8 giây |

Vòng 11 `fix/recovering-after-heal` (01/12/2026, 3 node một máy, `make local-up` dựng lại trên dữ liệu cũ, không
reset): `make check` 263 test xanh (258 + 5 ở `tests/branch/test_handoff.py`; trước khi sửa đỏ đúng 4). Chỉ đổi
`next_recovery_state`. Chạy tay bằng script lấy mẫu `/api/status` CN2 mỗi ~0,4 giây và bán thẳng `:8011` mỗi ~0,8 giây
(số ở bảng trên, dòng K3, K4, K14, K15): sau `heal` 0 lượt 503 trong 40 giây theo dõi; K14 không ghi hộ ONLINE ngay;
**cửa sổ áp muộn đo được 1,7–1,9 giây** (7 lượt lọt trong 2,3 giây đầu sau `unpause`, 2 lượt bán tại chỗ chen trước; cận
trên tính được ~4 giây). `make chaos-check` (8 phút 41 giây): **9/9 ĐẠT**, mất 0 (bảng mục 4); chạy lại `cut k15`: cut
0,0 (65/65), K15 16,6. So với trước: cut/heal quầy gián đoạn vòng 8 0 (tiến trình bán dừng 3,5 giây sau `heal`, trước
cửa sổ RECOVERING), vòng 9 4,0; 2,7; 4,6, vòng 10 1,8, vòng 11 0,0 và 0,0 (chaos-check dừng bán ở lượt thành công đầu
tiên sau `heal`, nên bằng chứng "không chặn về sau" là lần chạy tay 40 giây ở trên); K14 quầy vòng 8 17,2, vòng 9 18,6,
vòng 10 11,6, vòng 11 16,6 (có ghi hộ nên vẫn RECOVERING như cũ); K15 quầy vòng 8 15,0 (lần trước đó 18,5), vòng 9 17,8,
vòng 10 22,9, vòng 11 24,3 và 16,6. K15 dao động theo thời gian phát hiện (15,2–19,3) và khoảng sau khởi động lại khi
bản sao A đã thôi nhận ghi hộ (409) mà chi nhánh còn RECOVERING chờ bản sao khác (7,8 và 2,7 giây ở hai lần); luật
RECOVERING lúc khởi động giữ nguyên ở vòng này nên khoảng đó có từ vòng 6. Thay đổi hành vi phụ: lượt bán gửi lúc
pause (hàng đợi TCP) nay được ghi ngay sau `unpause` khi không có ghi hộ (trước: 503); đều có `request_id` (PT-08).
Chưa chạy lại: K1, K2, K5–K13, K16–K20 (không đổi đường đi; K7a–K13 nằm trong chaos-check); không bấm tay trên giao
diện (POS, dashboard không đổi).

Vòng 10 `feat/transfer-saga` (01/12/2026, 3 node một máy, sau `make local-reset`): `make check` 258 test xanh (205 cũ + 53:
`tests/branch/test_transfer.py` 29, `tests/replica/test_transfer.py` 24; chạy đua chạy lại 5 lần đều xanh), `make config`
đạt (thêm kiểm topic `transfer`: `-p 1`, `retention.ms=-1`, `write.caching=false`, không compact); Redpanda nhận
`retention.ms=-1` (`rpk topic describe`: `DYNAMIC_TOPIC_CONFIG`, `cleanup.policy=delete`). Selftest dashboard 99/99, POS
54/54 (Chrome headless); cỡ 375px (viewport giả lập qua DevTools): Tổng quan, Điều chuyển, Tồn kho, POS `/cn1/`, `/cn3/`
đều `scrollWidth` = 375; ở 1280px sửa một lỗi bố cục (nút gợi ý ở cột riêng bị đẩy khỏi thẻ, chuyển xuống dưới tên mặt
hàng). K18–K20 ở bảng trên. Chạy lại bằng API: K1 (3 bản sao khớp sau 2,2 giây), K2 (vệt `A C B A C B`, `/cn2/`), K6 (87
bản trùng, dấu vân tay không đổi, hàng đang đi đường giữ nguyên), K16 (đổi giá qua cổng A, 3 POS thấy ngay, bán theo giá
mới), K17 (CN2 bán giá cũ lúc cut, lên phiên bản mới 2,5 giây sau `heal`, doanh thu CN2 bằng nhau ở 3 bản sao): đều đạt.
`make chaos-check` (8 phút 29 giây): **8/9 ĐẠT như vòng 9**, mất 0 ở mọi kịch bản; cut/heal KHÔNG ĐẠT (quầy gián đoạn 1,8
giây, 2/63 lượt 503 từ chi nhánh ngay sau `heal`: RECOVERING, lỗi mở `docs/plan.md` mục 6.3, đã giao cho việc nhỏ sau
vòng 10). Chưa chạy tay lại: K5, K7c, K10b, K10c, K11, K12, biến thể K14, K15 (vòng 10 không đổi các đường đó; pytest
tương ứng xanh; K3/K4, K7a, K7b, K8, K9, K10a, K13, K14, K15 nằm trong chaos-check). Không bấm tay trên giao diện từng
bước K18–K20: lời gọi giống hệt qua API, giao diện kiểm bằng selftest và ảnh chụp.

Vòng 9 `feat/catalog-pricing` (30/11/2026, 3 node một máy, sau `make local-reset`): `make check` 205 test xanh (163 cũ +
42: `tests/branch/test_catalog.py` 11, `test_pricing.py` 9, `tests/replica/test_catalog.py` 16, `test_revenue.py` 4,
`test_handoff.py` +2), `make config` đạt (thêm kiểm `KAFKA_BROKERS` của hai api, topic `catalog`, CORS `PUT`); selftest
dashboard 92/92, POS 51/51 (Chrome headless); cỡ 375px (viewport giả lập 375 qua DevTools): Tổng quan, Tồn kho, Danh mục,
Hệ thống, POS `/cn2/` đều `scrollWidth` = 375. K16, K17 ở bảng trên. `make chaos-check`: **8/9 ĐẠT**, mất 0 lượt ở mọi
kịch bản; **cut/heal KHÔNG ĐẠT** (quầy gián đoạn 4,0 giây, 4/59 lượt `503 branch_recovering`; chạy lại riêng 2 lần: 2,7 và
4,6 giây): sau `heal`, bản sao A, C vẫn kết luận CN2 OFFLINE vài giây (`accepting`), chi nhánh vào RECOVERING 2–4 giây
theo PT-14 (vòng 6, `docs/spec.md` mục 6). Vòng 8 đạt vì tiến trình bán dừng 3,5 giây sau `heal`, trước cửa sổ đó; vòng
9 lượt bán đầu sau mốc `repaired` rơi vào cửa sổ. Code phục hồi không đổi; chờ quyết định (`docs/plan.md` mục 6.3). Chạy
lại bằng API: K1 (CN2 tới 3 bản sao sau 0,3 giây), K2 (vệt `A B C A B C`, `/cn2/`, `/cn3/` qua 8012), K5 (RTT tới A 614
ms, bán tại chỗ 7,9 ms), K6 (bản trùng 511 → 1057, dấu vân tay không đổi), K7c (B, C khớp sau 16,4 giây, A lệch; `heal`
khớp sau 3,2 giây), K10b (bất đồng bộ p50 6,9 ms, đồng bộ 9,0 ms), K10c (primary cũ `Exited (1)` vì fence, lượt bán vào
primary mới, `rejoin` streaming), K12 (A, B, C `via kafka`, cùng phân hoạch 1 offset 295, có `kafka_ts`): đều đạt.
Chưa chạy tay lại: K11 (logic đọc đơn điệu không đổi, selftest; K8 trong chaos-check), biến thể K14 (`tre.sh` một bản sao),
biến thể REJECTED và hai nơi cùng ghi của K15.

K1–K5 chạy lại với cụm 3 broker (vòng 2, 19/11/2026): đều đạt. K4: outbox CN2 về 0 sau 5–9 giây, 3 bản sao khớp sau
2–27 giây; K5: RTT 5 → 607 ms, bán tại chỗ 2,4–4,4 ms.

K1–K7c chạy lại sau vòng 3 (gossip, đối soát; 22/11/2026, 3 node một máy, sau `make local-reset`): đều đạt.
K1: bán liên tục ~25 giây ở CN2, CN3, 3 bản sao khớp ở mọi lần đo (cách 2 giây), gossip "vá 0 ô". K2: vệt
`A B C A B C`. K3: thêm hiện tượng mới, bản sao B bị cô lập mất broker nên tự đối soát CN2 (vá 13 ô) trong khi A, C
thấy CN2 số cũ. K4: outbox CN2 về 0 và 3 bản sao khớp sau 12 giây, gossip "vá 0 ô". K5: RTT tới A 606 ms, bán tại
chỗ 2,6 ms. K6: +153 bản trùng, dấu vân tay không đổi. K7a: leader phân hoạch 0 chuyển broker 3 → 2, outbox về 0
sau ~14 giây, sổ cái = `event_log` (40/97/64). K7b: đối soát làm 3 bản sao khớp trong lúc broker dừng; bật lại thì
sink đọc tiếp sau ~55 giây (vòng 2: ~15 giây; chưa rõ nguyên nhân, vòng 3 không sửa sink). K7c: B, C khớp sau 13
giây; sau `heal` 3 bản sao khớp trong 5 giây.

K1–K9 chạy lại sau vòng 4 (giao diện; 22/11/2026, 3 node một máy, sau `make local-reset`): đều đạt, nhìn đúng trên
dashboard và sơ đồ đồng bộ (chi tiết từng kịch bản ở `docs/demo.md` mục 5, bảng "Trên sơ đồ đồng bộ"). K1: mọi cạnh
xanh, 3 bản sao khớp. K2: vệt `A B C`. K3: B "không liên lạc được", broker 2 "0/2 sink thấy", CN2 mất liên lạc; dashboard
B (mở thẳng) đối soát CN2. K4: 3 bản sao khớp, dải đọc đơn điệu "Bản sao C trễ 8 ô ở CN2" vài giây, 0 lần lùi số. K5:
RTT tới A 607 ms, bán tại chỗ 5,1 ms. K6: bản trùng 7 → 101, dấu vân tay khớp 3 bản sao, trace giữ vị trí Kafka lần đầu.
K7a: broker 2 đỏ "0/3", cụm 2/3. K7b: relay, sink đỏ, cụm "không hỏi được", cạnh đối soát hiện trong ≤ 12 giây sau khi dừng broker thứ hai; bật lại:
outbox về 0 sau 10 giây, sink đọc lại sau ~61 giây, dấu vân tay không đổi. K7c: B, C khớp, sau `heal` 3 bản khớp
≤ 10 giây, `brokers_up` về `[1,2,3]` sau ~25 giây. K8: gossip vá B (5 ô), `processed` B thấp hơn 5. K9: 3 bản sao khớp
khi broker dừng, 44 ô "qua đối soát". Selftest giao diện (`?selftest=1`): 20/20 đạt. POS: số lượng 7 bán đúng 7; 0,
1001, 2,5 bị chặn trên trình duyệt, tồn không đổi.

Làm lại giao diện theo nghiệp vụ (26/11/2026, 3 node một máy): selftest dashboard 22/22, POS 5/5. POS qua `/cn2/`:
gõ "3" + Enter, gõ "gạo" + Enter, tăng dòng đầu lên 2, Thanh toán: tồn mã 3 130 → 128, mã 7 70 → 69, "Đã bán 2 mặt
hàng. Xử lý tại chỗ trong 27,8 ms". Dashboard: bốn tab chỉ hiện đúng tab chọn, Tổng quan đủ 4 ô số liệu và bảng chi
nhánh, truy vết vẫn đủ mốc. Chưa chạy lại K1–K12 đầy đủ trên bố cục này (logic không đổi, chỉ đổi chỗ hiển thị).
Tab Sự kiện thành bảng một dòng mỗi sự kiện, truy vết thành các bước "+x,xx giây": chọn #126 bằng Enter khi dừng sink
B, được A +1,96 giây, C +1,50 giây, B vàng +12,34 giây "vá bằng gossip tới #126"; selftest vẫn 22/22.

Chỉnh giao diện `web/ui-polish` (26/11/2026, 3 node một máy): selftest dashboard 24/24 (thêm 2 kiểm `systemIssues`),
POS 5/5; `make check` 58 test xanh. Cỡ 375px: cả bốn tab rộng đúng 375px (trước đó tràn tới 538–1055px). Dừng broker B:
Tổng quan hiện dải "Hệ thống có sự cố: broker B không chạy (cụm còn 2/3)", sơ đồ "2/3 broker (máy A, B, C)"; bật lại
thì dải tự tắt. Tab Sự kiện: cột "Nhận lúc" giảm dần đúng thứ tự, dòng của ngày trước có ngày ("15:16 22-11").
Trang trả `Cache-Control: no-cache`.

Vòng 5 `ha/entry-failure-detector` (27/11/2026, 3 node một máy, sau `make local-reset`): `make check` 83 test xanh
(58 cũ + 25 `test_failure_detector.py`), `make config` đạt; selftest dashboard 33/33, POS 10/10 (Edge/Chrome headless).
K13, K14 ở bảng trên. Chạy lại K1–K12 bằng API và trình duyệt điều khiển qua DevTools, đều đạt: K1 3 bản sao khớp
sau 1 giây; K2 vệt `B A C` qua cổng A, `C A B` qua cổng 8012, `/cn2/` qua cổng 8022 trả 200; K3 vệt chỉ còn `C A`,
`/cn2/` 503, bản sao A kết luận CN2 OFFLINE (góc nhìn A, C), B bị cô lập thấy CN1 OFFLINE nhưng kết luận SUSPECT, B
đối soát CN2; K4 outbox về 0 sau 1 giây, khớp sau 5 giây; K5 RTT tới A 607 ms, bán tại chỗ 2,3 ms; K6 bản trùng
114 → 418, dấu vân tay không đổi, 3 bản sao khớp; K7a outbox về 0, khớp; K7b khớp ở giá trị mới sau 26 giây khi mất
đa số broker (đối soát), bật lại outbox về 0 sau 5 giây; K7c B, C khớp, B kết luận CN1 OFFLINE, A bị cô lập chỉ
SUSPECT, sau `heal` khớp sau 8 giây; K8 B vá 5 ô nhờ C, `processed` B thấp hơn A 5; K9 khớp ở giá trị mới sau 21
giây khi cả 3 broker dừng (6 ô "reconcile"); K11 lấy mẫu 26 giây: 4 lần B trả lời bị giữ số cũ, nhãn "Bản sao B trễ 5
sự kiện ở CN2", 0 lần lùi phiên bản; K12 truy vết #221 `kafka` ở cả 3 bản sao. Hai lỗi hạ tầng: cut B, dựng lại hẳn
node A, C, heal B, dừng broker B, dựng lại A, bật broker B: không còn `Address already in use`, cụm `Healthy: true`;
`make local-up` lần hai: `topic-init` in `TOPIC_ALREADY_EXISTS` rồi thoát 0. Cỡ 375px: bốn tab dashboard và POS
không tràn ngang.

Vòng 6 `ha/hinted-handoff` (27/11/2026, 3 node một máy, sau `make local-reset`): `make check` 131 test xanh (83 cũ +
33 `tests/branch/test_handoff.py` + 15 `tests/replica/test_handoff.py`), `make config` đạt (thêm kiểm `@pos_page`);
selftest dashboard 38/38, POS 19/19 (Edge headless). K15 ở bảng trên. Chạy lại K1–K14 bằng API và trình duyệt, đều
đạt: K1 khớp sau 1 giây; K2 vệt `A C B`, `/cn1/`–`/cn3/` đúng chi nhánh; K3 vệt chỉ còn `A C`, `/cn2/` trả trang POS
(`@pos_page`, mới ở vòng 6), `/cn2/api/status` 503, A kết luận CN2 OFFLINE, B bị cô lập chỉ SUSPECT, quầy B vẫn ONLINE
và bán được; K4 outbox về 0, khớp ngay, CN2 RECOVERING từ giây 4,6 tới 6,3 sau `heal`; K5 RTT tới A 605 ms, bán tại
chỗ 9,7 ms; K6 bản trùng 0 → 95, dấu vân tay không đổi; K7a outbox về 0, khớp; K7b POS "lỗi từ", bản sao A
`broker_ok` false, khớp nhờ đối soát, bật lại outbox về 0; K7c B, C khớp khi A bị cắt, CN1 RECOVERING từ giây 2,1 tới
5,9 sau `heal`; K8 B vá 6 ô nhờ C, khớp sau 8 giây; K9 khớp khi cả 3 broker dừng, bật lại outbox về 0; K11 6/32 mẫu
giữ số cũ "Bản sao B trễ 5 sự kiện ở CN2", 0 lần lùi phiên bản; K12 truy vết `kafka` ở cả 3 bản sao; K13 dashboard
chuyển sang `localhost:8012` sau 2 giây, POS cũng chuyển; K14 pause, kill: SUSPECT ở giây 8–9, OFFLINE ở 16–17,
`unpause`: RECOVERING tới giây 5,0, `start`: RECOVERING từ giây 1,3 tới 5,6. Cỡ 375px: bốn tab dashboard và POS
(kể cả dải ghi hộ bị từ chối) không tràn ngang.

Vòng 7 `infra/production-local` (28/11/2026, 3 node một máy, sau `make local-reset`): `make check` 142 test xanh (131 cũ
+ 6 `tests/branch/test_db_status.py` + 5 `tests/branch/test_db_unavailable.py`), `make config` đạt (thêm kiểm vòng 7 ở 6
file env); selftest dashboard 80/80 (+2 D-21), POS 40/40 (+5: 5xx giữ `request_id`, P-11), cả bản `file://` lẫn bản
đang chạy qua cổng vào. 28 container chạy đều healthy, 3 standby streaming; RAM 1,36 GB lúc nghỉ, 1,44 GB sau loạt
kịch bản. K10a–K10c ở bảng trên. D-21/P-11: giết standby CN3 thì POS hiện sau 1 giây, dashboard sau 3 giây, có trong
nhật ký; bật lại thì tắt sau 1–3 giây. Chạy lại K1–K15 bằng script (API, lệnh make; K13, P-10 bằng Edge headless qua
Playwright), đều đạt: K1 khớp sau 0,6 giây; K2 vệt `A B C A B C`, `/cn1–3/` đúng chi nhánh; K3 A kết luận CN2 OFFLINE
sau 14 giây, `/cn2/api/status` qua cổng A 503, quầy B bán tại chỗ, B bị cô lập chỉ SUSPECT; K4 outbox về 0 và khớp sau 2
giây, CN2 ONLINE sau thêm 2 giây; K5 RTT 605 ms, bán tại chỗ 3,0 ms; K6 bản trùng 0 → 380, dấu vân tay không đổi; K7a
khớp sau 6 giây; K7b/K9 relay lỗi sau 8 giây, đối soát khớp chi nhánh sau 19 giây, không container nào unhealthy; bật
lại khớp sau 8 giây; K7c B, C khớp sau 13 giây, heal khớp sau 4 giây; K8 gossip vá, khớp sau 15 giây; K12 truy vết đủ;
K13 dashboard chuyển sang 8012 sau 1,5 giây, vẫn làm mới, nginx A healthy lại sau khi bật; K14 pause SUSPECT 5 giây,
OFFLINE thêm 10 giây, unpause ONLINE sau 2 giây; kill SUSPECT 7, OFFLINE thêm 7, start ONLINE sau 5 giây; K15 OFFLINE
và nhận ghi hộ sau 13 giây, 5 lượt ghi hộ, bật lại ONLINE sau 3 giây, áp 5, tồn giảm đúng, khớp ngay (standby của CN2 vẫn
streaming suốt K15); P-10 hiện sau 4 giây, `branch_api` vẫn healthy (healthcheck không chạm CSDL), tắt sau 1 giây.
`make backup N=b`: 26 KB, `pg_restore -l` đọc được 6 bảng. Cỡ 375px: bốn tab dashboard và POS rộng đúng 375px. Chưa
chạy tay riêng K11 (giao diện không đổi ở phần đọc đơn điệu; selftest `compareViews` đạt) và K15 biến thể REJECTED, hai
nơi cùng ghi (logic ghi hộ không đổi; pytest `test_handoff` xanh).

Vòng 6b `web/failure-alerts` (27–28/11/2026, 3 node một máy): selftest dashboard 78/78, POS 35/35 (Edge headless; 4 kiểm
`systemIssues` cũ viết lại thành kiểm `alertsFrom` cùng ý); `make check` 131 test xanh (không đổi server). Cỡ 375px: bốn tab
dashboard (có dải cảnh báo dài và nhật ký) và POS (có nút "Đã biết") rộng đúng 375px. Chạy tay K1–K15 bằng Edge headless
điều khiển qua DevTools, mỗi trang một tiến trình (tab nền trong cùng tiến trình bị hãm hẹn giờ), lấy mẫu mỗi giây; giây
tính từ lúc gây lỗi. K1, K2 (bán ở CN1, CN2), K5 (`tre.sh` 300 ms), K6 (phát lại): không cảnh báo nào. K3: "Bản sao B
không liên lạc được" giây 6, "CN2 nghi ngờ" 11, "Máy B mất liên lạc" 15 (gộp bản sao, CN2, broker, gossip); `:8010`:
"Bản sao B không đọc được Redpanda; đang đối soát" 23, gossip B → A, B → C 17–25; POS `:8011`: bản sao A, C mất liên lạc
6–8, outbox 7, relay lỗi 11. K4: "Máy B" tắt 2–3 giây sau `heal`, cảnh báo lẻ của từng kênh tắt trong ≤ 15 giây, POS hết
sau ~10 giây. K7a: "Broker B không chạy" giây 43, tắt 7 giây sau khi bật. K7b: "Cụm Redpanda mất đa số; đang đối soát"
giây 17, POS outbox 11, relay lỗi 15; bật lại: POS hết sau 9 giây, dashboard sau ~59 giây (sink đọc lại chậm). K9: như
K7b (cụm giây 23, tắt ~52 giây sau khi bật). K7c: qua cổng 8012 "Máy A mất liên lạc" giây 14; qua cổng A "Bản sao A không
đọc được Redpanda" 17, "CN1 gửi lên Redpanda lỗi" 27; hết ≤ 15 giây sau `heal`. K8/K11: "Sink bản sao B dừng" 14, dải
"Bản sao B trễ 5 sự kiện ở CN2" 10, tắt 5 giây sau khi bật sink. K13: "Cổng vào localhost không trả lời, đã chuyển sang
localhost:8012" giây 1, tắt 5 giây sau khi bật nginx A. K14: pause nghi ngờ 12, mất liên lạc 20, unpause đang phục hồi
rồi hết sau 5 giây; kill nghi ngờ 8, mất liên lạc 12, POS chờ 4, ghi hộ 12, start hết sau 10 giây; biến thể "Bản sao A
không nhận heartbeat CN2" 18, tắt 5 giây sau `tre.sh off`. K15: POS chờ 3, ghi hộ 18; dashboard mất liên lạc kéo theo "5
lượt ghi hộ chờ áp" 19; hết 9 giây sau `start` (RECOVERING dưới 2 giây, không kịp hiện). K15 REJECTED: "1 sự kiện chờ
gửi (relay không chạy?)" 15 giây sau khi giết relay; sau khi bật lại "1 lượt ghi hộ bị TỪ CHỐI" (dashboard, tắt sau 5
phút) và POS kèm "Đã biết" (tắt khi bấm, lưu `request_id`). D-15: "CN2 phục hồi chưa đủ" 66 giây sau khi chi nhánh bật
lại (mốc 60 giây), tắt 7 giây sau khi bật bản sao C. P-10: 5 giây. Ngưỡng sửa sau khi đo (đã thêm kiểm): mất broker và
relay lỗi chờ 15 giây (bầu leader 6–10 giây), broker không chạy chờ 30 giây (metadata bỏ sót broker còn sống 6 và 22
giây), cảnh báo bị gộp tắt ngay và nhật ký ghi "gộp vào", cùng sự cố bật lại trong 10 giây nối dòng nhật ký cũ, chuyển
cổng chỉ báo khi dò cổng lỗi (K14 pause), P-04 không hiện khi mở thẳng. Chưa đo riêng K12 (không gây lỗi). Số đo K3 lần
đầu, K9, K15, D-15 lấy ở bản build trước các lần sửa ngưỡng này (K9 nay giống K7b).
Vòng 8 `chore/hardening` (29–30/11/2026, 3 node một máy, sau `make local-reset`): `make check` 163 test xanh (142 cũ + 18
`tests/replica/test_dead_letter.py` + 3 `tests/replica/test_clock_skew.py`), `make config` đạt (thêm kiểm vòng 8);
selftest dashboard 83/83 (+3 D-22), POS 44/44 (+4: `switchGate`, P-04 "cổng vào vẫn sống"), cả bản `file://` lẫn bản đang
chạy qua cổng vào (Edge headless qua DevTools). `make chaos-check` chính thức ĐẠT 9/9 (bảng ở mục 4), tổng 8 phút 19 giây.
Kiểm công thức dấu vân tay trong shell trước lượt chính thức: trên hệ đang nghỉ ra `46705f0e`, đúng bằng `query_digest` của
cả 3 bản sao. Chạy tay:
- Thông điệp hỏng (`docs/demo.md`): bơm `{hỏng` và `{"branch_id":2}` bằng `rpk topic produce`: cả 3 bản sao có
  `invalid_json@0:341`, `invalid_event@0:342`, log "THÔNG ĐIỆP HỎNG …", `RestartCount` sink 0 → 0, `/api/stats`
  `dead_letters` 2; bán tiếp 3 đơn, 3 dấu vân tay khớp chi nhánh.
- Mất CSDL bản sao A: dừng 10 giây thì sink đứng chờ pool (30 giây) rồi áp tiếp, không lỗi; dừng quá 30 giây thì log "Mất
  CSDL bản sao (couldn't get a connection after 30.00 sec); đọc lại phân hoạch 2 offset 281", bật lại thì "Có lại CSDL bản
  sao, áp tiếp"; `RestartCount` 0, `dead_letter` không thêm dòng, 3 dấu vân tay khớp.
- Sink đọc tiếp sau khi có lại broker (`session.timeout.ms`), đo bằng chaos-check giữ lỗi 30/60/90 giây: mặc định 45 giây:
  K7b 30 s → 13,3 giây, K9 30 s → 10,6 giây, K7b 60 s → **91,4 giây**, K9 90 s → **55,1 giây**; đặt 10 giây: K7b 60 s →
  14,5 giây, K9 90 s → 14,0 giây, K7b, K9 30 s (lượt chính thức) → 15,0 và 13,7 giây. Chậm cũ chỉ xảy ra khi mất broker
  lâu hơn phiên, khớp giả thuyết consumer group chờ hết phiên.
- POS thật qua cổng A, `make pause N=b S=branch_api` 35 giây: POS giữ cổng `localhost` suốt (trước vòng 8: chuyển cổng vòng
  quanh), chế độ "chờ" ở giây 5,7, "ghi hộ" ở giây 13,4.
- K13 biến thể pause (`make pause N=a S=nginx`, không nằm trong chaos-check): dashboard chuyển sang `localhost:8012` sau
  4,3 giây, POS sau 7,7 giây (4 giây chờ cộng 2 giây dò cổng).
- Cỡ 375px: bốn tab dashboard rộng 375px. POS CN2 tràn 4px khi tồn đã lên ~395 (bảng hàng rộng 378px): lỗi có từ trước,
  `.layout` ở màn hình hẹp dùng `1fr` trần; đổi `minmax(0, 1fr)`, bảng cuộn trong `.products`, trang rộng đúng 375px.
- Lần chạy chaos-check đầu báo KHÔNG ĐẠT ở cut/heal "mất 66": lỗi của script (mã kịch bản lấy từ tên hiển thị có dấu cách,
  log tách cột sai), sổ cái CN2 có đủ 66/66 `request_id`. Đã sửa (mã kịch bản lấy từ tên ngắn), chạy lại cả lượt.
Chưa chạy lại tay K1, K2, K5, K6, K7c, K10b, K10c, K11, K12, K15 biến thể REJECTED và hai nơi cùng ghi (vòng 8 không đổi các
đường đó; pytest tương ứng xanh; K3/K4, K7a, K7b, K8, K9, K10a, K13, K14, K15 nằm trong chaos-check).

## 4. Số đo HA (vòng 8, đo lại ở vòng 11)

Đo bằng `make chaos-check` (`scripts/chaos-check.sh`, cách đọc ở `docs/demo.md` mục 5 "Đo HA"), 01/12/2026 (vòng 11,
`chaos-results/chaos-20261201-162814.md`), 3 node trên
**một máy** (một miền lỗi: mất máy là mất tất cả). Mọi số tính bằng giây; mỗi kịch bản giữ lỗi 30 giây (K8 15, K13 20,
K10a 3), bán 1 lượt mỗi 0,5 giây ở CN2. "Khớp lại" = 3 bản sao bằng đúng số của 3 chi nhánh. "Mất" = lượt đã báo thành
công mà không có trong sổ cái.

| Kịch bản | Lỗi | Phát hiện | Quầy không bán được | Dashboard qua cổng vào không xem được | Khớp lại sau | Sink đọc tiếp | Bán thành công / thử | Mất | Kết quả |
|---|---|---|---|---|---|---|---|---|---|
| cut/heal (K3, K4) | `make cut N=b` | 21,6 | 0 | 0 | 10,8 | — | 64/64 | 0 | ĐẠT |
| K7a | dừng broker B (1/3) | — | 0 | 0 | 1,6 | — | 55/55 | 0 | ĐẠT |
| K7b | dừng broker B, C (mất đa số) | 5,7 | 0 | 0 | 5,2 | 15,7 | 57/57 | 0 | ĐẠT |
| K9 | dừng cả 3 broker | 8,2 | 0 | 0 | 7,8 | 17,1 | 58/58 | 0 | ĐẠT |
| K8 | dừng sink B, bán, `seek replica-B --to end` | — | 0 | 0 | 12,3 | — | 35/35 | 0 | ĐẠT |
| K13 | `make kill N=a S=nginx` | — | 1,3 | 1,3 | 1,5 | — | 36/37 | 0 | ĐẠT |
| K14 | `make pause N=b S=branch_api` (chậm) | 14,9 | 16,6 | 0 | 6,2 | — | 17 (ghi hộ 8)/22 | 0 | ĐẠT |
| K15 | giết `branch_api` và primary CSDL của B | 19,3 | 24,3 | 0 | 11,0 | — | 36 (ghi hộ 25)/59 | 0 | ĐẠT |
| K10a | đồng bộ, giết primary CSDL CN2, 3 giây sau `make promote` | — | 4,7 | 0 | 10,7 | — | 13/14 | 0 | ĐẠT |

"Phát hiện": cut, K14, K15 = bản sao A kết luận CN2 OFFLINE (đa số, PT-13); K7b, K9 = sink A mất broker (dashboard báo
sau thêm 15 giây, D-02). "—": hệ tự chịu, không có tín hiệu riêng (K7a, K8), lỗi phía trình duyệt (K13: = thời gian
chuyển cổng) hoặc người vận hành tự biết (K10a). K13 biến thể pause (chạy tay): dashboard chuyển cổng sau 4,3, POS 7,7.
Bảng "Theo tầng" dưới đây giữ số của lần đo vòng 8 (30/11/2026); so sánh các lần đo ở đoạn tóm tắt vòng 11 (mục 3).

**Theo tầng:**

| Tầng | Dự phòng | Chịu được | Phát hiện sau | Phục hồi sau | Mất gì | Điểm chết còn lại |
|---|---|---|---|---|---|---|
| Broker (Redpanda) | Cụm 3 broker, Raft, RF=3, `acks=all` có fsync | Mất 1/3: không gián đoạn (K7a). Mất 2/3 hay 3/3: quầy vẫn bán (outbox giữ), đối soát giữ số tồn đúng (K7b, K9) | Sink thấy 7–14; dashboard báo cụm mất đa số sau thêm 15 | Bật lại: 3 bản sao khớp chi nhánh sau 5–6 (thật ra đã khớp từ lúc đối soát); sink đọc tiếp 14–15 | Không mất sự kiện, chỉ nhật ký đến muộn. Mất dữ liệu đa số broker: mất nhật ký sự kiện chưa đọc, số tồn dựng lại bằng gossip, đối soát | Không (mất cả 3 broker vẫn bán, vẫn xem đúng số) |
| Bản sao trung tâm | 3 bản, nginx chia tải và tự thử GET bản kế; gossip vá | Mất một node (cut, K3), sink dừng hay lỡ sự kiện (K8), mất CSDL bản sao (sink đọc lại đúng offset), thông điệp hỏng (dead_letter) | Bản sao khác kết luận chi nhánh cùng máy OFFLINE sau 21 | Khớp 10 sau khi cắm lại; gossip vá 12 | Không | Không (dashboard qua cổng vào 0 giây gián đoạn) |
| Cổng vào (nginx) | 3 nginx giống hệt; trang đang mở biết mọi cổng, tự chuyển | Chết (K13 kill): dashboard 3,4, quầy 0,9; treo (pause): dashboard 4,3, POS 7,7 | = thời gian chuyển | Tự chuyển, không tự quay về | Không (lượt bán dở giữ `request_id`) | Trang mở MỚI khi cổng quen đã chết phải tự gõ cổng khác (production: một tên DNS nhiều bản ghi A hoặc VIP) |
| Chi nhánh (`branch_api`, quầy qua cổng vào) | Ghi hộ lên bản sao (PT-14), RECOVERING khi bật lại | Treo (K14), chết cả api lẫn CSDL (K15) | Đa số kết luận OFFLINE sau 16–18 | Quầy bán lại (ghi hộ) sau 15–17; bật lại thì áp ghi hộ, 3 bản sao khớp sau 3–9 | 0 lượt đã báo thành công (5 và 14 lượt ghi hộ áp đủ) | 15–17 giây không bán được (timeout không phân biệt chậm với chết); quầy mở thẳng chi nhánh không ghi hộ được; mạng chia cắt thì hai nơi cùng ghi (lượt thừa REJECTED) |
| CSDL chi nhánh | Standby streaming, fencing, chuỗi nhiều host | Mất primary (K10a) | Không tự phát hiện: người vận hành (dashboard D-21 sau promote: chưa có standby) | 4,7 không bán được (3 gõ lệnh + `make promote`); khớp 7,5 | 0 ở chế độ đồng bộ (PT-12); bất đồng bộ (mặc định) RPO > 0 (K10b: mất 7/7 lượt chưa sang standby) | Promote bằng tay; primary và standby chung một máy |

**Có HA không?** Có, ở tầng broker, bản sao trung tâm và cổng vào: mất một phần tử bất kỳ của các tầng này, quầy vẫn bán,
dashboard qua cổng vào gián đoạn tối đa vài giây, không mất lượt bán nào, số liệu tự khớp lại trong khoảng 15 giây. Tầng
chi nhánh chịu được lỗi nhưng không liền mạch: quầy (mở qua cổng vào) không bán được 15–18 giây tới khi đa số kết luận
chi nhánh chết, rồi bán bằng ghi hộ. Tầng CSDL chi nhánh không tự động: chịu được mất primary, không mất lượt bán ở chế độ
đồng bộ, nhưng cần người chạy `make promote`. **Điểm chết còn lại:** (1) mọi số đo trên là một máy, mất máy là mất tất
cả; (2) promote CSDL chi nhánh bằng tay; (3) trang mở mới phải biết một cổng còn sống; (4) quầy mở thẳng chi nhánh (không
qua cổng vào) không có ghi hộ; (5) mạng chia cắt có thể làm hai nơi cùng ghi (phát hiện lúc áp lại, không chặn trước).
