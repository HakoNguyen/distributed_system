"""Điều chuyển hàng ở chi nhánh (vòng 10, PT-16, Saga biên đạo). BRANCH_ID của test là 1.

Chi nhánh nhận bước từ topic `transfer` bằng `apply_transfer(record, offset)` (catalog_loop gọi); bấm Xuất / Nhận ở POS
là `POST /api/transfer/{id}/ship`, `/receive`; relay gửi bước của chi nhánh bằng `relay_transfers(send)` với `send` giả.
Mặc định phiếu đi từ CN1 (chi nhánh này) sang CN2, mã 2 (tồn ban đầu 114), 5 đơn vị.
"""
import threading

import psycopg
import pytest
from fixtures import (age_transfer, count, movement_row, movements_of, progress, seed_branch, set_qty, stock_row,
                      transfer_record, transfer_row, unsent_ids)

from common.db import pool
from services import branch


def incoming(step: str, transfer_id: str = "in1", **kw) -> dict:
    """Bản ghi của phiếu đi TỚI chi nhánh này (CN2 → CN1)."""
    return transfer_record(step, transfer_id, from_branch=2, to_branch=1, **kw)


def requested(transfer_id: str = "t1", offset: int = 0, **kw) -> None:
    assert branch.apply_transfer(transfer_record("REQUESTED", transfer_id, **kw), offset) == "applied"


# ---------------------------------------------------------------------------
# Luồng chính: xuất (CN nguồn), nhận (CN đích)
# ---------------------------------------------------------------------------
def test_requested_record_creates_transfer_without_touching_stock(db):
    """PT-16: nhận phiếu chỉ ghi dòng phiếu (không giữ chỗ), tiến độ đọc tăng cùng transaction; không có gì để gửi."""
    stock = seed_branch()

    requested("t1", offset=7)

    row = transfer_row("t1")
    assert (row["status"], row["from_branch"], row["to_branch"], row["qty"]) == ("REQUESTED", 1, 2, 5)
    assert row["published_at"] is not None          # bước của trụ sở, chi nhánh không phải gửi lại
    assert stock_row(2)["qty_on_hand"] == stock[2]  # không giữ chỗ
    assert progress() == 8


def test_ship_deducts_stock_records_transfer_out_and_marks_step_unsent(branch_client):
    """PT-16, PT-02: xuất trong MỘT transaction: tồn −qty, bộ đếm xuất +qty, sổ cái TRANSFER_OUT không có giá, outbox mang
    bộ đếm, phiếu SHIPPED chờ relay gửi bước."""
    stock = seed_branch()
    requested("t1")

    r = branch_client.post("/api/transfer/t1/ship")

    assert r.status_code == 200
    body = r.json()
    assert (body["transfer_id"], body["status"], body["qty_on_hand"]) == ("t1", "SHIPPED", stock[2] - 5)
    assert stock_row(2) == {"qty_on_hand": stock[2] - 5, "transfer_out_total": 5, "transfer_in_total": 0}
    m = movement_row(body["movement_id"])
    assert (m["move_type"], m["qty_delta"], m["unit_price"]) == ("TRANSFER_OUT", -5, None)
    assert (m["payload"]["transfer_out_total"], m["payload"]["transfer_in_total"]) == (5, 0)
    assert m["payload"]["unit_price"] is None
    row = transfer_row("t1")
    assert (row["status"], row["movement_id"], row["published_at"]) == ("SHIPPED", body["movement_id"], None)


def test_ship_twice_deducts_once(branch_client):
    """PT-16, PT-08: bấm Xuất lần hai (POS gửi lại) trả kết quả cũ, không trừ thêm, chỉ một TRANSFER_OUT."""
    stock = seed_branch()
    requested("t1")
    first = branch_client.post("/api/transfer/t1/ship").json()

    again = branch_client.post("/api/transfer/t1/ship")

    assert again.status_code == 200
    assert again.json()["replayed"] is True
    assert again.json()["movement_id"] == first["movement_id"]
    assert stock_row(2)["qty_on_hand"] == stock[2] - 5
    assert [m["move_type"] for m in movements_of(2)].count("TRANSFER_OUT") == 1


def test_receive_adds_stock_records_transfer_in_once(branch_client):
    """PT-16: CN đích nhận sau khi biết phiếu đã xuất: tồn +qty, bộ đếm nhận +qty, TRANSFER_IN; nhận lần hai không cộng
    thêm."""
    stock = seed_branch()
    branch.apply_transfer(incoming("REQUESTED"), 0)
    branch.apply_transfer(incoming("SHIPPED"), 1)

    r = branch_client.post("/api/transfer/in1/receive")
    again = branch_client.post("/api/transfer/in1/receive")

    assert r.status_code == 200
    assert (r.json()["status"], r.json()["qty_on_hand"]) == ("RECEIVED", stock[2] + 5)
    assert again.json()["replayed"] is True
    assert stock_row(2) == {"qty_on_hand": stock[2] + 5, "transfer_out_total": 0, "transfer_in_total": 5}
    m = movement_row(r.json()["movement_id"])
    assert (m["move_type"], m["qty_delta"], m["unit_price"]) == ("TRANSFER_IN", 5, None)
    assert (transfer_row("in1")["status"], transfer_row("in1")["published_at"]) == ("RECEIVED", None)


def test_receive_before_knowing_shipped_is_refused(branch_client):
    """PT-16: CN đích chưa nhận tin đã xuất (phiếu còn REQUESTED) thì không nhận được: 409, tồn không đổi."""
    stock = seed_branch()
    branch.apply_transfer(incoming("REQUESTED"), 0)

    r = branch_client.post("/api/transfer/in1/receive")

    assert r.status_code == 409
    assert r.json()["detail"] == {"error": "transfer_not_receivable", "status": "REQUESTED"}
    assert stock_row(2)["qty_on_hand"] == stock[2]
    assert transfer_row("in1")["status"] == "REQUESTED"


def test_only_source_ships_only_destination_receives(branch_client):
    """PT-16: CN đích không xuất được, CN nguồn không nhận được; phiếu lạ thì 404."""
    seed_branch()
    branch.apply_transfer(incoming("REQUESTED"), 0)
    requested("t1", offset=1)
    branch.ship_transfer("t1")

    assert branch_client.post("/api/transfer/in1/ship").json()["detail"]["error"] == "transfer_not_shippable"
    assert branch_client.post("/api/transfer/t1/receive").json()["detail"]["error"] == "transfer_not_receivable"
    r = branch_client.post("/api/transfer/khong-co/ship")
    assert (r.status_code, r.json()["detail"]["error"]) == (404, "transfer_not_found")


def test_ship_with_insufficient_stock_keeps_transfer_requested(branch_client):
    """PT-16, PT-09: tồn không đủ (đã bán mất) thì 422, rollback cả phiếu: vẫn REQUESTED, tồn và sổ cái không đổi."""
    seed_branch()
    requested("t1")
    set_qty(2, 3)
    before = len(movements_of(2))

    r = branch_client.post("/api/transfer/t1/ship")

    assert r.status_code == 422
    assert r.json()["detail"] == {"error": "insufficient_stock", "qty_on_hand": 3}
    assert transfer_row("t1")["status"] == "REQUESTED"
    assert stock_row(2) == {"qty_on_hand": 3, "transfer_out_total": 0, "transfer_in_total": 0}
    assert len(movements_of(2)) == before


def test_receive_without_stock_row_is_not_found_and_retriable(branch_client):
    """PT-16: CN đích chưa có dòng tồn của mã (danh mục mã mới chưa tới) thì 404, phiếu vẫn SHIPPED để nhận lại sau."""
    seed_branch()
    branch.apply_transfer(incoming("REQUESTED", product_id=21), 0)
    branch.apply_transfer(incoming("SHIPPED", product_id=21), 1)

    r = branch_client.post("/api/transfer/in1/receive")

    assert (r.status_code, r.json()["detail"]["error"]) == (404, "product_not_found")
    assert transfer_row("in1")["status"] == "SHIPPED"


def test_ship_and_receive_blocked_while_recovering(branch_client):
    """PT-16, PT-14: đang RECOVERING thì xuất, nhận cũng 503 như bán; danh sách phiếu vẫn đọc được."""
    seed_branch()
    requested("t1")
    branch.recovery["state"] = "RECOVERING"

    assert branch_client.post("/api/transfer/t1/ship").status_code == 503
    assert branch_client.post("/api/transfer/t1/receive").status_code == 503
    listed = branch_client.get("/api/transfer").json()
    assert [t["transfer_id"] for t in listed] == ["t1"]
    assert 0 <= listed[0]["age_s"] < 60  # POS dùng để chỉ báo CN nhận phiếu mới đổi
    assert transfer_row("t1")["status"] == "REQUESTED"


def test_transfer_moves_cannot_carry_price(db):
    """PT-16, PT-15: CHECK của sổ cái: TRANSFER_OUT có giá bị CSDL từ chối (chỉ SALE có giá, không vào doanh thu)."""
    seed_branch()
    with pytest.raises(psycopg.errors.CheckViolation):
        with pool.connection() as conn:
            conn.execute("""INSERT INTO stock_movement (product_id, move_type, qty_delta, qty_after, unit_price)
                            VALUES (2, 'TRANSFER_OUT', -1, 1, 5000)""")


# ---------------------------------------------------------------------------
# Huỷ, quá hạn, chạy đua: chỉ CSDL CN nguồn quyết
# ---------------------------------------------------------------------------
def test_cancel_before_ship_compensates_and_leaves_no_reservation(branch_client):
    """PT-16: lệnh huỷ tới khi còn REQUESTED thì CANCELLED (`cancelled`), chờ relay gửi; tồn, sổ cái không đổi (không có
    giữ chỗ nào để trả); xuất sau đó bị từ chối."""
    stock = seed_branch()
    requested("t1")
    before = len(movements_of(2))

    assert branch.apply_transfer(transfer_record("CANCEL_REQUESTED", "t1"), 1) == "applied"

    row = transfer_row("t1")
    assert (row["status"], row["reason"], row["published_at"]) == ("CANCELLED", "cancelled", None)
    assert stock_row(2)["qty_on_hand"] == stock[2]
    assert len(movements_of(2)) == before
    r = branch_client.post("/api/transfer/t1/ship")
    assert r.status_code == 409
    assert r.json()["detail"] == {"error": "transfer_not_shippable", "status": "CANCELLED"}


def test_cancel_after_ship_is_ignored(branch_client):
    """PT-16: đã xuất (bước then chốt) thì lệnh huỷ tới sau bị bỏ: phiếu vẫn SHIPPED, không có bước mới để gửi."""
    stock = seed_branch()
    requested("t1")
    branch_client.post("/api/transfer/t1/ship")
    branch.relay_transfers(lambda records: None)

    assert branch.apply_transfer(transfer_record("CANCEL_REQUESTED", "t1"), 1) == "stale"

    row = transfer_row("t1")
    assert (row["status"], row["reason"]) == ("SHIPPED", None)
    assert row["published_at"] is not None
    assert stock_row(2)["qty_on_hand"] == stock[2] - 5


def test_destination_ignores_cancel_request(db):
    """PT-16: chỉ CN nguồn quyết huỷ; CN đích nhận CANCEL_REQUESTED thì không đổi gì, chờ bản ghi CANCELLED của CN nguồn."""
    seed_branch()
    branch.apply_transfer(incoming("REQUESTED"), 0)

    assert branch.apply_transfer(incoming("CANCEL_REQUESTED"), 1) == "stale"
    assert transfer_row("in1")["status"] == "REQUESTED"
    assert branch.apply_transfer(incoming("CANCELLED", reason="cancelled"), 2) == "applied"
    row = transfer_row("in1")
    assert (row["status"], row["reason"]) == ("CANCELLED", "cancelled")
    assert row["published_at"] is not None   # bước của CN nguồn, CN đích không gửi lại


def test_race_between_ship_and_cancel_has_exactly_one_winner(db):
    """PT-16: xuất (POS) và áp lệnh huỷ (consumer) chạy song song trên cùng phiếu: đúng một bên thắng. Phiếu SHIPPED thì
    có đúng một TRANSFER_OUT; phiếu CANCELLED thì không có biến động nào."""
    stock = seed_branch()
    n = 12
    for i in range(n):
        requested(f"r{i}", offset=i, qty=1)
    errors = []

    def ship(tid: str, gate: threading.Barrier) -> None:
        gate.wait()
        try:
            branch.ship_transfer(tid)
        except Exception as e:  # thua cuộc đua: 409
            errors.append(getattr(e, "status_code", e))

    def cancel(tid: str, offset: int, gate: threading.Barrier) -> None:
        gate.wait()
        branch.apply_transfer(transfer_record("CANCEL_REQUESTED", tid, qty=1), offset)

    for i in range(n):
        gate = threading.Barrier(2)
        threads = [threading.Thread(target=ship, args=(f"r{i}", gate)),
                   threading.Thread(target=cancel, args=(f"r{i}", 100 + i, gate))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    statuses = [transfer_row(f"r{i}")["status"] for i in range(n)]
    shipped = statuses.count("SHIPPED")
    assert set(statuses) <= {"SHIPPED", "CANCELLED"}
    assert shipped + statuses.count("CANCELLED") == n
    assert [m["move_type"] for m in movements_of(2)].count("TRANSFER_OUT") == shipped
    assert stock_row(2) == {"qty_on_hand": stock[2] - shipped, "transfer_out_total": shipped, "transfer_in_total": 0}
    assert all(e == 409 for e in errors) and len(errors) == n - shipped


def test_expired_requested_transfer_is_cancelled_by_source(db):
    """PT-16: CN nguồn tự đếm hạn bằng đồng hồ CSDL của nó (từ lúc nhận phiếu): quá hạn chưa xuất thì CANCELLED
    (`expired`), chờ gửi; phiếu còn hạn, phiếu đã xuất, phiếu đi tới chi nhánh này thì không đổi."""
    stock = seed_branch()
    requested("old", offset=0, expire_s=30)
    requested("fresh", offset=1, expire_s=30)
    requested("gone", offset=2, expire_s=30)
    branch.ship_transfer("gone")
    branch.apply_transfer(incoming("REQUESTED", "in-old", expire_s=30), 3)
    for tid in ("old", "gone", "in-old"):
        age_transfer(tid, 31)

    assert branch.expire_transfers() == 1

    old = transfer_row("old")
    assert (old["status"], old["reason"], old["published_at"]) == ("CANCELLED", "expired", None)
    assert transfer_row("fresh")["status"] == "REQUESTED"
    assert transfer_row("gone")["status"] == "SHIPPED"
    assert transfer_row("in-old")["status"] == "REQUESTED"   # CN đích không quyết hạn
    assert stock_row(2)["qty_on_hand"] == stock[2] - 5
    assert branch.expire_transfers() == 0


# ---------------------------------------------------------------------------
# Áp bản ghi từ topic: lũy đẳng, chỉ đi tới
# ---------------------------------------------------------------------------
def test_status_only_moves_forward(db):
    """PT-16, PT-05: nhận trùng hay bản ghi bước cũ không làm trạng thái lùi; CANCELLED không vào được sau SHIPPED."""
    seed_branch()
    branch.apply_transfer(incoming("REQUESTED"), 0)
    branch.apply_transfer(incoming("SHIPPED"), 1)

    assert branch.apply_transfer(incoming("REQUESTED"), 0) == "stale"
    assert branch.apply_transfer(incoming("SHIPPED"), 1) == "stale"
    assert branch.apply_transfer(incoming("CANCELLED", reason="expired"), 2) == "stale"
    assert transfer_row("in1")["status"] == "SHIPPED"


def test_source_sees_destination_receipt(branch_client):
    """PT-16: CN nguồn nhận bản ghi RECEIVED của CN đích: phiếu RECEIVED, không có gì mới để gửi, tồn không đổi."""
    stock = seed_branch()
    requested("t1")
    branch_client.post("/api/transfer/t1/ship")
    branch.relay_transfers(lambda records: None)

    assert branch.apply_transfer(transfer_record("RECEIVED", "t1"), 5) == "applied"

    assert transfer_row("t1")["status"] == "RECEIVED"
    assert transfer_row("t1")["published_at"] is not None
    assert stock_row(2)["qty_on_hand"] == stock[2] - 5
    assert branch_client.post("/api/transfer/t1/ship").json()["replayed"] is True   # POS gửi lại muộn vẫn an toàn


def test_records_of_other_branches_only_advance_progress(db):
    """PT-16: phiếu giữa CN2 và CN3 không ghi gì ở CN1, nhưng tiến độ đọc vẫn tăng (đọc lại không phải đi qua nó)."""
    seed_branch()

    assert branch.apply_transfer(transfer_record("REQUESTED", "x", from_branch=2, to_branch=3), 41) == "ignored"
    assert count("transfer") == 0
    assert progress() == 42
    assert branch.transfer_offset() == 42


def test_progress_never_goes_back(db):
    """PT-16: đọc lại từ offset cũ (consumer gán lại sau lỗi) không làm tiến độ lùi."""
    seed_branch()
    requested("t1", offset=9)
    branch.apply_transfer(transfer_record("REQUESTED", "t1"), 3)

    assert progress() == 10


@pytest.mark.parametrize("bad", [
    {"step": "LOST"},
    {"qty": 0},
    {"qty": 1.5},
    {"from_branch": 2, "to_branch": 2},
    {"transfer_id": "có dấu cách"},
    {"expire_s": 5},
])
def test_invalid_record_writes_nothing(db, bad):
    """PT-16: bản ghi sai dạng (bước lạ, số lượng sai, hai chi nhánh trùng, mã phiếu sai dạng, hạn ngoài khoảng): ném
    ValueError, không ghi phiếu, không tăng tiến độ (consumer bỏ qua và đọc tiếp)."""
    seed_branch()
    with pytest.raises(ValueError):
        branch.apply_transfer(transfer_record("REQUESTED", "t1") | bad, 0)
    assert count("transfer") == 0
    assert progress() is None


def test_destination_offline_applies_backlog_then_receives_once(branch_client):
    """PT-16 (K20): CN đích mất mạng lúc hàng đang đi đường; có mạng lại thì consumer áp dồn các bước theo thứ tự (kể cả
    bản ghi trùng do relay gửi lại), rồi nhận đúng một lần."""
    stock = seed_branch()
    backlog = [incoming("REQUESTED"), incoming("SHIPPED"), incoming("SHIPPED")]   # SHIPPED trùng: relay gửi lại
    for offset, rec in enumerate(backlog, start=20):
        branch.apply_transfer(rec, offset)

    branch_client.post("/api/transfer/in1/receive")
    branch_client.post("/api/transfer/in1/receive")

    assert stock_row(2) == {"qty_on_hand": stock[2] + 5, "transfer_out_total": 0, "transfer_in_total": 5}
    assert [m["move_type"] for m in movements_of(2)].count("TRANSFER_IN") == 1
    assert progress() == 23


# ---------------------------------------------------------------------------
# Relay: bảng transfer là outbox của các bước
# ---------------------------------------------------------------------------
def test_relay_sends_own_steps_then_marks_published(branch_client):
    """PT-16, PT-03: relay gửi đúng các bước chi nhánh này làm (xuất, huỷ), rồi mới đánh dấu; phiếu chỉ nhận về thì không
    gửi."""
    seed_branch()
    requested("t1", offset=0)
    requested("t2", offset=1)
    branch.apply_transfer(incoming("REQUESTED"), 2)
    branch_client.post("/api/transfer/t1/ship")
    branch.apply_transfer(transfer_record("CANCEL_REQUESTED", "t2"), 3)
    sent = []

    n = branch.relay_transfers(sent.extend)

    assert n == 2
    assert sorted((r["transfer_id"], r["step"], r["reason"]) for r in sent) == [
        ("t1", "SHIPPED", None), ("t2", "CANCELLED", "cancelled")]
    assert sent[0].keys() == transfer_record("SHIPPED").keys()
    assert branch.relay_transfers(sent.extend) == 0
    assert all(transfer_row(t)["published_at"] is not None for t in ("t1", "t2"))


def test_relay_send_failure_marks_nothing(branch_client):
    """PT-03: broker chưa xác nhận thì không đánh dấu, lần sau gửi lại (bên nhận áp lũy đẳng)."""
    seed_branch()
    requested("t1")
    branch_client.post("/api/transfer/t1/ship")

    def fail(records):
        raise RuntimeError("broker down")

    with pytest.raises(RuntimeError):
        branch.relay_transfers(fail)
    assert transfer_row("t1")["published_at"] is None
    assert len(unsent_ids()) >= 1   # sự kiện TRANSFER_OUT vẫn chờ relay ở outbox như mọi biến động


# ---------------------------------------------------------------------------
# Bộ đếm đi theo mọi sự kiện và snapshot (để bản sao giữ ô nhất quán)
# ---------------------------------------------------------------------------
def test_sale_event_and_snapshot_carry_transfer_counters(branch_client):
    """PT-16, PT-07: sau khi xuất, lượt bán kế tiếp vẫn mang bộ đếm của ô (ghi đè ô ở bản sao không làm mất "đang đi
    đường"); snapshot cho đối soát có bộ đếm."""
    seed_branch()
    requested("t1")
    branch_client.post("/api/transfer/t1/ship")

    sale = branch_client.post("/api/sale", json={"product_id": 2, "qty": 1}).json()

    payload = movement_row(sale["movement_id"])["payload"]
    assert (payload["transfer_out_total"], payload["transfer_in_total"]) == (5, 0)
    cell = next(c for c in branch.snapshot()["cells"] if c["product_id"] == 2)
    assert (cell["transfer_out_total"], cell["transfer_in_total"]) == (5, 0)
    other = next(c for c in branch.snapshot()["cells"] if c["product_id"] == 1)
    assert (other["transfer_out_total"], other["transfer_in_total"]) == (0, 0)
