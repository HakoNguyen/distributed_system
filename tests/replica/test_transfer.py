"""Điều chuyển hàng ở bản sao (vòng 10, PT-16): tồn toàn chuỗi (tại chi nhánh + đang đi đường) bảo toàn ở mọi thứ tự
nhận, mọi kênh; bản sao chỉ đưa lệnh tạo, lệnh huỷ lên topic `transfer` (không ghi CSDL, không quyết bước nào) và ghép
trạng thái phiếu từ topic để dashboard theo dõi.

Phiếu mẫu: CN1 chuyển 30 gói mã 2 sang CN2. Ban đầu CN1 có 100, CN2 có 10: tồn toàn chuỗi 110.
Gọi Redpanda thay bằng hàm `send` giả: nhận bản ghi, trả offset hoặc ném lỗi.
"""
import hashlib
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException
from fixtures import cell, chain_total, count, raw_event, replica_cell, transfer_event, transfer_record, transfer_row

from common.db import pool
from common.models import TransferRequest
from services import replica

NOW = datetime.now(timezone.utc).isoformat()
REQ = {"from_branch": 1, "to_branch": 2, "product_id": 2, "qty": 30, "expire_s": 600}

OUT = transfer_event(2, 70, 30, 0, branch_id=1, move_type="TRANSFER_OUT", qty_delta=-30)   # CN1 xuất 30
IN = transfer_event(2, 40, 0, 30, branch_id=2, move_type="TRANSFER_IN", qty_delta=30)      # CN2 nhận 30


def start() -> None:
    replica.apply_event(transfer_event(1, 100, branch_id=1, move_type="INIT", qty_delta=100))
    replica.apply_event(transfer_event(1, 10, branch_id=2, move_type="INIT", qty_delta=10))


def chain() -> tuple[int, int]:
    """(tồn toàn chuỗi, đang đi đường) của mã 2 theo bản sao này."""
    with pool.connection() as conn:
        return chain_total(2, replica.query_inventory(conn))


def snap(tid: str = "t1") -> dict | None:
    return transfer_row(tid, "transfer_snapshot")


def apply(step: str, offset: int, tid: str = "t1", **kw) -> str:
    return replica.apply_transfer(transfer_record(step, tid, qty=30, **kw), offset)


# ---------------------------------------------------------------------------
# Tồn toàn chuỗi bảo toàn (bộ đếm trong ô)
# ---------------------------------------------------------------------------
def test_chain_total_constant_when_ship_arrives_before_receive(db):
    """PT-16: nhận tin xuất rồi tin nhận: tổng 110 ở mọi bước, đang đi đường 0 → 30 → 0."""
    start()
    assert chain() == (110, 0)

    replica.apply_event(OUT)
    assert chain() == (110, 30)

    replica.apply_event(IN)
    assert chain() == (110, 0)


def test_chain_total_constant_when_receive_arrives_before_ship(db):
    """PT-16, PT-05: hai chi nhánh nằm ở hai phân hoạch khác nhau, tin nhận có thể tới trước tin xuất: đang đi đường tạm
    âm nhưng tổng vẫn 110, không đếm hai lần."""
    start()

    replica.apply_event(IN)
    assert chain() == (110, -30)

    replica.apply_event(OUT)
    assert chain() == (110, 0)


def test_duplicate_transfer_events_do_not_change_total(db):
    """PT-16, PT-04: relay gửi lại tin xuất, tin nhận: bản trùng bị bỏ, tổng không đổi."""
    start()
    for e in (OUT, OUT, IN, IN, OUT):
        replica.apply_event(e)

    assert chain() == (110, 0)


def test_later_sale_keeps_in_transit(db):
    """PT-16: lượt bán ở CN1 sau khi xuất ghi đè ô nhưng mang bộ đếm của ô: đang đi đường giữ 30, tổng giảm đúng 1 (bán)."""
    start()
    replica.apply_event(OUT)

    replica.apply_event(transfer_event(3, 69, 30, 0, branch_id=1))

    assert chain() == (109, 30)


def test_gossip_patch_carries_in_transit(db):
    """PT-16, PT-10: bản sao lỡ tin xuất, gossip vá ô CN1 kèm bộ đếm: tổng vẫn 110, đang đi đường 30."""
    start()

    replica.merge_replica_snapshot("A", [cell(1, 2, 2, 70) | {"transfer_out_total": 30, "transfer_in_total": 0}])

    assert chain() == (110, 30)


def test_reconcile_patch_carries_in_transit(db):
    """PT-16, PT-10, PT-07: đối soát đọc snapshot chi nhánh có bộ đếm: tổng vẫn đúng sau khi cả hai ô được vá."""
    start()
    payload = lambda b, m, q, o, i: {"branch_id": b, "cells": [
        {"product_id": 2, "qty_on_hand": q, "last_movement": m, "node_time": NOW,
         "transfer_out_total": o, "transfer_in_total": i}]}

    replica.merge_branch_snapshot(2, payload(2, 2, 40, 0, 30))
    assert chain() == (110, -30)
    replica.merge_branch_snapshot(1, payload(1, 2, 70, 30, 0))
    assert chain() == (110, 0)


def test_counters_are_not_part_of_fingerprint(db):
    """PT-16: dấu vân tay chỉ gồm tồn tại chi nhánh từng ô (b:p:q), nên fp_truth của chaos-check vẫn đúng khi có hàng đang
    đi đường."""
    start()
    replica.apply_event(OUT)

    with pool.connection() as conn:
        fp = replica.query_digest(conn)["fingerprint"]

    assert fp == hashlib.md5(b"1:2:70,2:2:10").hexdigest()[:8]


def test_transfer_moves_are_not_revenue(replica_client):
    """PT-16, PT-15: TRANSFER_OUT, TRANSFER_IN không có giá, không vào doanh thu; chỉ lượt bán được tính."""
    today = {"node_time": NOW}
    replica.apply_event(transfer_event(1, 100, branch_id=1, move_type="INIT", qty_delta=100) | today)
    replica.apply_event(OUT | today)
    replica.apply_event(IN | today)
    replica.apply_event(transfer_event(3, 68, 30, 0, branch_id=1, qty_delta=-2) | today | {"unit_price": 5000})

    assert replica_client.get("/api/overview").json()["revenue"] == {"1": {"amount": 10000, "sales": 1}}


def test_sink_accepts_transfer_events(db):
    """PT-16, PT-06: sự kiện TRANSFER_OUT kèm bộ đếm đúng dạng thì sink áp bình thường, không vào dead_letter."""
    raw = raw_event(move_type="TRANSFER_OUT", qty_delta=-5, transfer_out_total=5, transfer_in_total=0)

    assert replica.handle_message(raw, 0, 1) == "new"
    assert count("dead_letter") == 0


def test_inventory_endpoint_shows_in_transit(replica_client):
    """PT-16: overview, /api/inventory có `in_transit` từng mã, `total` gồm hàng đang đi đường."""
    start()
    replica.apply_event(OUT)

    p = next(p for p in replica_client.get("/api/inventory").json() if p["product_id"] == 2)

    assert (p["total"], p["in_transit"], p["by_branch"]["1"]["qty"]) == (110, 30, 70)


# ---------------------------------------------------------------------------
# Ghép trạng thái phiếu từ topic
# ---------------------------------------------------------------------------
def test_apply_transfer_builds_status_forward_only(db):
    """PT-16, PT-05: REQUESTED → SHIPPED → RECEIVED; nhận trùng, bước cũ đến sau không làm lùi; tiến độ đọc tăng."""
    assert apply("REQUESTED", 0) == "applied"
    assert (snap()["status"], snap()["shipped_at"]) == ("REQUESTED", None)
    assert apply("SHIPPED", 1) == "applied"
    assert snap()["shipped_at"] is not None
    assert apply("RECEIVED", 2) == "applied"

    assert apply("REQUESTED", 0) == "stale"
    assert apply("SHIPPED", 1) == "stale"
    assert apply("CANCELLED", 3, reason="cancelled") == "stale"
    row = snap()
    assert (row["status"], row["qty"], row["from_branch"], row["to_branch"]) == ("RECEIVED", 30, 1, 2)
    assert row["finished_at"] is not None
    with pool.connection() as conn:
        assert replica.transfer_offset(conn) == 4


def test_cancel_request_is_only_a_flag_until_source_decides(db):
    """PT-16: bản sao thấy lệnh huỷ thì chỉ bật cờ; CN nguồn quyết. Lệnh huỷ tới sau khi đã xuất không bật cờ."""
    apply("REQUESTED", 0)
    apply("CANCEL_REQUESTED", 1)
    assert (snap()["status"], snap()["cancel_requested"]) == ("REQUESTED", True)
    apply("CANCELLED", 2, reason="cancelled")
    assert (snap()["status"], snap()["reason"]) == ("CANCELLED", "cancelled")

    apply("REQUESTED", 3, tid="t2")
    apply("SHIPPED", 4, tid="t2")
    apply("CANCEL_REQUESTED", 5, tid="t2")
    assert (snap("t2")["status"], snap("t2")["cancel_requested"]) == ("SHIPPED", False)


def test_invalid_transfer_record_writes_nothing(db):
    """PT-16: bản ghi sai dạng từ topic: ValueError, không ghi gì."""
    with pytest.raises(ValueError):
        replica.apply_transfer(transfer_record("REQUESTED") | {"qty": -1}, 0)
    assert count("transfer_snapshot") == 0


def test_overview_lists_transfers_with_age(replica_client):
    """PT-16: overview có `transfers` (kèm tên hàng, `age_s` từ bước gần nhất bản sao này thấy) cho dashboard, D-25."""
    apply("REQUESTED", 0)
    apply("SHIPPED", 1)

    t = replica_client.get("/api/overview").json()["transfers"]

    assert [(x["transfer_id"], x["status"], x["name"]) for x in t] == [("t1", "SHIPPED", "Mì gói tôm chua cay")]
    assert 0 <= t[0]["age_s"] < 60
    assert replica_client.get("/api/transfer").json()[0]["transfer_id"] == "t1"


# ---------------------------------------------------------------------------
# Tạo, huỷ phiếu: bản sao chỉ đưa lên topic
# ---------------------------------------------------------------------------
def test_publish_transfer_sends_requested_record_writes_nothing(db):
    """PT-16, PT-07: bản sao đưa bản ghi REQUESTED lên topic, trả offset, không ghi CSDL của mình (consumer áp như mọi
    node)."""
    replica_cell(1, 2, 30)
    sent = []

    out = replica.publish_transfer("t1", TransferRequest(**REQ), lambda r: sent.append(r) or 41)

    assert out == {"node": "T", "transfer_id": "t1", "offset": 41}
    assert sent == [{"transfer_id": "t1", "step": "REQUESTED", **REQ, "reason": None, "stock_request_id": None}]
    assert count("transfer_snapshot") == 0


def test_publish_transfer_unknown_product_or_broker_down(db):
    """PT-16: mã hàng không có trong danh mục bản sao thì 404, không gửi; broker không xác nhận thì 503."""
    replica_cell(1, 2, 100)
    sent = []
    with pytest.raises(HTTPException) as e:
        replica.publish_transfer("t1", TransferRequest(**REQ | {"product_id": 99}), lambda r: sent.append(r) or 1)
    assert (e.value.status_code, e.value.detail["error"], sent) == (404, "product_not_found", [])

    def down(record):
        raise RuntimeError("broker down")

    with pytest.raises(HTTPException) as e:
        replica.publish_transfer("t1", TransferRequest(**REQ), down)
    assert (e.value.status_code, e.value.detail["error"]) == (503, "transfer_unavailable")


def test_put_transfer_endpoint_uses_publisher(replica_client, monkeypatch):
    """PT-16: PUT /api/transfer/{id} gọi publisher của workers/catalog.py."""
    monkeypatch.setattr("workers.catalog.send_transfer", lambda record: 6)
    replica_cell(1, 2, 100)

    r = replica_client.put("/api/transfer/ab12-cd", json=REQ)

    assert r.status_code == 200
    assert r.json() == {"node": "T", "transfer_id": "ab12-cd", "offset": 6}



def test_publish_transfer_more_than_source_stock(db):
    """PT-16, PT-09: số lượng lớn hơn tồn CN gửi theo bản sao (chưa có ô thì tính 0) thì 422 `insufficient_stock` kèm
    `qty_on_hand`, không gửi; bằng đúng tồn thì gửi."""
    sent = []
    with pytest.raises(HTTPException) as e:
        replica.publish_transfer("t1", TransferRequest(**REQ), lambda r: sent.append(r) or 1)
    assert (e.value.status_code, e.value.detail) == (422, {"error": "insufficient_stock", "qty_on_hand": 0})

    replica_cell(1, 2, 29)
    replica_cell(2, 2, 500)  # tồn CN nhận không tính
    with pytest.raises(HTTPException) as e:
        replica.publish_transfer("t1", TransferRequest(**REQ), lambda r: sent.append(r) or 1)
    assert (e.value.status_code, e.value.detail["qty_on_hand"], sent) == (422, 29, [])

    with pool.connection() as conn:
        conn.execute("UPDATE inventory_snapshot SET qty_on_hand = 30 WHERE branch_id = 1")
    assert replica.publish_transfer("t1", TransferRequest(**REQ), lambda r: sent.append(r) or 1)["offset"] == 1
    assert len(sent) == 1


@pytest.mark.parametrize("path, bad", [
    ("t1", {"to_branch": 1}),
    ("t1", {"qty": 0}),
    ("t1", {"qty": 1001}),
    ("t1", {"qty": 1.5}),
    ("t1", {"expire_s": 5}),
    ("có dấu cách", {}),
])
def test_put_transfer_validates(replica_client, monkeypatch, path, bad):
    """PT-16: hai chi nhánh trùng, số lượng ngoài 1–1000 hoặc số lẻ, hạn ngoài khoảng, mã phiếu sai dạng: 422, không gửi."""
    sent = []
    monkeypatch.setattr("workers.catalog.send_transfer", lambda record: sent.append(record) or 1)

    assert replica_client.put(f"/api/transfer/{path}", json=REQ | bad).status_code == 422
    assert sent == []


def test_cancel_sends_request_only_while_requested(replica_client, monkeypatch):
    """PT-16 (K19): còn REQUESTED thì gửi CANCEL_REQUESTED; đã xuất thì 409 `transfer_not_cancellable` (sau khi xuất không
    huỷ được), không gửi; phiếu lạ thì 404."""
    sent = []
    monkeypatch.setattr("workers.catalog.send_transfer", lambda record: sent.append(record) or 9)
    apply("REQUESTED", 0)
    apply("REQUESTED", 1, tid="t2")
    apply("SHIPPED", 2, tid="t2")

    ok = replica_client.post("/api/transfer/t1/cancel")
    shipped = replica_client.post("/api/transfer/t2/cancel")
    unknown = replica_client.post("/api/transfer/khong-co/cancel")

    assert (ok.status_code, ok.json()) == (200, {"node": "T", "transfer_id": "t1", "offset": 9})
    assert [(r["transfer_id"], r["step"], r["qty"]) for r in sent] == [("t1", "CANCEL_REQUESTED", 30)]
    assert shipped.status_code == 409
    assert shipped.json()["detail"] == {"error": "transfer_not_cancellable", "status": "SHIPPED"}
    assert (unknown.status_code, unknown.json()["detail"]["error"]) == (404, "transfer_not_found")
