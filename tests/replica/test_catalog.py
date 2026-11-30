"""Danh mục phía bản sao (vòng 9, PT-15): trụ sở sửa danh mục qua PUT /api/catalog/{id}, bản sao chỉ đưa bản ghi lên
topic `catalog` (không ghi CSDL của mình); consumer áp theo phiên bản; lượt bán mặt hàng mới tới trước bản ghi danh mục
không bị mất.

Gọi Redpanda thay bằng hàm `send` giả (như relay_batch nhận `send`): nhận bản ghi, trả offset hoặc ném lỗi.
"""
import pytest
from fixtures import catalog_record, cell, count, dead_letters, event, product_row, raw_event, snapshot_cell

from common.db import pool
from common.models import CatalogChange
from services import replica

CHANGE = {"name": "Bánh bao nhân thịt", "unit": "cái", "price": 15000, "reorder_point": 10, "active": True}


def test_replica_apply_catalog_idempotent_and_ignores_older(db):
    """PT-15, PT-05: áp lại không đổi gì; phiên bản cũ đến sau bị bỏ qua."""
    assert replica.apply_catalog(catalog_record(21, price=15000), 4) == "applied"
    assert replica.apply_catalog(catalog_record(21, price=15000), 4) == "stale"
    assert replica.apply_catalog(catalog_record(21, price=12000), 2) == "stale"

    assert (product_row(21)["price"], product_row(21)["version"]) == (15000, 4)
    assert count("inventory_snapshot") == 0   # bản sao không tự bịa ô tồn: ô chỉ đến từ sự kiện chi nhánh


def test_publish_catalog_sends_full_record_returns_version_writes_nothing(db):
    """PT-15: bản sao đưa trạng thái đầy đủ lên topic, trả phiên bản = offset + 1, không ghi CSDL của mình."""
    sent = []

    def send(record: dict) -> int:
        sent.append(record)
        return 41

    out = replica.publish_catalog(21, CatalogChange(**CHANGE), send)

    assert out == {"node": "T", "product_id": 21, "version": 42}
    assert sent == [{"product_id": 21, **CHANGE}]
    assert product_row(21) is None


def test_publish_catalog_broker_down_is_503(db):
    """PT-15: broker không xác nhận (mất đa số) thì 503 catalog_unavailable, không ghi gì."""
    def send(_record: dict) -> int:
        raise RuntimeError("Local: Message timed out")

    with pytest.raises(Exception) as e:
        replica.publish_catalog(21, CatalogChange(**CHANGE), send)
    assert e.value.status_code == 503
    assert e.value.detail == {"error": "catalog_unavailable"}
    assert product_row(21) is None


def test_put_catalog_endpoint_uses_publisher(replica_client, monkeypatch):
    """PT-15: PUT /api/catalog/{id} gọi publisher của workers/catalog.py, trả phiên bản."""
    monkeypatch.setattr("workers.catalog.send", lambda record: 6)

    r = replica_client.put("/api/catalog/21", json=CHANGE)

    assert r.status_code == 200
    assert r.json() == {"node": "T", "product_id": 21, "version": 7}


@pytest.mark.parametrize("bad", [{"price": -1}, {"price": 1.5}, {"price": "15000"}, {"name": ""},
                                 {"reorder_point": -1}, {"price": 100_000_001}])
def test_put_catalog_validates(replica_client, monkeypatch, bad):
    """PT-15: tiền là số nguyên (đồng): giá lẻ, giá chuỗi, giá âm, tên rỗng bị từ chối 422, không gửi gì lên topic."""
    sent = []
    monkeypatch.setattr("workers.catalog.send", lambda record: sent.append(record) or 1)

    r = replica_client.put("/api/catalog/21", json=CHANGE | bad)

    assert r.status_code == 422
    assert sent == []


@pytest.mark.parametrize("product_id", [0, -3])
def test_put_catalog_rejects_non_positive_product_id(replica_client, monkeypatch, product_id):
    """PT-15: mã hàng phải dương (consumer bỏ bản ghi mã <= 0); chặn ở cửa, không gửi gì lên topic."""
    sent = []
    monkeypatch.setattr("workers.catalog.send", lambda record: sent.append(record) or 1)

    assert replica_client.put(f"/api/catalog/{product_id}", json=CHANGE).status_code == 422
    assert sent == []


def test_sale_event_before_catalog_record_is_not_lost(replica_client):
    """PT-15, PT-04, PT-06: lượt bán mã 21 tới trước bản ghi danh mục của nó: áp bình thường (không dead_letter), ô và
    sự kiện hiện ngay với tên tạm; bản ghi danh mục tới thì hiện đúng tên."""
    assert replica.handle_message(raw_event(product_id=21, unit_price=15000), 0, 9) == "new"

    assert dead_letters() == []
    assert snapshot_cell(2, 21) == {"qty_on_hand": 40, "last_movement": 7}
    inv = {p["product_id"]: p for p in replica_client.get("/api/inventory").json()}
    assert inv[21]["name"] == "Mã 21 (chưa có trong danh mục)"
    assert inv[21]["by_branch"]["2"]["qty"] == 40
    assert [e["product_id"] for e in replica_client.get("/api/events").json()] == [21]

    replica.apply_catalog(catalog_record(21, name="Bánh bao nhân thịt", price=15000), 1)

    inv = {p["product_id"]: p for p in replica_client.get("/api/inventory").json()}
    assert inv[21]["name"] == "Bánh bao nhân thịt"
    assert inv[21]["by_branch"]["2"]["qty"] == 40


def test_gossip_and_reconcile_accept_cell_of_unknown_product(db):
    """PT-15, PT-10: gossip và đối soát cũng không bị chặn vì mã hàng chưa có trong danh mục của bản sao."""
    assert replica.merge_replica_snapshot("A", [cell(2, 21, 5, qty=3)]) == 1
    assert replica.merge_branch_snapshot(3, {"branch_id": 3, "cells": [
        {"product_id": 22, "qty_on_hand": 0, "last_movement": 9, "node_time": None}]}) == 1

    assert snapshot_cell(2, 21) == {"qty_on_hand": 3, "last_movement": 5}
    assert snapshot_cell(3, 22) == {"qty_on_hand": 0, "last_movement": 9}


def test_event_log_keeps_unit_price(db):
    """PT-15: giá lúc bán đi theo sự kiện vào event_log (để tính doanh thu), không lấy từ danh mục hiện tại."""
    replica.apply_event(event(7, 39, unit_price=5000))

    with pool.connection() as conn:
        row = conn.execute("SELECT unit_price FROM event_log WHERE branch_id = 2 AND movement_id = 7").fetchone()
    assert row["unit_price"] == 5000


def test_heartbeat_catalog_version_in_nodes_and_overview_has_catalog(replica_client):
    """PT-15: chi nhánh báo phiên bản danh mục trong heartbeat; overview có danh mục và phiên bản của bản sao này."""
    replica.apply_catalog(catalog_record(21, price=15000), 5)
    hb = {"branch_id": 2, "branch_name": "CN2", "node_time_ms": 0, "catalog_version": 3}
    assert replica_client.post("/api/heartbeat", json=hb).status_code == 200

    nodes = replica_client.get("/api/nodes").json()
    ov = replica_client.get("/api/overview").json()

    assert nodes[0]["catalog_version"] == 3
    assert ov["catalog_version"] == 5
    cat = {p["product_id"]: p for p in ov["catalog"]}
    assert (len(cat), cat[21]["price"], cat[21]["version"], cat[1]["price"]) == (21, 15000, 5, 8000)
    assert replica_client.get("/api/catalog").json() == ov["catalog"]
    assert set(ov["digest"]["catalog"]) == {"version", "last_ok_at", "failing_since", "last_error"}
