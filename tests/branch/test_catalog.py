"""Danh mục phía chi nhánh (vòng 9, PT-15): áp bản ghi topic `catalog` theo phiên bản tăng dần, lũy đẳng, chịu lệch thứ
tự; mặt hàng mới có dòng tồn 0 và biến động INIT qua outbox; chi nhánh mới hoặc mất dữ liệu dựng lại danh mục từ topic.

Phần đọc Redpanda nằm trong workers/catalog.py; ở đây gọi thẳng `apply_catalog(record, version)` với dữ liệu đã đọc về,
version = offset + 1 của thông điệp.
"""
import pytest
from fixtures import catalog_record, count, movements_of, product_row, seed_branch, unsent_ids

from services import branch


def test_apply_catalog_is_idempotent(db):
    """PT-15: áp cùng một bản ghi hai lần như một lần; lần hai không đổi gì."""
    rec = catalog_record(2, name="Mì gói tôm chua cay", unit="gói", price=4000, reorder_point=50)

    assert branch.apply_catalog(rec, 3) == "applied"
    assert branch.apply_catalog(rec, 3) == "stale"

    assert product_row(2) == {"product_id": 2, "name": "Mì gói tôm chua cay", "unit": "gói", "reorder_point": 50,
                              "price": 4000, "active": True, "version": 3}


def test_older_version_arriving_late_is_ignored(db):
    """PT-15, PT-05: v5 (giá 4500) rồi v3 (giá 4000) đến sau: giữ v5; thứ tự so bằng phiên bản (offset), không đồng hồ."""
    assert branch.apply_catalog(catalog_record(2, price=4500), 5) == "applied"
    assert branch.apply_catalog(catalog_record(2, price=4000), 3) == "stale"

    assert (product_row(2)["price"], product_row(2)["version"]) == (4500, 5)


def test_new_product_gets_zero_stock_and_one_init_event(db):
    """PT-15, PT-02: mặt hàng mới có dòng tồn 0 và đúng một biến động INIT 0 qua outbox, cả khi bản ghi bị áp lại."""
    seed_branch()
    before = unsent_ids()
    rec = catalog_record(21, name="Bánh bao nhân thịt", price=15000)

    branch.apply_catalog(rec, 1)
    branch.apply_catalog(rec, 1)                              # đọc lại (khởi động lại, offset chưa tiến)
    branch.apply_catalog(catalog_record(21, price=16000), 2)  # đổi giá: không phải mặt hàng mới

    moves = movements_of(21)
    assert [(m["move_type"], m["qty_delta"], m["qty_after"], m["unit_price"]) for m in moves] == [("INIT", 0, 0, None)]
    assert unsent_ids() == before + [moves[0]["movement_id"]]
    inv = {r["product_id"]: r for r in branch.list_inventory()}
    assert (inv[21]["qty_on_hand"], inv[21]["price"], inv[21]["name"]) == (0, 16000, "Mặt hàng 21")


def test_fresh_branch_rebuilds_catalog_from_topic(db):
    """PT-15: chi nhánh mới (danh mục nền, phiên bản 0) đọc topic compacted từ offset 0; nhận trùng, đảo thứ tự vẫn ra
    đúng danh mục mới nhất; offset bắt đầu lần sau = phiên bản lớn nhất đã áp."""
    assert branch.catalog_version() == 0   # danh mục nền: consumer assign từ offset 0 (đọc lại từ đầu)
    log = [  # (offset, bản ghi) còn lại trên topic sau compaction: mỗi mã một bản ghi mới nhất
        (2, catalog_record(2, name="Mì gói tôm chua cay", unit="gói", price=4500, reorder_point=50)),
        (4, catalog_record(21, name="Bánh bao nhân thịt", price=15000)),
        (5, catalog_record(3, name="Nước suối 500ml", unit="chai", price=6000, reorder_point=40, active=False)),
    ]
    for offset, rec in log + log[::-1] + log:   # đọc lại nhiều lần, có lượt ngược thứ tự
        branch.apply_catalog(rec, offset + 1)

    assert (product_row(2)["price"], product_row(2)["version"]) == (4500, 3)
    assert (product_row(21)["name"], product_row(21)["version"]) == ("Bánh bao nhân thịt", 5)
    assert (product_row(3)["active"], product_row(3)["version"]) == (False, 6)
    assert product_row(1)["version"] == 0          # mã không có thay đổi giữ bản nền
    assert branch.catalog_version() == 6           # lần khởi động sau assign từ offset 6
    assert len(movements_of(21)) == 1


@pytest.mark.parametrize("bad", [
    {"price": -1}, {"price": 1.5}, {"price": "15000"}, {"name": ""}, {"product_id": 0}, {"reorder_point": -1},
])
def test_invalid_catalog_record_writes_nothing(db, bad):
    """PT-15: bản ghi sai dạng (đọc từ Redpanda, có thể do người gõ tay vào topic) bị từ chối, không ghi gì."""
    with pytest.raises(ValueError):
        branch.apply_catalog(catalog_record(21) | bad, 1)
    assert product_row(21) is None
    assert count("outbox") == 0


def test_inventory_and_status_expose_price_active_catalog_version(branch_client):
    """PT-15: POS đọc giá, trạng thái bán và phiên bản danh mục chi nhánh đang dùng."""
    seed_branch()
    branch.apply_catalog(catalog_record(2, name="Mì gói tôm chua cay", unit="gói", price=4000, active=False), 7)

    inv = {r["product_id"]: r for r in branch_client.get("/api/inventory").json()}
    st = branch_client.get("/api/status").json()

    assert (inv[1]["price"], inv[1]["active"]) == (8000, True)
    assert (inv[2]["price"], inv[2]["active"]) == (4000, False)
    assert st["catalog"]["version"] == 7
    assert set(st["catalog"]) == {"version", "last_ok_at", "failing_since", "last_error"}
