"""Doanh thu theo chi nhánh trong ngày (vòng 9, PT-15): tính từ event_log của bản sao, mỗi lượt bán mang giá lúc bán,
nên đổi giá giữa ngày không làm sai doanh thu. Ngày theo node_time (giờ chi nhánh) ở múi giờ Asia/Ho_Chi_Minh."""
from datetime import datetime, timedelta, timezone

from fixtures import event, handoff_pull, seed_branch, set_qty

from common.db import pool
from services import branch, replica

NOW = datetime.now(timezone.utc)
TODAY = NOW.isoformat()
YESTERDAY = (NOW - timedelta(days=1)).isoformat()


def revenue(client) -> dict:
    return client.get("/api/overview").json()["revenue"]


def test_revenue_uses_price_at_sale_when_price_changes_midday(replica_client):
    """PT-15: CN2 bán 2 gói giá 5000, trụ sở đổi giá, bán thêm 1 gói giá 4000: doanh thu 14000 (không phải 3 × 4000)."""
    replica.apply_event(event(10, 48, qty_delta=-2, unit_price=5000, node_time=TODAY))
    replica.apply_event(event(11, 47, qty_delta=-1, unit_price=4000, node_time=TODAY))
    replica.apply_event(event(4, 37, branch_id=3, qty_delta=-3, unit_price=5000, node_time=TODAY))

    assert revenue(replica_client) == {"2": {"amount": 14000, "sales": 2}, "3": {"amount": 15000, "sales": 1}}


def test_revenue_excludes_yesterday_receipts_and_init(replica_client):
    """PT-15: chỉ SALE trong hôm nay; INIT, nhập hàng, lượt bán hôm qua không tính."""
    replica.apply_event(event(1, 50, move_type="INIT", qty_delta=50, node_time=TODAY))
    replica.apply_event(event(2, 49, qty_delta=-1, unit_price=5000, node_time=YESTERDAY))
    replica.apply_event(event(3, 54, move_type="RECEIPT", qty_delta=5, node_time=TODAY))
    replica.apply_event(event(4, 53, qty_delta=-1, unit_price=6000, node_time=TODAY))

    assert revenue(replica_client) == {"2": {"amount": 6000, "sales": 1}}


def test_duplicate_event_counted_once(replica_client):
    """PT-15, PT-04: sự kiện nhận trùng (at-least-once) chỉ tính một lần."""
    e = event(5, 47, qty_delta=-3, unit_price=5000, node_time=TODAY)
    replica.apply_event(e)
    replica.apply_event(e)

    assert revenue(replica_client) == {"2": {"amount": 15000, "sales": 1}}


def test_handoff_sale_counts_at_handoff_price_rejected_not_counted(replica_client):
    """PT-15, PT-14: chi nhánh áp lượt ghi hộ bằng giá bản sao đã chốt (7000) rồi sự kiện tới bản sao: doanh thu theo
    7000; lượt bị REJECTED không có sự kiện nên không tính."""
    seed_branch()
    set_qty(2, 1)
    results, error = branch.apply_handoffs(branch.collect_handoffs(
        {"A": handoff_pull("A", [(1, "r1", 1, 2, 7000), (2, "r2", 2, 5, 5000)])}))
    assert error is None
    assert [r["status"] for r in results] == ["APPLIED", "REJECTED"]

    with pool.connection() as conn:   # CSDL test chứa cả hai vai: sự kiện trong outbox chi nhánh đi thẳng tới bản sao
        payloads = [r["payload"] for r in conn.execute("SELECT payload FROM outbox ORDER BY event_id").fetchall()]
    for p in payloads:
        replica.apply_event(p)

    assert revenue(replica_client) == {"1": {"amount": 14000, "sales": 1}}


def sales(client, **params) -> dict:
    return client.get("/api/sales", params={"date_from": "2026-03-09", "date_to": "2026-03-11", **params}).json()


def test_sales_chart_by_local_day_filter_and_top_products(replica_client):
    """PT-15, PT-05: biểu đồ Tổng quan cộng theo ngày giờ Việt Nam của node_time (18:00 UTC ngày 9 là ngày 10), đủ mọi
    ngày trong khoảng (ngày không bán là 0), lọc theo chi nhánh, mặt hàng; nhập hàng không tính."""
    replica.apply_event(event(1, 48, qty_delta=-2, unit_price=5000, node_time="2026-03-09T18:00:00+00:00"))
    replica.apply_event(event(2, 47, qty_delta=-1, unit_price=4000, node_time="2026-03-10T03:00:00+00:00"))
    replica.apply_event(event(3, 50, move_type="RECEIPT", qty_delta=3, node_time="2026-03-10T03:00:00+00:00"))
    replica.apply_event(event(1, 9, branch_id=3, product_id=2, qty_delta=-3, unit_price=10000,
                              node_time="2026-03-11T03:00:00+00:00"))

    s = sales(replica_client)
    assert [(d["day"], d["amount"], d["qty"]) for d in s["days"]] == [
        ("2026-03-09", 0, 0), ("2026-03-10", 14000, 3), ("2026-03-11", 30000, 3)]
    assert [(p["product_id"], p["amount"], p["qty"]) for p in s["products"]] == [(2, 30000, 3), (1, 14000, 3)]
    assert all(p["name"] for p in s["products"])
    assert [d["amount"] for d in sales(replica_client, branch_id=2)["days"]] == [0, 14000, 0]
    assert sales(replica_client, product_id=2)["products"] == [s["products"][0]]


def test_sales_chart_rejects_bad_range(replica_client):
    """Khoảng ngày ngược hoặc quá 92 ngày: 422, không quét cả bảng."""
    for f, t in [("2026-03-11", "2026-03-10"), ("2026-01-01", "2026-04-30")]:
        r = replica_client.get("/api/sales", params={"date_from": f, "date_to": t})
        assert r.status_code == 422 and r.json()["detail"]["error"] == "bad_date_range"
