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
