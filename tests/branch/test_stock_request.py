"""Yêu cầu thêm hàng và từ chối phiếu ở chi nhánh (vòng 12, PT-16). BRANCH_ID của test là 1.

POS gửi yêu cầu bằng `POST /api/stock-request` (ghi CSDL của chính chi nhánh, relay đưa lên topic `transfer` bằng
`relay_stock_requests(send)` với `send` giả); trụ sở báo không đủ hàng qua bản ghi `STOCK_DECLINED`
(`apply_stock_request`). CN nguồn từ chối phiếu chưa xuất bằng `POST /api/transfer/{id}/reject`.
"""
import threading

import pytest
from fixtures import (count, movements_of, progress, seed_branch, stock_request_record, stock_request_row, stock_row,
                      transfer_record, transfer_row)

from services import branch

REQ = {"stock_request_id": "rq1", "product_id": 2, "qty": 50}


def requested(transfer_id: str = "t1", offset: int = 0, **kw) -> None:
    assert branch.apply_transfer(transfer_record("REQUESTED", transfer_id, **kw), offset) == "applied"


# ---------------------------------------------------------------------------
# Gửi yêu cầu: ghi tại chỗ, relay đưa lên topic
# ---------------------------------------------------------------------------
def test_create_request_is_local_and_waits_for_relay(branch_client):
    """PT-01, PT-16: gửi yêu cầu chỉ ghi CSDL của chi nhánh (OPEN, chờ relay), không đổi tồn; danh sách có tên hàng."""
    stock = seed_branch()

    r = branch_client.post("/api/stock-request", json=REQ)

    assert r.status_code == 200
    assert r.json() == {"stock_request_id": "rq1", "product_id": 2, "qty": 50, "status": "OPEN"}
    row = stock_request_row("rq1")
    assert (row["status"], row["published_at"]) == ("OPEN", None)
    assert stock_row(2)["qty_on_hand"] == stock[2]
    listed = branch_client.get("/api/stock-request").json()
    assert [(x["stock_request_id"], x["name"], x["status"], x["transfers"]) for x in listed] == [
        ("rq1", "Mì gói tôm chua cay", "OPEN", [])]
    assert 0 <= listed[0]["age_s"] < 60


def test_create_request_twice_keeps_one(branch_client):
    """PT-08: POS gửi lại cùng mã (lỗi mạng giữa chừng) thì trả dòng cũ kèm `replayed`, không tạo yêu cầu thứ hai."""
    seed_branch()
    branch_client.post("/api/stock-request", json=REQ)

    again = branch_client.post("/api/stock-request", json=REQ | {"qty": 70})

    assert again.status_code == 200
    assert again.json() == {"stock_request_id": "rq1", "product_id": 2, "qty": 50, "status": "OPEN", "replayed": True}
    assert count("stock_request") == 1


@pytest.mark.parametrize("bad, code", [
    ({"product_id": 99}, 404),
    ({"qty": 0}, 422),
    ({"qty": 1001}, 422),
    ({"qty": 1.5}, 422),
    ({"stock_request_id": "có dấu cách"}, 422),
])
def test_create_request_validates(branch_client, bad, code):
    """PT-16: mã hàng lạ 404 `product_not_found`; số lượng ngoài 1–1000, số lẻ, mã yêu cầu sai dạng 422. Không ghi gì."""
    seed_branch()

    r = branch_client.post("/api/stock-request", json=REQ | bad)

    assert r.status_code == code
    if code == 404:
        assert r.json()["detail"]["error"] == "product_not_found"
    assert count("stock_request") == 0


def test_relay_sends_request_then_marks_published(branch_client):
    """PT-03: relay gửi STOCK_REQUESTED của yêu cầu chưa gửi rồi mới đánh dấu; gửi lỗi thì không đánh dấu gì."""
    seed_branch()
    branch_client.post("/api/stock-request", json=REQ)

    def fail(records):
        raise RuntimeError("broker down")

    with pytest.raises(RuntimeError):
        branch.relay_stock_requests(fail)
    assert stock_request_row("rq1")["published_at"] is None

    sent = []
    assert branch.relay_stock_requests(sent.extend) == 1
    assert sent == [stock_request_record("STOCK_REQUESTED", "rq1", branch_id=1, product_id=2, qty=50)]
    assert stock_request_row("rq1")["published_at"] is not None
    assert branch.relay_stock_requests(sent.extend) == 0


# ---------------------------------------------------------------------------
# Trụ sở báo không đủ hàng
# ---------------------------------------------------------------------------
def test_declined_record_marks_own_request_forward_only(branch_client):
    """PT-16, PT-04: STOCK_DECLINED của yêu cầu chi nhánh này thì DECLINED, tiến độ tăng cùng transaction; nhận lại hoặc
    nhận bản STOCK_REQUESTED của chính mình không đổi gì."""
    seed_branch()
    branch_client.post("/api/stock-request", json=REQ)
    branch.relay_stock_requests(lambda records: None)

    assert branch.apply_stock_request(stock_request_record("STOCK_REQUESTED"), 4) == "stale"
    assert branch.apply_stock_request(stock_request_record("STOCK_DECLINED"), 5) == "applied"
    assert branch.apply_stock_request(stock_request_record("STOCK_DECLINED"), 6) == "stale"

    assert stock_request_row("rq1")["status"] == "DECLINED"
    assert progress() == 7


def test_requests_of_other_branches_only_advance_progress(db):
    """PT-16: yêu cầu của chi nhánh khác không ghi gì ở chi nhánh này, chỉ tăng tiến độ đọc topic."""
    seed_branch()

    assert branch.apply_stock_request(stock_request_record("STOCK_REQUESTED", branch_id=2), 3) == "ignored"
    assert branch.apply_stock_request(stock_request_record("STOCK_DECLINED", branch_id=2), 4) == "ignored"

    assert count("stock_request") == 0
    assert progress() == 5


@pytest.mark.parametrize("bad", [
    {"step": "STOCK_LOST"},
    {"qty": 0},
    {"branch_id": 0},
    {"stock_request_id": "có dấu cách"},
])
def test_invalid_stock_request_record_writes_nothing(db, bad):
    """PT-16: bản ghi sai dạng ném ValueError (consumer bỏ qua), không ghi gì, không tăng tiến độ."""
    seed_branch()

    with pytest.raises(ValueError):
        branch.apply_stock_request(stock_request_record("STOCK_DECLINED") | bad, 0)
    assert count("stock_request") == 0
    assert progress() is None


def test_list_shows_transfers_answering_request(branch_client):
    """PT-16: phiếu trụ sở tạo theo yêu cầu (mang stock_request_id) hiện dưới yêu cầu đó ở POS chi nhánh yêu cầu."""
    seed_branch()
    branch_client.post("/api/stock-request", json=REQ)
    branch.apply_transfer(transfer_record("REQUESTED", "in1", from_branch=3, to_branch=1, qty=30,
                                          stock_request_id="rq1"), 0)

    listed = branch_client.get("/api/stock-request").json()

    assert listed[0]["transfers"] == [
        {"transfer_id": "in1", "from_branch": 3, "qty": 30, "status": "REQUESTED", "reason": None}]
    assert transfer_row("in1")["stock_request_id"] == "rq1"


# ---------------------------------------------------------------------------
# CN nguồn từ chối phiếu chưa xuất
# ---------------------------------------------------------------------------
def test_reject_before_ship_cancels_without_touching_stock(branch_client):
    """PT-16: CN nguồn từ chối phiếu REQUESTED: CANCELLED `rejected`, chờ relay gửi; tồn, sổ cái không đổi; xuất sau
    đó 409; từ chối lần hai trả kết quả cũ."""
    stock = seed_branch()
    requested("t1", stock_request_id="rq9")
    before = len(movements_of(2))

    r = branch_client.post("/api/transfer/t1/reject")

    assert r.status_code == 200
    assert r.json() == {"transfer_id": "t1", "status": "CANCELLED", "reason": "rejected"}
    row = transfer_row("t1")
    assert (row["status"], row["reason"], row["published_at"]) == ("CANCELLED", "rejected", None)
    assert stock_row(2)["qty_on_hand"] == stock[2]
    assert len(movements_of(2)) == before
    assert branch_client.post("/api/transfer/t1/ship").status_code == 409
    again = branch_client.post("/api/transfer/t1/reject")
    assert again.json() == {"transfer_id": "t1", "status": "CANCELLED", "reason": "rejected", "replayed": True}

    sent = []
    branch.relay_transfers(sent.extend)
    assert [(s["transfer_id"], s["step"], s["reason"], s["stock_request_id"]) for s in sent] == [
        ("t1", "CANCELLED", "rejected", "rq9")]


def test_reject_refused_after_ship_by_destination_or_unknown(branch_client):
    """PT-16: đã xuất (bước then chốt) thì không từ chối được: 409 `transfer_not_rejectable`; CN đích không từ chối được;
    phiếu lạ 404."""
    stock = seed_branch()
    requested("t1")
    branch_client.post("/api/transfer/t1/ship")
    branch.apply_transfer(transfer_record("REQUESTED", "in1", from_branch=2, to_branch=1), 1)

    shipped = branch_client.post("/api/transfer/t1/reject")
    incoming = branch_client.post("/api/transfer/in1/reject")
    unknown = branch_client.post("/api/transfer/khong-co/reject")

    assert shipped.status_code == 409
    assert shipped.json()["detail"] == {"error": "transfer_not_rejectable", "status": "SHIPPED"}
    assert incoming.status_code == 409
    assert incoming.json()["detail"] == {"error": "transfer_not_rejectable", "status": "REQUESTED"}
    assert (unknown.status_code, unknown.json()["detail"]["error"]) == (404, "transfer_not_found")
    assert stock_row(2)["qty_on_hand"] == stock[2] - 5


def test_race_between_ship_and_reject_has_exactly_one_winner(db):
    """PT-16: bấm Xuất và Từ chối cùng lúc trên cùng phiếu: đúng một bên thắng; số TRANSFER_OUT = số phiếu SHIPPED."""
    stock = seed_branch()
    n = 12
    for i in range(n):
        requested(f"r{i}", offset=i, qty=1)
    outcomes = []

    def run(fn, tid: str, gate: threading.Barrier) -> None:
        gate.wait()
        try:
            fn(tid)
            outcomes.append(fn.__name__)
        except Exception as e:  # thua cuộc đua: 409
            outcomes.append(getattr(e, "status_code", e))

    for i in range(n):
        gate = threading.Barrier(2)
        threads = [threading.Thread(target=run, args=(branch.ship_transfer, f"r{i}", gate)),
                   threading.Thread(target=run, args=(branch.reject_transfer, f"r{i}", gate))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    statuses = [transfer_row(f"r{i}")["status"] for i in range(n)]
    shipped = statuses.count("SHIPPED")
    assert shipped + statuses.count("CANCELLED") == n
    assert outcomes.count(409) == n
    assert [m["move_type"] for m in movements_of(2)].count("TRANSFER_OUT") == shipped
    assert stock_row(2)["qty_on_hand"] == stock[2] - shipped
