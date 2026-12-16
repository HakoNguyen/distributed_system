"""Yêu cầu thêm hàng ở bản sao (vòng 12, PT-16): bản sao ghép yêu cầu từ topic `transfer` để dashboard xử lý, chỉ đưa
lệnh "báo không đủ hàng" và phiếu gắn yêu cầu lên topic (không ghi CSDL, không quyết bước nào).

Yêu cầu mẫu: CN2 cần 50 gói mã 2. Gọi Redpanda thay bằng hàm `send` giả.
"""
import pytest
from fastapi import HTTPException
from fixtures import count, progress, replica_cell, stock_request_record, stock_request_row, transfer_record, transfer_row

from common.config import TRANSFER_TOPIC
from common.models import TransferRequest
from services import replica

REQ = {"from_branch": 1, "to_branch": 2, "product_id": 2, "qty": 30, "expire_s": 600}


def snap(rid: str = "rq1") -> dict | None:
    return stock_request_row(rid, "stock_request_snapshot")


def ask(offset: int = 0, rid: str = "rq1", **kw) -> str:
    return replica.apply_stock_request(stock_request_record("STOCK_REQUESTED", rid, branch_id=2, **kw), offset)


def answer(tid: str, step: str, offset: int, rid: str = "rq1", **kw) -> str:
    return replica.apply_transfer(transfer_record(step, tid, qty=30, stock_request_id=rid, **kw), offset)


def test_apply_builds_request_forward_only(db):
    """PT-16, PT-04: STOCK_REQUESTED thêm dòng OPEN, tiến độ cùng transaction; nhận trùng không đổi; DECLINED chỉ đi tới
    (bản STOCK_REQUESTED tới muộn không mở lại)."""
    assert ask(3) == "applied"
    assert ask(4) == "stale"
    row = snap()
    assert (row["branch_id"], row["product_id"], row["qty"], row["status"]) == (2, 2, 50, "OPEN")

    assert replica.apply_stock_request(stock_request_record("STOCK_DECLINED", branch_id=2), 5) == "applied"
    assert ask(6) == "stale"
    assert snap()["status"] == "DECLINED"
    assert snap()["finished_at"] is not None
    assert progress() == 7


def test_invalid_stock_request_record_writes_nothing(db):
    """PT-16: bản ghi sai dạng ném ValueError, không ghi gì."""
    with pytest.raises(ValueError):
        replica.apply_stock_request(stock_request_record("STOCK_REQUESTED") | {"qty": 0}, 0)
    assert count("stock_request_snapshot") == 0
    assert progress() is None


def test_consumer_routes_stock_records_on_transfer_topic(db, monkeypatch):
    """PT-16: cùng topic `transfer`, bản ghi có `step` STOCK_* đi vào apply_stock_request, còn lại vào apply_transfer;
    bản ghi không phải object là bản ghi hỏng (ValueError)."""
    from workers import catalog
    monkeypatch.setattr(catalog, "ROLE", "replica")

    assert catalog._apply(TRANSFER_TOPIC, stock_request_record("STOCK_REQUESTED", branch_id=2), 0) == "applied"
    assert catalog._apply(TRANSFER_TOPIC, transfer_record("REQUESTED", stock_request_id="rq1"), 1) == "applied"
    with pytest.raises(ValueError):
        catalog._apply(TRANSFER_TOPIC, ["không phải object"], 2)
    assert snap()["status"] == "OPEN"
    assert transfer_row("t1", "transfer_snapshot")["stock_request_id"] == "rq1"


def test_overview_lists_requests_with_answering_transfers(replica_client):
    """PT-16: overview có `stock_requests` kèm tên hàng, `age_s`, các phiếu đáp ứng (kể cả phiếu bị CN nguồn từ chối)."""
    ask(0)
    answer("t1", "REQUESTED", 1, from_branch=1, to_branch=2)
    answer("t1", "CANCELLED", 2, from_branch=1, to_branch=2, reason="rejected")
    answer("t2", "REQUESTED", 3, from_branch=3, to_branch=2)

    reqs = replica_client.get("/api/overview").json()["stock_requests"]

    assert [(r["stock_request_id"], r["branch_id"], r["name"], r["qty"], r["status"]) for r in reqs] == [
        ("rq1", 2, "Mì gói tôm chua cay", 50, "OPEN")]
    assert 0 <= reqs[0]["age_s"] < 60
    assert sorted((t["transfer_id"], t["from_branch"], t["status"], t["reason"]) for t in reqs[0]["transfers"]) == [
        ("t1", 1, "CANCELLED", "rejected"), ("t2", 3, "REQUESTED", None)]
    assert replica_client.get("/api/stock-request").json()[0]["stock_request_id"] == "rq1"


# ---------------------------------------------------------------------------
# Trụ sở: tạo phiếu theo yêu cầu, báo không đủ hàng
# ---------------------------------------------------------------------------
def test_publish_transfer_for_request_checks_it(db):
    """PT-16: phiếu gắn yêu cầu phải đúng CN đích và mã hàng của yêu cầu bản sao đã thấy (không thì 422
    `stock_request_mismatch`, không gửi); được chuyển ít hơn số yêu cầu; bản ghi mang `stock_request_id`."""
    ask(0)
    replica_cell(1, 2, 100)
    replica_cell(1, 3, 100)
    sent = []

    def send(r):
        sent.append(r)
        return 8

    out = replica.publish_transfer("t1", TransferRequest(**REQ, stock_request_id="rq1"), send)

    assert out["offset"] == 8
    assert (sent[0]["stock_request_id"], sent[0]["qty"]) == ("rq1", 30)
    for bad in ({"to_branch": 3}, {"product_id": 3}, {"stock_request_id": "khong-co"}):
        with pytest.raises(HTTPException) as e:
            replica.publish_transfer("t2", TransferRequest(**(REQ | {"stock_request_id": "rq1"} | bad)), send)
        assert (e.value.status_code, e.value.detail["error"]) == (422, "stock_request_mismatch")
    assert len(sent) == 1
    assert count("transfer_snapshot") == 0


def test_decline_only_when_nothing_in_progress(replica_client, monkeypatch):
    """PT-16: báo không đủ hàng gửi STOCK_DECLINED khi yêu cầu OPEN và không còn phiếu đáp ứng đang chạy; còn phiếu chờ
    xuất thì 409 `IN_PROGRESS`; phiếu đã bị từ chối thì được báo; đã báo rồi thì 409 `DECLINED`; yêu cầu lạ 404."""
    sent = []
    monkeypatch.setattr("workers.catalog.send_transfer", lambda record: sent.append(record) or 12)
    ask(0)
    answer("t1", "REQUESTED", 1, from_branch=1, to_branch=2)

    busy = replica_client.post("/api/stock-request/rq1/decline")
    answer("t1", "CANCELLED", 2, from_branch=1, to_branch=2, reason="rejected")
    ok = replica_client.post("/api/stock-request/rq1/decline")
    replica.apply_stock_request(stock_request_record("STOCK_DECLINED", branch_id=2), 3)
    done = replica_client.post("/api/stock-request/rq1/decline")
    unknown = replica_client.post("/api/stock-request/khong-co/decline")

    assert busy.status_code == 409
    assert busy.json()["detail"] == {"error": "stock_request_not_declinable", "status": "IN_PROGRESS"}
    assert (ok.status_code, ok.json()) == (200, {"node": "T", "stock_request_id": "rq1", "offset": 12})
    assert sent == [stock_request_record("STOCK_DECLINED", "rq1", branch_id=2)]
    assert done.json()["detail"] == {"error": "stock_request_not_declinable", "status": "DECLINED"}
    assert (unknown.status_code, unknown.json()["detail"]["error"]) == (404, "stock_request_not_found")


def test_decline_broker_down_is_503(db):
    """PT-16: broker không xác nhận thì 503 `transfer_unavailable`, không ghi gì."""
    ask(0)

    def down(record):
        raise RuntimeError("broker down")

    with pytest.raises(HTTPException) as e:
        replica.decline_stock_request("rq1", down)
    assert (e.value.status_code, e.value.detail["error"]) == (503, "transfer_unavailable")
    assert snap()["status"] == "OPEN"
