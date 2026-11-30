"""Giá tại thời điểm bán (vòng 9, PT-15): lượt bán và lượt ghi hộ ghi giá lúc bán vào sổ cái và sự kiện; đổi giá sau
không sửa phiếu đã có; mặt hàng ngừng bán bị chặn bán với mã lỗi rõ ràng, vẫn nhập được."""
from fixtures import (branch_qty, count, handoff_pull, movement_row, movements_of, seed_branch, set_product,
                      unsent_ids)

from services import branch


def apply(pulls: dict) -> list[dict]:
    results, error = branch.apply_handoffs(branch.collect_handoffs(pulls))
    assert error is None
    return results


def test_sale_records_price_at_time_of_sale(branch_client):
    """PT-15, PT-02: giá trong danh mục chi nhánh lúc bán vào sổ cái, payload outbox và phản hồi, cùng một transaction."""
    seed_branch()

    r = branch_client.post("/api/sale", json={"product_id": 1, "qty": 2})

    assert r.status_code == 200
    assert (r.json()["unit_price"], r.json()["amount"]) == (8000, 16000)
    m = movement_row(r.json()["movement_id"])
    assert m["unit_price"] == 8000
    assert m["payload"]["unit_price"] == 8000


def test_price_change_does_not_touch_earlier_sale(branch_client):
    """PT-15: đổi giá sau lượt bán thì lượt cũ giữ giá cũ, lượt mới theo giá mới."""
    seed_branch()
    branch_client.post("/api/sale", json={"product_id": 1, "qty": 1})
    set_product(1, price=9000)
    branch_client.post("/api/sale", json={"product_id": 1, "qty": 1})

    assert [m["unit_price"] for m in movements_of(1) if m["move_type"] == "SALE"] == [8000, 9000]


def test_replayed_sale_returns_original_price(branch_client):
    """PT-15, PT-08: gửi lại cùng request_id sau khi giá đổi thì trả kết quả cũ, đúng giá lúc bán, không trừ lần hai."""
    stock = seed_branch()
    body = {"product_id": 1, "qty": 2, "request_id": "pos-price-1"}
    first = branch_client.post("/api/sale", json=body).json()
    set_product(1, price=9000)

    again = branch_client.post("/api/sale", json=body).json()

    assert again["replayed"] is True
    assert (again["movement_id"], again["unit_price"], again["amount"]) == (first["movement_id"], 8000, 16000)
    assert branch_qty(1) == stock[1] - 2


def test_receipt_and_init_have_no_price(branch_client):
    """PT-15: INIT và nhập hàng không có giá (chỉ SALE có), trong sổ cái lẫn sự kiện."""
    seed_branch()
    r = branch_client.post("/api/receipt", json={"product_id": 1, "qty": 5})

    assert r.status_code == 200
    assert "unit_price" not in r.json() or r.json()["unit_price"] is None
    init, receipt = movements_of(1)
    assert (init["move_type"], init["unit_price"]) == ("INIT", None)
    assert movement_row(receipt["movement_id"])["payload"]["unit_price"] is None


def test_discontinued_product_sale_rejected_with_clear_error(branch_client):
    """PT-15, PT-02: bán mặt hàng ngừng bán trả 409 product_discontinued; tồn, sổ cái, outbox không đổi."""
    stock = seed_branch()
    set_product(1, active=False)
    moves, events = count("stock_movement"), count("outbox")

    r = branch_client.post("/api/sale", json={"product_id": 1, "qty": 1, "request_id": "pos-x"})

    assert r.status_code == 409
    assert r.json()["detail"] == {"error": "product_discontinued"}
    assert (count("stock_movement"), count("outbox"), branch_qty(1)) == (moves, events, stock[1])


def test_discontinued_product_receipt_allowed(branch_client):
    """PT-15: ngừng bán vẫn nhập được (hàng trả lại, kiểm kê); tồn giữ nguyên ý nghĩa."""
    stock = seed_branch()
    set_product(1, active=False)

    r = branch_client.post("/api/receipt", json={"product_id": 1, "qty": 3})

    assert r.status_code == 200
    assert branch_qty(1) == stock[1] + 3


def test_random_sales_skip_discontinued(db):
    """PT-15: nút "Bán 20 đơn ngẫu nhiên" không bán mặt hàng ngừng bán."""
    seed_branch()
    for pid in range(2, 21):
        set_product(pid, active=False)

    branch.random_sales(20)

    assert all(m["move_type"] == "INIT" for pid in range(2, 21) for m in movements_of(pid))
    assert any(m["move_type"] == "SALE" for m in movements_of(1))


def test_handoff_applied_with_handoff_price_not_branch_price(db):
    """PT-15, PT-14: lượt ghi hộ áp lại bằng giá bản sao chốt lúc nhận (7000), không lấy giá hiện tại của chi nhánh."""
    seed_branch()
    before = unsent_ids()

    res = apply({"A": handoff_pull("A", [(1, "r1", 1, 2, 7000)])})

    assert res[0]["status"] == "APPLIED"
    m = movement_row(res[0]["movement_id"])
    assert (m["move_type"], m["unit_price"], m["payload"]["unit_price"]) == ("SALE", 7000, 7000)
    assert unsent_ids() == before + [res[0]["movement_id"]]


def test_handoff_of_since_discontinued_product_still_applies(db):
    """PT-15, PT-14: lượt ghi hộ đã nhận trước khi chi nhánh biết mặt hàng ngừng bán vẫn áp (khách đã cầm hàng ra)."""
    stock = seed_branch()
    set_product(1, active=False)

    res = apply({"A": handoff_pull("A", [(1, "r1", 1, 2, 8000)])})

    assert res[0]["status"] == "APPLIED"
    assert branch_qty(1) == stock[1] - 2
