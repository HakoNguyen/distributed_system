"""Hàm dựng dữ liệu và đọc trạng thái dùng chung cho test."""
import json
import os

import psycopg

from common.db import pool
from services.branch import seed_if_empty


def seed_branch() -> dict[int, int]:
    """Tạo tồn ban đầu như lần chạy đầu tiên của chi nhánh; trả {product_id: qty_on_hand}."""
    seed_if_empty()
    with pool.connection() as conn:
        rows = conn.execute("SELECT product_id, qty_on_hand FROM inventory").fetchall()
    return {r["product_id"]: r["qty_on_hand"] for r in rows}


def event(movement_id: int, qty_after: int, *, branch_id: int = 2, product_id: int = 1,
          move_type: str = "SALE", qty_delta: int = -1, unit_price: int | None = None,
          node_time: str = "2026-11-19T08:00:00+00:00") -> dict:
    """Một sự kiện đúng định dạng relay gửi lên Redpanda (docs/api.md mục 3); vòng 9 thêm unit_price (giá lúc bán)."""
    return {"branch_id": branch_id, "movement_id": movement_id, "product_id": product_id,
            "move_type": move_type, "qty_delta": qty_delta, "qty_after": qty_after,
            "node_time": node_time, "unit_price": unit_price}


def raw_event(drop: str | None = None, **overrides) -> bytes:
    """Giá trị thô của một thông điệp trên Redpanda (bytes JSON như msg.value()); bỏ trường `drop`, ghi đè trường khác."""
    e = event(7, qty_after=40) | overrides
    e.pop(drop, None)
    return json.dumps(e).encode()


def dead_letters() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT kafka_partition, kafka_offset, raw, reason, error FROM dead_letter ORDER BY dead_letter_id"
        ).fetchall()


def cell(branch_id: int, product_id: int, last_movement: int, qty: int) -> dict:
    """Một ô snapshot đúng định dạng GET /api/snapshot của bản sao (docs/api.md mục 2)."""
    return {"branch_id": branch_id, "product_id": product_id, "qty_on_hand": qty,
            "last_movement": last_movement, "node_time": "2026-11-19T08:00:00+00:00"}


def snapshot_rows() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            """SELECT branch_id, product_id, qty_on_hand, last_movement, source
               FROM inventory_snapshot ORDER BY branch_id, product_id"""
        ).fetchall()


def sink_state(ok: bool | None, lost_ago_s: int | None = None, checked_ago_s: int = 0) -> None:
    """Đặt trạng thái đường đọc Redpanda như sink đã ghi, mốc tính lùi từ giờ CSDL."""
    with pool.connection() as conn:
        conn.execute(
            """UPDATE sink_stats SET broker_ok = %s,
                      broker_lost_at = now() - make_interval(secs => %s),
                      broker_checked_at = now() - make_interval(secs => %s)""",
            (ok, lost_ago_s, checked_ago_s),
        )


def node(branch_id: int, branch_url: str | None, seen_ago_s: int = 0) -> None:
    """Một chi nhánh đã gửi heartbeat cách đây seen_ago_s giây."""
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO node_status (branch_id, branch_name, last_seen, node_time, branch_url)
               VALUES (%s, %s, now() - make_interval(secs => %s), now(), %s)""",
            (branch_id, f"CN{branch_id}", seen_ago_s, branch_url),
        )


def one_peer(peer: str) -> dict | None:
    with pool.connection() as conn:
        return conn.execute("SELECT * FROM sync_peer WHERE peer = %s", (peer,)).fetchone()


def count(table: str) -> int:
    with pool.connection() as conn:
        return conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]


def snapshot_cell(branch_id: int, product_id: int) -> dict | None:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT qty_on_hand, last_movement FROM inventory_snapshot"
            " WHERE branch_id = %s AND product_id = %s",
            (branch_id, product_id),
        ).fetchone()


def unsent_ids() -> list[int]:
    """event_id của các dòng outbox chưa gửi, theo thứ tự."""
    with pool.connection() as conn:
        rows = conn.execute("SELECT event_id FROM outbox WHERE sent_at IS NULL ORDER BY event_id").fetchall()
    return [r["event_id"] for r in rows]


def one_row(table: str) -> dict:
    """Dòng duy nhất của bảng một dòng (relay_status, sink_stats)."""
    with pool.connection() as conn:
        return conn.execute(f"SELECT * FROM {table}").fetchone()


def peer_view(peer: str, branch_id: int, state: str, received_ago_s: float = 0) -> None:
    """Góc nhìn của bản sao `peer` về chi nhánh, nhận cách đây received_ago_s giây (giờ CSDL)."""
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO peer_view (peer, branch_id, state, seconds_since_seen, received_at)
               VALUES (%s, %s, %s, 0, now() - make_interval(secs => %s))""",
            (peer, branch_id, state, received_ago_s),
        )


def peer_view_rows() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT peer, branch_id, state, seconds_since_seen FROM peer_view ORDER BY peer, branch_id"
        ).fetchall()


# ---------------------------------------------------------------------------
# Ghi hộ (vòng 6, PT-14)
# ---------------------------------------------------------------------------
def set_qty(product_id: int, qty: int) -> None:
    """Đặt tồn chi nhánh của một mã hàng (sau seed_branch), không qua sổ cái: chỉ để dựng tình huống."""
    with pool.connection() as conn:
        conn.execute("UPDATE inventory SET qty_on_hand = %s WHERE product_id = %s", (qty, product_id))


def branch_qty(product_id: int) -> int:
    with pool.connection() as conn:
        return conn.execute("SELECT qty_on_hand FROM inventory WHERE product_id = %s", (product_id,)).fetchone()["qty_on_hand"]


def handoff_pull(node: str, items: list[tuple], accepting: bool = False) -> dict:
    """Phản hồi GET /api/handoff của bản sao `node` (docs/api.md mục 2); items = (handoff_id, request_id, product_id, qty)
    hoặc thêm unit_price ở cuối (vòng 9: giá bản sao chốt lúc nhận; mặc định 1000)."""
    return {"node": node, "branch_id": 1, "accepting": accepting,
            "counts": {"pending": len(items), "applied": 0, "rejected": 0},
            "pending": [{"handoff_id": h, "request_id": r, "product_id": p, "qty": q,
                         "unit_price": rest[0] if rest else 1000} for h, r, p, q, *rest in items],
            "stock": []}


def rejected_rows() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT request_id, product_id, qty, reason, qty_on_hand FROM handoff_rejected ORDER BY rejected_at, request_id"
        ).fetchall()


def replica_cell(branch_id: int, product_id: int, qty: int, last_movement: int = 1) -> None:
    """Một ô snapshot ở bản sao, như sink đã áp."""
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO inventory_snapshot (branch_id, product_id, qty_on_hand, last_movement)
               VALUES (%s, %s, %s, %s)""",
            (branch_id, product_id, qty, last_movement),
        )


def handoff_rows() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT handoff_id, branch_id, request_id, product_id, qty, status, movement_id, reason FROM handoff ORDER BY handoff_id"
        ).fetchall()


def committed_moves(request_ids: list[str]) -> list[tuple]:
    """(request_id, move_type, qty_delta) trong sổ cái nhìn từ MỘT KẾT NỐI KHÁC: chỉ thấy dữ liệu đã commit."""
    with psycopg.connect(os.environ["DATABASE_URL"]) as other:
        return other.execute(
            """SELECT request_id, move_type, qty_delta FROM stock_movement
               WHERE request_id = ANY(%s) ORDER BY movement_id""",
            (request_ids,),
        ).fetchall()


# ---------------------------------------------------------------------------
# Danh mục và giá (vòng 9, PT-15)
# ---------------------------------------------------------------------------
def catalog_record(product_id: int, **fields) -> dict:
    """Giá trị một thông điệp topic `catalog` (docs/api.md mục 3): trạng thái đầy đủ của mặt hàng."""
    return {"product_id": product_id, "name": f"Mặt hàng {product_id}", "unit": "cái", "price": 10000,
            "reorder_point": 5, "active": True} | fields


def product_row(product_id: int) -> dict | None:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT product_id, name, unit, reorder_point, price, active, version FROM product WHERE product_id = %s",
            (product_id,),
        ).fetchone()


def set_product(product_id: int, *, price: int | None = None, active: bool | None = None) -> None:
    """Sửa thẳng danh mục của CSDL test (không qua topic): chỉ để dựng tình huống."""
    with pool.connection() as conn:
        conn.execute(
            "UPDATE product SET price = coalesce(%s, price), active = coalesce(%s, active) WHERE product_id = %s",
            (price, active, product_id),
        )


def movement_row(movement_id: int) -> dict:
    """Một dòng sổ cái kèm payload outbox của nó."""
    with pool.connection() as conn:
        return conn.execute(
            """SELECT m.movement_id, m.product_id, m.move_type, m.qty_delta, m.unit_price, o.payload
               FROM stock_movement m JOIN outbox o ON o.event_id = m.movement_id WHERE m.movement_id = %s""",
            (movement_id,),
        ).fetchone()


def movements_of(product_id: int) -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT movement_id, move_type, qty_delta, qty_after, unit_price FROM stock_movement"
            " WHERE product_id = %s ORDER BY movement_id",
            (product_id,),
        ).fetchall()


def event_log_row(branch_id: int, movement_id: int) -> dict | None:
    with pool.connection() as conn:
        return conn.execute(
            "SELECT product_id, move_type, qty_delta, unit_price FROM event_log WHERE branch_id = %s AND movement_id = %s",
            (branch_id, movement_id),
        ).fetchone()


# ---------------------------------------------------------------------------
# Điều chuyển (vòng 10, PT-16)
# ---------------------------------------------------------------------------
def transfer_record(step: str, transfer_id: str = "t1", *, from_branch: int = 1, to_branch: int = 2,
                    product_id: int = 2, qty: int = 5, expire_s: int = 600, reason: str | None = None,
                    stock_request_id: str | None = None) -> dict:
    """Giá trị một thông điệp topic `transfer` (docs/api.md mục 3): một bước của phiếu. Test chi nhánh có BRANCH_ID 1:
    mặc định chi nhánh là CN nguồn; to_branch=1 thì là CN đích."""
    return {"transfer_id": transfer_id, "step": step, "from_branch": from_branch, "to_branch": to_branch,
            "product_id": product_id, "qty": qty, "expire_s": expire_s, "reason": reason,
            "stock_request_id": stock_request_id}


def stock_request_record(step: str, stock_request_id: str = "rq1", *, branch_id: int = 1, product_id: int = 2,
                         qty: int = 50) -> dict:
    """Bản ghi yêu cầu thêm hàng trên topic `transfer` (vòng 12, docs/api.md mục 3). Mặc định là yêu cầu của CN1 (chi
    nhánh của test chi nhánh)."""
    return {"stock_request_id": stock_request_id, "step": step, "branch_id": branch_id, "product_id": product_id,
            "qty": qty}


def stock_request_row(stock_request_id: str, table: str = "stock_request") -> dict | None:
    """Dòng yêu cầu ở chi nhánh (`stock_request`) hoặc bản sao (`stock_request_snapshot`)."""
    with pool.connection() as conn:
        return conn.execute(f"SELECT * FROM {table} WHERE stock_request_id = %s", (stock_request_id,)).fetchone()


def transfer_row(transfer_id: str, table: str = "transfer") -> dict | None:
    """Dòng phiếu ở chi nhánh (`transfer`) hoặc bản sao (`transfer_snapshot`)."""
    with pool.connection() as conn:
        return conn.execute(f"SELECT * FROM {table} WHERE transfer_id = %s", (transfer_id,)).fetchone()


def progress(topic: str = "transfer") -> int | None:
    with pool.connection() as conn:
        r = conn.execute("SELECT next_offset FROM topic_progress WHERE topic = %s", (topic,)).fetchone()
    return r["next_offset"] if r else None


def age_transfer(transfer_id: str, seconds: int) -> None:
    """Lùi mốc chi nhánh nhận phiếu (seen_at) về `seconds` giây trước (giờ CSDL): dựng tình huống quá hạn, không sleep."""
    with pool.connection() as conn:
        conn.execute("UPDATE transfer SET seen_at = now() - make_interval(secs => %s) WHERE transfer_id = %s",
                     (seconds, transfer_id))


def stock_row(product_id: int) -> dict:
    """Tồn chi nhánh kèm hai bộ đếm điều chuyển."""
    with pool.connection() as conn:
        return conn.execute(
            "SELECT qty_on_hand, transfer_out_total, transfer_in_total FROM inventory WHERE product_id = %s",
            (product_id,),
        ).fetchone()


def transfer_event(movement_id: int, qty_after: int, out_total: int = 0, in_total: int = 0, *, branch_id: int = 2,
                   product_id: int = 2, move_type: str = "SALE", qty_delta: int = -1) -> dict:
    """Sự kiện kèm bộ đếm điều chuyển của dòng tồn (vòng 10)."""
    return event(movement_id, qty_after, branch_id=branch_id, product_id=product_id, move_type=move_type,
                 qty_delta=qty_delta) | {"transfer_out_total": out_total, "transfer_in_total": in_total}


def chain_total(product_id: int, inventory: list[dict]) -> tuple[int, int]:
    """(total, in_transit) của một mã trong kết quả query_inventory."""
    p = next(p for p in inventory if p["product_id"] == product_id)
    return p["total"], p["in_transit"]
