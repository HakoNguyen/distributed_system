"""
Nghiệp vụ của MỘT chi nhánh: tồn kho, sổ cái, outbox.

Nguyên tắc quan trọng nhất: chỉ nói chuyện với CSDL của chính chi nhánh mình
(chạy trên cùng máy). Vì vậy khi mất mạng tới trung tâm, quầy vẫn bán hàng
bình thường. Việc báo lên trung tâm là việc của relay (workers/relay.py),
chạy riêng và không làm chậm việc bán.
"""
import random
import time
from collections.abc import Callable
from datetime import datetime, timezone

from fastapi import HTTPException
from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb

from common.config import BRANCH_ID, RECOVERY_STALE_S, RECOVERY_TIMEOUT_S, TRANSFER_TOPIC
from common.db import pool
from common.models import CatalogRecord, HandoffItem, StockRequestCreate, StockRequestRecord, TransferRecord

# Trạng thái phục hồi của chi nhánh (vòng 6, PT-14), trong bộ nhớ branch_api. Khởi động luôn ở RECOVERING: chưa nhận
# bán cho tới khi luồng phục hồi (workers/recovery.py) đã kéo và áp xong ghi hộ ở mọi bản sao (docs/spec.md mục 4).
# started, checked_at: time.monotonic() (đo thời gian chờ trong tiến trình, không so thứ tự sự kiện).
recovery: dict = {
    "state": "RECOVERING", "since": datetime.now(timezone.utc), "started": time.monotonic(), "checked_at": None,
    "last_run_at": None, "last_error": None, "incomplete": False, "unreachable": [],
    "pending": 0, "applied": 0, "rejected": 0,
}


# ---------------------------------------------------------------------------
# 1. Khởi tạo dữ liệu lần đầu
# ---------------------------------------------------------------------------
def seed_if_empty() -> None:
    """Lần chạy đầu tiên: tạo tồn kho ban đầu cho chi nhánh này.

    Mỗi dòng tồn ban đầu cũng được ghi thành một biến động loại INIT và
    đưa vào outbox. Nhờ vậy trung tâm nhận được số tồn ban đầu qua đúng
    con đường sự kiện như mọi lần bán sau này, không cần cơ chế riêng.
    """
    with pool.connection() as conn, conn.transaction():
        if conn.execute("SELECT 1 FROM inventory LIMIT 1").fetchone():
            return
        products = conn.execute("SELECT product_id FROM product ORDER BY product_id").fetchall()
        for p in products:
            pid = p["product_id"]
            # Số tồn giả lập, khác nhau giữa các chi nhánh nhưng cố định giữa các lần chạy
            qty = 40 + (pid * 37 * BRANCH_ID) % 120
            conn.execute(
                "INSERT INTO inventory (product_id, branch_id, qty_on_hand) VALUES (%s, %s, %s)",
                (pid, BRANCH_ID, qty),
            )
            record_movement(conn, pid, "INIT", qty, qty, None)
    print(f"[api cn{BRANCH_ID}] Đã tạo tồn kho ban đầu cho {len(products)} mã hàng")


def record_movement(conn, product_id, move_type, qty_delta, qty_after, request_id, unit_price=None):
    """Ghi một dòng vào sổ cái stock_movement VÀ một dòng vào outbox.

    Hàm này luôn được gọi BÊN TRONG transaction của nghiệp vụ. Hoặc cả ba
    việc (sửa tồn, ghi sổ cái, ghi outbox) cùng thành công, hoặc không việc
    nào xảy ra. Đây là toàn bộ ý tưởng của outbox pattern.
    unit_price: giá lúc bán (vòng 9, PT-15), chỉ SALE có; đi theo sự kiện để trung tâm tính doanh thu.
    Mọi sự kiện mang bộ đếm điều chuyển của dòng tồn (vòng 10, PT-16), đọc trong cùng transaction: ô ở bản sao bị ghi
    đè vẫn giữ đúng "đang đi đường".
    """
    totals = conn.execute(
        "SELECT transfer_out_total, transfer_in_total FROM inventory WHERE product_id = %s", (product_id,)
    ).fetchone() or {"transfer_out_total": 0, "transfer_in_total": 0}
    m = conn.execute(
        """INSERT INTO stock_movement (product_id, move_type, qty_delta, qty_after, request_id, unit_price)
           VALUES (%s, %s, %s, %s, %s, %s)
           RETURNING movement_id, created_at""",
        (product_id, move_type, qty_delta, qty_after, request_id, unit_price),
    ).fetchone()

    event = {
        "branch_id": BRANCH_ID,
        "movement_id": m["movement_id"],
        "product_id": product_id,
        "move_type": move_type,
        "qty_delta": qty_delta,
        "qty_after": qty_after,
        "node_time": m["created_at"].isoformat(),  # giờ theo đồng hồ chi nhánh
        "unit_price": unit_price,
        **totals,
    }
    conn.execute(
        "INSERT INTO outbox (event_id, payload) VALUES (%s, %s)",
        (m["movement_id"], Jsonb(event)),
    )
    return m["movement_id"]


# ---------------------------------------------------------------------------
# 2. Bán và nhập hàng
# ---------------------------------------------------------------------------
def change_stock(product_id: int, delta: int, move_type: str,
                 expected_version: int | None, request_id: str | None, unit_price: int | None = None) -> dict:
    """unit_price: chỉ ghi hộ áp lại truyền vào (giá bản sao đã chốt, vòng 9); bán tại quầy để None thì lấy giá trong
    danh mục của chính chi nhánh, trong cùng transaction (PT-01, PT-15)."""
    try:
        return _change_stock(product_id, delta, move_type, expected_version, request_id, unit_price)
    except UniqueViolation:
        # Hai yêu cầu cùng request_id tới gần như cùng lúc: yêu cầu sau
        # đụng ràng buộc UNIQUE. Trả kết quả của yêu cầu trước.
        with pool.connection() as conn:
            return _replayed_result(conn, request_id)


def _replayed_result(conn, request_id):
    m = conn.execute(
        "SELECT movement_id, product_id, qty_delta, qty_after, unit_price FROM stock_movement WHERE request_id = %s",
        (request_id,),
    ).fetchone()
    return {"movement_id": m["movement_id"], "product_id": m["product_id"],
            "qty_on_hand": m["qty_after"], **_priced(m["unit_price"], -m["qty_delta"]), "replayed": True}


def _priced(unit_price: int | None, qty: int) -> dict:
    """Phần giá của phản hồi bán: giá lúc bán và thành tiền (số nguyên, đồng). Nhập hàng không có giá."""
    return {} if unit_price is None else {"unit_price": unit_price, "amount": unit_price * qty}


def _change_stock(product_id, delta, move_type, expected_version, request_id, unit_price=None):
    with pool.connection() as conn, conn.transaction():
        # (a) Yêu cầu này đã xử lý rồi? Thì trả lại kết quả cũ.
        if request_id and conn.execute(
            "SELECT 1 FROM stock_movement WHERE request_id = %s", (request_id,)
        ).fetchone():
            return _replayed_result(conn, request_id)

        # (a2) Bán tại quầy: giá và trạng thái bán lấy từ danh mục của CHÍNH chi nhánh (vòng 9, PT-15); không có mã thì
        #      để (c) trả 404 như cũ. Ghi hộ áp lại đã có giá do bản sao chốt và không kiểm ngừng bán (khách đã cầm hàng).
        if move_type == "SALE" and unit_price is None:
            prod = conn.execute("SELECT price, active FROM product WHERE product_id = %s", (product_id,)).fetchone()
            if prod and not prod["active"]:
                raise HTTPException(409, {"error": "product_discontinued"})
            unit_price = prod["price"] if prod else 0
        if move_type != "SALE":
            unit_price = None

        # (b) Sửa tồn bằng MỘT câu UPDATE có điều kiện.
        #     Postgres khoá dòng trong lúc sửa, nên hai quầy cùng bán một mã
        #     hàng sẽ xếp hàng lần lượt, không bao giờ bán lố tồn.
        sql = """UPDATE inventory
                 SET qty_on_hand = qty_on_hand + %(delta)s,
                     version = version + 1,
                     updated_at = now()
                 WHERE product_id = %(pid)s
                   AND qty_on_hand + %(delta)s >= 0"""
        if expected_version is not None:
            sql += " AND version = %(ver)s"
        row = conn.execute(
            sql + " RETURNING qty_on_hand, version",
            {"delta": delta, "pid": product_id, "ver": expected_version},
        ).fetchone()

        # (c) Không dòng nào được sửa: tìm lý do để trả mã lỗi đúng.
        if row is None:
            cur = conn.execute(
                "SELECT qty_on_hand, version FROM inventory WHERE product_id = %s", (product_id,)
            ).fetchone()
            if cur is None:
                raise HTTPException(404, {"error": "product_not_found"})
            if expected_version is not None and cur["version"] != expected_version:
                raise HTTPException(409, {"error": "version_conflict",
                                          "current_version": cur["version"]})
            raise HTTPException(422, {"error": "insufficient_stock",
                                      "qty_on_hand": cur["qty_on_hand"]})

        # (d) Ghi sổ cái + outbox trong CÙNG transaction.
        movement_id = record_movement(conn, product_id, move_type, delta,
                                      row["qty_on_hand"], request_id, unit_price)

    return {"movement_id": movement_id, "product_id": product_id,
            "qty_on_hand": row["qty_on_hand"], "version": row["version"], **_priced(unit_price, -delta)}


def random_sales(count: int) -> dict:
    """Bán nhanh `count` đơn ngẫu nhiên, mỗi đơn 1–3 đơn vị. Dùng khi demo."""
    with pool.connection() as conn:
        pids = [r["product_id"] for r in conn.execute(
            "SELECT product_id FROM inventory JOIN product USING (product_id) WHERE active").fetchall()]
    done, skipped = 0, 0
    for _ in range(count):
        try:
            change_stock(random.choice(pids), -random.randint(1, 3), "SALE", None, None)
            done += 1
        except HTTPException:  # hết hàng mã đó thì bỏ qua
            skipped += 1
    return {"sold": done, "skipped_out_of_stock": skipped}


# ---------------------------------------------------------------------------
# 3. Truy vấn
# ---------------------------------------------------------------------------
def list_inventory() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute(
            """SELECT i.product_id, p.name, p.unit, p.reorder_point, p.price, p.active,
                      i.qty_on_hand, i.version, i.updated_at
               FROM inventory i JOIN product p USING (product_id)
               ORDER BY i.product_id"""
        ).fetchall()


def snapshot() -> dict:
    """Tồn kèm biến động mới nhất từng mã, cho bản sao đối soát khi mất broker. Chỉ đọc (PT-07).

    MỘT câu lệnh nên tồn và movement_id đọc cùng một thời điểm; PT-02 bảo đảm hai giá trị luôn đổi cùng nhau.
    """
    with pool.connection() as conn:
        cells = conn.execute(
            """SELECT i.product_id, i.qty_on_hand,
                      m.movement_id AS last_movement, m.created_at AS node_time,
                      i.transfer_out_total, i.transfer_in_total
               FROM inventory i
               JOIN LATERAL (SELECT movement_id, created_at FROM stock_movement s
                             WHERE s.product_id = i.product_id
                             ORDER BY movement_id DESC LIMIT 1) m ON true
               ORDER BY i.product_id"""
        ).fetchall()
    return {"branch_id": BRANCH_ID, "cells": cells}


def movement(movement_id: int) -> dict:
    """Một dòng sổ cái kèm lúc relay gửi xong (outbox.sent_at), cho dashboard truy vết. Chỉ đọc (PT-07)."""
    with pool.connection() as conn:
        row = conn.execute(
            """SELECT m.movement_id, m.product_id, m.move_type, m.qty_delta, m.qty_after,
                      m.created_at AS node_time, o.sent_at
               FROM stock_movement m LEFT JOIN outbox o ON o.event_id = m.movement_id
               WHERE m.movement_id = %s""",
            (movement_id,),
        ).fetchone()
    if row is None:
        raise HTTPException(404, {"error": "movement_not_found"})
    return {"branch_id": BRANCH_ID, **row}


def list_movements() -> list[dict]:
    """100 dòng sổ cái mới nhất (bỏ INIT) cho màn Lịch sử của POS; dòng chuyển hàng kèm chi nhánh bên kia. Chỉ đọc."""
    with pool.connection() as conn:
        return conn.execute(
            """SELECT m.movement_id, m.product_id, coalesce(p.name, 'Mã ' || m.product_id) AS name, m.move_type,
                      m.qty_delta, m.qty_after, m.unit_price, m.created_at AS node_time, o.sent_at,
                      CASE m.move_type WHEN 'TRANSFER_OUT' THEN t.to_branch WHEN 'TRANSFER_IN' THEN t.from_branch END
                        AS partner_branch
               FROM stock_movement m LEFT JOIN product p USING (product_id)
               LEFT JOIN outbox o ON o.event_id = m.movement_id
               LEFT JOIN transfer t ON t.movement_id = m.movement_id
               WHERE m.move_type <> 'INIT'
               ORDER BY m.movement_id DESC LIMIT 100"""
        ).fetchall()


def outbox_backlog() -> dict:
    """Số sự kiện chưa gửi và tuổi của sự kiện cũ nhất (giây)."""
    with pool.connection() as conn:
        return conn.execute(
            """SELECT count(*) AS n,
                      extract(epoch FROM now() - min(created_at)) AS oldest_s
               FROM outbox WHERE sent_at IS NULL"""
        ).fetchone()


# ---------------------------------------------------------------------------
# 4. Relay (workers/relay.py gọi): gửi outbox và ghi trạng thái gửi
# ---------------------------------------------------------------------------
def relay_batch(send: Callable[[list[dict]], None], limit: int = 200) -> int:
    """Gửi một lô outbox chưa gửi bằng `send`, rồi mới đánh dấu sent_at (PT-03). Trả số sự kiện đã gửi.

    `send` nhận các payload theo thứ tự event_id và ném lỗi nếu Redpanda chưa xác nhận đủ cả lô.
    Lời gọi mạng nằm NGOÀI transaction: đọc lô, gửi, rồi mới mở transaction mới để đánh dấu đúng
    các event_id của lô. Lỗi giữa chừng -> không đánh dấu gì, lần sau gửi lại (at-least-once).
    Mỗi chi nhánh chỉ có một relay nên không cần khoá dòng.
    """
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT event_id, payload FROM outbox WHERE sent_at IS NULL ORDER BY event_id LIMIT %s",
            (limit,),
        ).fetchall()
    if not rows:
        return 0
    send([r["payload"] for r in rows])
    with pool.connection() as conn:
        conn.execute("UPDATE outbox SET sent_at = now() WHERE event_id = ANY(%s)",
                     ([r["event_id"] for r in rows],))
    return len(rows)


def record_relay_result(error: str | None) -> None:
    """Ghi kết quả một lần gửi: None = Redpanda đã xác nhận cả lô; chuỗi = lỗi.
    failing_since giữ mốc lỗi ĐẦU TIÊN của đợt lỗi, để POS hiện "lỗi từ HH:MM:SS"."""
    with pool.connection() as conn:
        if error is None:
            conn.execute("UPDATE relay_status SET last_ok_at = now(), failing_since = NULL")
        else:
            conn.execute(
                "UPDATE relay_status SET last_error = %s, failing_since = coalesce(failing_since, now())",
                (error,),
            )


def relay_status() -> dict:
    with pool.connection() as conn:
        return conn.execute("SELECT last_ok_at, failing_since, last_error FROM relay_status").fetchone()


# ---------------------------------------------------------------------------
# 5. Ghi hộ (vòng 6, PT-14): tự kéo ghi hộ từ các bản sao, áp theo thứ tự, rồi mới nhận bán mới.
#    workers/recovery.py gọi mạng; ở đây nhận hàm `pull`, `ack` như relay_batch nhận `send`.
# ---------------------------------------------------------------------------
def require_online() -> None:
    """Router gọi trước mọi lệnh ghi (bán, nhập). RECOVERING, hoặc luồng phục hồi chưa chạy trong RECOVERY_STALE_S giây
    (vừa docker unpause, chưa kịp hỏi bản sao có ghi hộ không) thì 503: chưa ghi gì, quầy thử lại sau."""
    stale = recovery["checked_at"] is None or time.monotonic() - recovery["checked_at"] > RECOVERY_STALE_S
    if recovery["state"] != "ONLINE" or stale:
        raise HTTPException(503, {"error": "branch_recovering", "stale": stale})


def next_recovery_state(state: str, incomplete: bool, pulls: dict[str, dict | None],
                        elapsed_s: float) -> tuple[str, bool]:
    """Trạng thái kế tiếp từ kết quả kéo của mọi bản sao (None = không gọi được). Hàm thuần (docs/spec.md mục 4).

    - Bản sao gọi được còn lượt PENDING: RECOVERING (áp trước khi bán tiếp), dù đang ở trạng thái nào.
    - Đang ONLINE: `accepting` một mình (vừa heal, vừa unpause: đa số còn kết luận OFFLINE vài giây) không kéo về
      RECOVERING; bản sao không gọi được cũng không (K3: quầy bị cô lập vẫn bán tại chỗ). Hết cảnh báo khi mọi bản sao
      trả lời. Lượt ghi hộ tới sau lần kéo này được áp ở lần kéo kế tiếp, theo cùng luật.
    - Đang RECOVERING (vừa khởi động, K15): còn bản sao nhận ghi hộ thì chờ; mọi bản sao trả lời và sạch thì ONLINE;
      còn bản sao không gọi được thì chờ, quá RECOVERY_TIMEOUT_S giây thì ONLINE kèm incomplete (ngoại lệ của PT-14).
    """
    reached = [p for p in pulls.values() if p is not None]
    if any(p["pending"] for p in reached):
        return "RECOVERING", incomplete
    if state == "ONLINE":
        return "ONLINE", incomplete and len(reached) < len(pulls)
    if any(p["accepting"] for p in reached):
        return "RECOVERING", incomplete
    if len(reached) == len(pulls):
        return "ONLINE", False
    if elapsed_s >= RECOVERY_TIMEOUT_S:
        return "ONLINE", True
    return "RECOVERING", incomplete


def collect_handoffs(pulls: dict[str, dict | None]) -> list[dict]:
    """Gộp lượt PENDING của mọi bản sao theo thứ tự áp: thứ tự bản sao trong `pulls` (= REPLICA_URLS), rồi handoff_id.
    Không dùng đồng hồ (PT-05). Cùng request_id ở hai bản sao (POS chuyển bản sao giữa chừng) là MỘT lượt; `holders`
    nhớ mọi (bản sao, handoff_id) đang giữ nó để báo đủ."""
    items: dict[str, dict] = {}
    for name, p in pulls.items():
        for h in sorted(p["pending"] if p else [], key=lambda h: h["handoff_id"]):
            item = items.setdefault(h["request_id"], {"request_id": h["request_id"], "product_id": h["product_id"],
                                                      "qty": h["qty"], "unit_price": h["unit_price"], "holders": []})
            item["holders"].append((name, h["handoff_id"]))
    return list(items.values())


def _apply_one(item: dict) -> dict:
    with pool.connection() as conn:
        old = conn.execute("SELECT reason FROM handoff_rejected WHERE request_id = %s", (item["request_id"],)).fetchone()
    if old:  # đã từ chối ở lần trước (ack bị mất): giữ nguyên quyết định
        return {"status": "REJECTED", "movement_id": None, "reason": old["reason"], "new": False}
    try:
        # Đúng đường bán hàng: một transaction (PT-02); request_id đã có thì trả kết quả cũ, không trừ lần hai (PT-08)
        r = change_stock(item["product_id"], -item["qty"], "SALE", None, item["request_id"], item["unit_price"])
        return {"status": "APPLIED", "movement_id": r["movement_id"], "reason": None, "new": not r.get("replayed")}
    except HTTPException as e:  # 422 insufficient_stock, 404 product_not_found: tồn, sổ cái không đổi
        reason = e.detail["error"]
        with pool.connection() as conn:
            n = conn.execute(
                """INSERT INTO handoff_rejected (request_id, product_id, qty, reason, qty_on_hand)
                   VALUES (%s, %s, %s, %s, %s) ON CONFLICT (request_id) DO NOTHING""",
                (item["request_id"], item["product_id"], item["qty"], reason, e.detail.get("qty_on_hand")),
            ).rowcount
        return {"status": "REJECTED", "movement_id": None, "reason": reason, "new": n == 1}


def apply_handoffs(items: list[dict]) -> tuple[list[dict], str | None]:
    """Áp từng lượt theo đúng thứ tự; mỗi lượt tự commit. Lỗi bất ngờ (mất CSDL) thì dừng, không áp các lượt sau (giữ
    thứ tự); trả (kết quả các lượt đã xong, lỗi hoặc None)."""
    results = []
    for item in items:
        try:
            results.append({**item, **_apply_one(item)})
        except Exception as e:
            return results, f"{type(e).__name__}: {e}"[:200]
    return results, None


def _valid_pull(payload: dict) -> dict:
    """Dữ liệu nhận từ bản sao: kiểm trước khi áp. Sai thì ném lỗi (coi như không gọi được bản sao đó)."""
    if payload.get("branch_id") != BRANCH_ID or not isinstance(payload.get("accepting"), bool):
        raise ValueError("phản hồi ghi hộ sai chi nhánh hoặc thiếu accepting")
    return {"accepting": payload["accepting"],
            "pending": [HandoffItem.model_validate(h).model_dump() for h in payload["pending"]]}


def recovery_once(pull: Callable[[str], dict], ack: Callable[[str, dict], None], replicas: list[str]) -> None:
    """Một vòng phục hồi: kéo mọi bản sao, áp, báo kết quả (chỉ sau khi đã commit), đổi trạng thái.
    Bắt MỌI lỗi và ghi vào last_error: một lần lỗi không làm luồng dừng, nên chốt RECOVERY_STALE_S không chặn quầy."""
    errors = []
    try:
        pulls: dict[str, dict | None] = {}
        for name in replicas:
            try:
                pulls[name] = _valid_pull(pull(name))
            except Exception:
                pulls[name] = None  # không gọi được hoặc dữ liệu hỏng
        items = collect_handoffs(pulls)
        results, error = apply_handoffs(items)
        if error:
            errors.append(error)
        # Các lượt trong `results` đã commit: giờ mới báo mọi bản sao đang giữ chúng (PT-07: bản sao tự sửa bảng mình)
        by_replica: dict[str, list[dict]] = {}
        for r in results:
            for name, handoff_id in r["holders"]:
                by_replica.setdefault(name, []).append({"handoff_id": handoff_id, "status": r["status"],
                                                        "movement_id": r["movement_id"], "reason": r["reason"]})
        for name, res in by_replica.items():
            try:
                ack(name, {"branch_id": BRANCH_ID, "results": res})
            except Exception as e:  # ack mất thì lần sau lượt đó còn PENDING, áp lại không trừ thêm, báo lại
                errors.append(f"ack {name}: {type(e).__name__}: {e}")
        recovery["applied"] += sum(r["status"] == "APPLIED" and r["new"] for r in results)
        recovery["rejected"] += sum(r["status"] == "REJECTED" and r["new"] for r in results)
        state, incomplete = next_recovery_state(recovery["state"], recovery["incomplete"], pulls,
                                                time.monotonic() - recovery["started"])
        if state != recovery["state"]:
            recovery.update(state=state, since=datetime.now(timezone.utc), started=time.monotonic())
        recovery.update(incomplete=incomplete, pending=len(items),
                        unreachable=[name for name, p in pulls.items() if p is None])
    except Exception as e:
        errors.append(f"{type(e).__name__}: {e}")
    recovery.update(last_error="; ".join(errors)[:300] or None, last_run_at=datetime.now(timezone.utc),
                    checked_at=time.monotonic())


def summarize_db(row: dict) -> dict:
    """Trạng thái CSDL đang nối (vòng 7, PT-12) từ dòng `db_status` đọc được. Hàm thuần.
    Chỉ standby `streaming` mới tính là có standby: `catchup` (vừa rejoin) chưa nhận kịp WAL."""
    return {
        "role": "standby" if row["in_recovery"] else "primary",
        "sync_mode": "sync" if row["standby_names"].strip() else "async",
        "standby": {"connected": row["state"] == "streaming", "state": row["state"], "lag_bytes": row["lag_bytes"]},
        "timeline": row["timeline"],
    }


def db_status() -> dict:
    """Vai trò, chế độ đồng bộ, standby của CSDL đang nối (GET /api/status, trường `db`). Một câu SELECT, chỉ đọc.
    Nhiều standby thì lấy cái đang streaming; pg_current_wal_lsn() chỉ gọi được trên primary."""
    with pool.connection() as conn:
        row = conn.execute(
            """SELECT pg_is_in_recovery() AS in_recovery,
                      current_setting('synchronous_standby_names') AS standby_names,
                      (SELECT timeline_id FROM pg_control_checkpoint()) AS timeline,
                      r.state,
                      CASE WHEN r.state IS NOT NULL AND NOT pg_is_in_recovery()
                           THEN pg_wal_lsn_diff(pg_current_wal_lsn(), r.replay_lsn)::bigint END AS lag_bytes
               FROM (SELECT 1) one
               LEFT JOIN LATERAL (SELECT state, replay_lsn FROM pg_stat_replication
                                  ORDER BY (state = 'streaming') DESC LIMIT 1) r ON true"""
        ).fetchone()
    return summarize_db(row)


def recovery_status() -> dict:
    """Trạng thái phục hồi cho POS, dashboard (GET /api/status): cả các lượt ghi hộ đã từ chối, để không mất lặng lẽ."""
    with pool.connection() as conn:
        rejected = conn.execute(
            """SELECT request_id, product_id, qty, reason, qty_on_hand, rejected_at
               FROM handoff_rejected ORDER BY rejected_at DESC, request_id LIMIT 20"""
        ).fetchall()
    keys = ("state", "since", "pending", "applied", "rejected", "incomplete", "unreachable", "last_run_at", "last_error")
    return {**{k: recovery[k] for k in keys}, "rejected_items": rejected}


# ---------------------------------------------------------------------------
# 6. Danh mục (vòng 9, PT-15): workers/catalog.py đọc topic `catalog` rồi gọi apply_catalog với version = offset + 1.
# ---------------------------------------------------------------------------
def apply_catalog(record: dict, version: int) -> str:
    """Áp một bản ghi danh mục, MỘT transaction. Chỉ ghi đè khi phiên bản lớn hơn (áp lại, lệch thứ tự không đổi gì).
    Mặt hàng mới có dòng tồn 0 và biến động INIT qua outbox (PT-02), để trung tâm có ô (chi nhánh, mã mới).
    Bản ghi sai dạng: ném ValidationError (là ValueError), không ghi gì. Trả 'applied' hoặc 'stale'."""
    rec = CatalogRecord.model_validate(record)
    with pool.connection() as conn, conn.transaction():
        n = conn.execute(
            """INSERT INTO product (product_id, name, unit, reorder_point, price, active, version)
               VALUES (%(product_id)s, %(name)s, %(unit)s, %(reorder_point)s, %(price)s, %(active)s, %(v)s)
               ON CONFLICT (product_id) DO UPDATE
               SET name = EXCLUDED.name, unit = EXCLUDED.unit, reorder_point = EXCLUDED.reorder_point,
                   price = EXCLUDED.price, active = EXCLUDED.active, version = EXCLUDED.version
               WHERE product.version < EXCLUDED.version""",
            {**rec.model_dump(), "v": version},
        ).rowcount
        if n and conn.execute(
            "INSERT INTO inventory (product_id, branch_id, qty_on_hand) VALUES (%s, %s, 0) ON CONFLICT DO NOTHING",
            (rec.product_id, BRANCH_ID),
        ).rowcount:
            record_movement(conn, rec.product_id, "INIT", 0, 0, None)
    return "applied" if n else "stale"


def catalog_version() -> int:
    """Phiên bản danh mục chi nhánh đang dùng = max(product.version), 0 = danh mục nền. Cũng là offset bắt đầu đọc topic
    (tiến độ nằm trong CSDL, không dùng offset của consumer group): mất dữ liệu thì về 0, tự đọc lại từ đầu."""
    with pool.connection() as conn:
        return conn.execute("SELECT coalesce(max(version), 0) AS v FROM product").fetchone()["v"]


# ---------------------------------------------------------------------------
# 7. Điều chuyển (vòng 10, PT-16, Saga biên đạo). Chi nhánh này là CN nguồn (quyết xuất hoặc huỷ) hoặc CN đích (quyết
#    nhận). catalog_loop đưa bản ghi topic `transfer` vào apply_transfer; POS gọi ship/receive; relay gửi bước của mình
#    bằng relay_transfers(send). Mọi hàm ở đây chỉ chạm CSDL của chính chi nhánh (PT-01).
# ---------------------------------------------------------------------------
# Chỉ đi tới: REQUESTED -> SHIPPED | CANCELLED | RECEIVED; SHIPPED -> RECEIVED
_FORWARD = """(transfer.status = 'REQUESTED' AND EXCLUDED.status <> 'REQUESTED')
              OR (transfer.status = 'SHIPPED' AND EXCLUDED.status = 'RECEIVED')"""

# Bước chi nhánh tự làm: (từ trạng thái, cột "là mình", dấu của tồn, bộ đếm, loại biến động, hậu tố request_id, mã lỗi)
_STEPS = {
    "SHIPPED": ("REQUESTED", "from_branch", -1, "transfer_out_total", "TRANSFER_OUT", "OUT", "transfer_not_shippable"),
    "RECEIVED": ("SHIPPED", "to_branch", 1, "transfer_in_total", "TRANSFER_IN", "IN", "transfer_not_receivable"),
}

# Huỷ trước khi xuất: MỘT câu UPDATE có điều kiện trạng thái, cùng điều kiện với xuất, nên chạy đua chỉ một bên thắng.
# published_at = NULL: bước CANCELLED chờ relay gửi.
_CANCEL = """UPDATE transfer SET status = 'CANCELLED', reason = %s, published_at = NULL, updated_at = now()
             WHERE status = 'REQUESTED' AND from_branch = %s AND """


def _progress(conn, offset: int) -> None:
    """Tiến độ đọc topic `transfer`, cùng transaction với lần áp; đọc lại từ offset cũ không làm lùi."""
    conn.execute(
        """INSERT INTO topic_progress (topic, next_offset) VALUES (%s, %s)
           ON CONFLICT (topic) DO UPDATE SET next_offset = greatest(topic_progress.next_offset, EXCLUDED.next_offset)""",
        (TRANSFER_TOPIC, offset + 1),
    )


def transfer_offset() -> int:
    """Offset bắt đầu đọc topic `transfer` (tiến độ nằm trong CSDL, không dùng offset của consumer group)."""
    with pool.connection() as conn:
        r = conn.execute("SELECT next_offset FROM topic_progress WHERE topic = %s", (TRANSFER_TOPIC,)).fetchone()
    return r["next_offset"] if r else 0


def apply_transfer(record: dict, offset: int) -> str:
    """Áp một bản ghi topic `transfer`, MỘT transaction kèm tiến độ. Bản ghi sai dạng: ValidationError (ValueError),
    không ghi gì. Trả 'applied', 'stale' (không đổi gì) hoặc 'ignored' (phiếu không liên quan chi nhánh này)."""
    rec = TransferRecord.model_validate(record)
    with pool.connection() as conn, conn.transaction():
        _progress(conn, offset)
        if BRANCH_ID not in (rec.from_branch, rec.to_branch):
            return "ignored"
        if rec.step == "CANCEL_REQUESTED":
            # Chỉ CN nguồn quyết; đã xuất thì 0 dòng: lệnh huỷ bị bỏ (sau khi xuất không huỷ được)
            if rec.from_branch != BRANCH_ID:
                return "stale"
            n = conn.execute(_CANCEL + "transfer_id = %s", ("cancelled", BRANCH_ID, rec.transfer_id)).rowcount
        else:
            # Bước của nơi khác: chỉ đi tới; published_at = now(): không có gì để chi nhánh này gửi lại
            n = conn.execute(
                f"""INSERT INTO transfer (transfer_id, from_branch, to_branch, product_id, qty, status, reason, expire_s,
                                         published_at, stock_request_id)
                    VALUES (%(transfer_id)s, %(from_branch)s, %(to_branch)s, %(product_id)s, %(qty)s, %(step)s,
                            %(reason)s, %(expire_s)s, now(), %(stock_request_id)s)
                    ON CONFLICT (transfer_id) DO UPDATE
                    SET status = EXCLUDED.status, reason = EXCLUDED.reason, updated_at = now()
                    WHERE {_FORWARD}""",
                rec.model_dump(),
            ).rowcount
    return "applied" if n else "stale"


def ship_transfer(transfer_id: str) -> dict:
    """CN nguồn xuất hàng (bước then chốt): sau bước này phiếu không huỷ được."""
    return _transfer_step(transfer_id, "SHIPPED")


def receive_transfer(transfer_id: str) -> dict:
    """CN đích nhận hàng; chỉ khi đã biết phiếu đã xuất (hàng tới trước tin thì chờ có mạng)."""
    return _transfer_step(transfer_id, "RECEIVED")


def _transfer_step(transfer_id: str, to: str) -> dict:
    """Xuất hoặc nhận trong MỘT transaction (PT-02): đổi trạng thái có điều kiện, sửa tồn có điều kiện (PT-09) kèm bộ
    đếm, sổ cái + outbox (request_id '<id>:OUT' hoặc ':IN' chống trùng), đánh dấu bước chờ relay gửi. Không gọi mạng
    (PT-01). Lỗi ở bất kỳ bước nào làm rollback cả phiếu."""
    frm, side, sign, counter, move_type, tag, error = _STEPS[to]
    with pool.connection() as conn, conn.transaction():
        t = conn.execute(
            f"""UPDATE transfer SET status = %s, published_at = NULL, updated_at = now()
                WHERE transfer_id = %s AND status = %s AND {side} = %s RETURNING product_id, qty""",
            (to, transfer_id, frm, BRANCH_ID),
        ).fetchone()
        if t is None:
            cur = conn.execute(
                f"""SELECT t.status, t.{side} = %s AS mine, t.movement_id, t.product_id, m.qty_after
                    FROM transfer t LEFT JOIN stock_movement m USING (movement_id) WHERE t.transfer_id = %s""",
                (BRANCH_ID, transfer_id),
            ).fetchone()
            if cur is None:
                raise HTTPException(404, {"error": "transfer_not_found"})
            if cur["mine"] and cur["movement_id"] is not None:  # bước này đã làm (POS gửi lại): kết quả cũ
                return {"transfer_id": transfer_id, "status": cur["status"], "movement_id": cur["movement_id"],
                        "product_id": cur["product_id"], "qty_on_hand": cur["qty_after"], "replayed": True}
            raise HTTPException(409, {"error": error, "status": cur["status"]})
        delta = sign * t["qty"]
        row = conn.execute(
            f"""UPDATE inventory SET qty_on_hand = qty_on_hand + %(d)s, {counter} = {counter} + %(q)s,
                       version = version + 1, updated_at = now()
                WHERE product_id = %(p)s AND qty_on_hand + %(d)s >= 0 RETURNING qty_on_hand""",
            {"d": delta, "q": t["qty"], "p": t["product_id"]},
        ).fetchone()
        if row is None:
            cur = conn.execute("SELECT qty_on_hand FROM inventory WHERE product_id = %s", (t["product_id"],)).fetchone()
            if cur is None:
                raise HTTPException(404, {"error": "product_not_found"})
            raise HTTPException(422, {"error": "insufficient_stock", "qty_on_hand": cur["qty_on_hand"]})
        movement_id = record_movement(conn, t["product_id"], move_type, delta, row["qty_on_hand"], f"{transfer_id}:{tag}")
        conn.execute("UPDATE transfer SET movement_id = %s WHERE transfer_id = %s", (movement_id, transfer_id))
    return {"transfer_id": transfer_id, "status": to, "movement_id": movement_id, "product_id": t["product_id"],
            "qty_on_hand": row["qty_on_hand"]}


def expire_transfers() -> int:
    """CN nguồn tự huỷ phiếu quá hạn chưa xuất. Một đồng hồ (CSDL chi nhánh), đo thời gian chờ từ lúc nhận phiếu, không
    so với đồng hồ máy khác (PT-05). Trả số phiếu vừa huỷ."""
    with pool.connection() as conn:
        return conn.execute(_CANCEL + "seen_at < now() - make_interval(secs => expire_s)",
                            ("expired", BRANCH_ID)).rowcount


def relay_transfers(send: Callable[[list[dict]], None], limit: int = 200) -> int:
    """Gửi các bước chi nhánh này đã làm mà chưa lên topic (bảng transfer là outbox của bước), rồi mới đánh dấu (PT-03).
    Lời gọi mạng nằm ngoài transaction; lỗi thì không đánh dấu gì, lần sau gửi lại (bên nhận áp lũy đẳng)."""
    with pool.connection() as conn:
        rows = conn.execute(
            """SELECT transfer_id, status AS step, from_branch, to_branch, product_id, qty, expire_s, reason,
                      stock_request_id
               FROM transfer WHERE published_at IS NULL ORDER BY updated_at, transfer_id LIMIT %s""",
            (limit,),
        ).fetchall()
    if not rows:
        return 0
    send(rows)
    with pool.connection() as conn:
        conn.execute("UPDATE transfer SET published_at = now() WHERE transfer_id = ANY(%s) AND published_at IS NULL",
                     ([r["transfer_id"] for r in rows],))
    return len(rows)


def list_transfers() -> list[dict]:
    """Phiếu liên quan chi nhánh này cho POS (cần xuất, sắp đến, đã xong). Chỉ đọc."""
    with pool.connection() as conn:
        return conn.execute(
            """SELECT t.transfer_id, t.from_branch, t.to_branch, t.product_id,
                      coalesce(p.name, 'Mã ' || t.product_id) AS name, t.qty, t.status, t.reason, t.expire_s,
                      t.seen_at, t.movement_id, t.published_at,
                      extract(epoch FROM now() - t.updated_at)::int AS age_s
               FROM transfer t LEFT JOIN product p USING (product_id)
               ORDER BY t.seen_at DESC, t.transfer_id LIMIT 50"""
        ).fetchall()


def reject_transfer(transfer_id: str) -> dict:
    """CN nguồn từ chối phiếu chưa xuất (vòng 12): cùng câu UPDATE có điều kiện với huỷ và quá hạn, nên chạy đua với xuất
    chỉ một bên thắng (PT-16). Không đổi tồn, không giữ khoá chờ ai: lối kết thúc trước bước then chốt, không phải 2PC."""
    with pool.connection() as conn, conn.transaction():
        if conn.execute(_CANCEL + "transfer_id = %s", ("rejected", BRANCH_ID, transfer_id)).rowcount:
            return {"transfer_id": transfer_id, "status": "CANCELLED", "reason": "rejected"}
        cur = conn.execute("SELECT status, reason, from_branch FROM transfer WHERE transfer_id = %s",
                           (transfer_id,)).fetchone()
    if cur is None:
        raise HTTPException(404, {"error": "transfer_not_found"})
    if cur["from_branch"] == BRANCH_ID and cur["reason"] == "rejected":  # POS gửi lại: kết quả cũ
        return {"transfer_id": transfer_id, "status": "CANCELLED", "reason": "rejected", "replayed": True}
    raise HTTPException(409, {"error": "transfer_not_rejectable", "status": cur["status"]})


# ---------------------------------------------------------------------------
# 8. Yêu cầu thêm hàng (vòng 12, PT-16). Chi nhánh ghi yêu cầu vào CSDL của mình (PT-01), relay đưa STOCK_REQUESTED lên
#    topic `transfer`; trụ sở chọn CN nguồn (phiếu mang stock_request_id) hoặc báo không đủ hàng (STOCK_DECLINED).
# ---------------------------------------------------------------------------
def create_stock_request(req: StockRequestCreate) -> dict:
    """Ghi yêu cầu, MỘT câu INSERT, không gọi mạng. Gửi lại cùng mã thì trả dòng cũ (PT-08)."""
    with pool.connection() as conn, conn.transaction():
        if not conn.execute("SELECT 1 FROM product WHERE product_id = %s", (req.product_id,)).fetchone():
            raise HTTPException(404, {"error": "product_not_found"})
        row = conn.execute(
            """INSERT INTO stock_request (stock_request_id, product_id, qty) VALUES (%s, %s, %s)
               ON CONFLICT (stock_request_id) DO NOTHING RETURNING stock_request_id, product_id, qty, status""",
            (req.stock_request_id, req.product_id, req.qty),
        ).fetchone()
        if row:
            return row
        old = conn.execute("SELECT stock_request_id, product_id, qty, status FROM stock_request WHERE stock_request_id = %s",
                           (req.stock_request_id,)).fetchone()
    return {**old, "replayed": True}


def relay_stock_requests(send: Callable[[list[dict]], None], limit: int = 200) -> int:
    """Gửi yêu cầu chưa lên topic rồi mới đánh dấu (PT-03); gọi mạng ngoài transaction, lỗi thì lần sau gửi lại."""
    with pool.connection() as conn:
        rows = conn.execute(
            """SELECT stock_request_id, 'STOCK_REQUESTED' AS step, %s AS branch_id, product_id, qty
               FROM stock_request WHERE published_at IS NULL ORDER BY created_at, stock_request_id LIMIT %s""",
            (BRANCH_ID, limit),
        ).fetchall()
    if not rows:
        return 0
    send(rows)
    with pool.connection() as conn:
        conn.execute("UPDATE stock_request SET published_at = now() WHERE stock_request_id = ANY(%s)",
                     ([r["stock_request_id"] for r in rows],))
    return len(rows)


def apply_stock_request(record: dict, offset: int) -> str:
    """Áp bản ghi yêu cầu từ topic `transfer`, MỘT transaction kèm tiến độ. Chỉ yêu cầu của chi nhánh này; chỉ đi tới
    (OPEN -> DECLINED). Sai dạng: ValueError, không ghi gì."""
    rec = StockRequestRecord.model_validate(record)
    with pool.connection() as conn, conn.transaction():
        _progress(conn, offset)
        if rec.branch_id != BRANCH_ID:
            return "ignored"
        n = conn.execute(
            """INSERT INTO stock_request (stock_request_id, product_id, qty, status, published_at)
               VALUES (%(stock_request_id)s, %(product_id)s, %(qty)s,
                       CASE WHEN %(step)s = 'STOCK_DECLINED' THEN 'DECLINED' ELSE 'OPEN' END, now())
               ON CONFLICT (stock_request_id) DO UPDATE SET status = EXCLUDED.status, updated_at = now()
               WHERE stock_request.status = 'OPEN' AND EXCLUDED.status = 'DECLINED'""",
            rec.model_dump(),
        ).rowcount
    return "applied" if n else "stale"


def list_stock_requests() -> list[dict]:
    """Yêu cầu của chi nhánh này cho POS, kèm các phiếu đáp ứng. Chỉ đọc."""
    with pool.connection() as conn:
        return conn.execute(
            """SELECT r.stock_request_id, r.product_id, coalesce(p.name, 'Mã ' || r.product_id) AS name, r.qty, r.status,
                      r.created_at, extract(epoch FROM now() - r.updated_at)::int AS age_s,
                      coalesce((SELECT json_agg(json_build_object('transfer_id', t.transfer_id, 'from_branch',
                                       t.from_branch, 'qty', t.qty, 'status', t.status, 'reason', t.reason)
                                       ORDER BY t.seen_at)
                                FROM transfer t WHERE t.stock_request_id = r.stock_request_id), '[]') AS transfers
               FROM stock_request r LEFT JOIN product p USING (product_id)
               ORDER BY r.created_at DESC, r.stock_request_id LIMIT 50"""
        ).fetchall()
