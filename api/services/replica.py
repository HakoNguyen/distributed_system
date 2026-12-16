"""
Nghiệp vụ của MỘT bản sao trung tâm: áp sự kiện, ghi heartbeat, truy vấn dashboard.

Bản sao KHÔNG giữ bản chính của tồn kho và KHÔNG gọi thẳng CSDL của chi nhánh.
Nó chỉ đọc/ghi CSDL của chính mình: bảng tổng hợp dựng lại từ sự kiện.
"""
import json
from collections.abc import Callable
from datetime import date, datetime, timezone

import psycopg
from fastapi import HTTPException
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from common.config import (NODE_NAME, NODE_TIMEOUT_S, RECONCILE_AFTER_S, REPLICA_NAMES, REVENUE_TZ, SINK_STALE_S,
                           SUSPECT_AFTER_S, TRANSFER_TOPIC, VIEW_STALE_S)
from common.db import pool
from common.models import (BranchView, CatalogChange, CatalogRecord, HandoffAck, HandoffSale, Heartbeat,
                           MovementEvent, SnapshotCell, StockRequestRecord, TransferRecord, TransferRequest)


# ---------------------------------------------------------------------------
# 1. Áp sự kiện (sink gọi)
# ---------------------------------------------------------------------------
def apply_event(e: dict, partition: int | None = None, offset: int | None = None,
                kafka_ts: datetime | None = None) -> str:
    """Áp một sự kiện vào CSDL trung tâm. Trả 'new' hoặc 'duplicate'.

    Chịu được hai chuyện chắc chắn xảy ra trong hệ phân tán:
      1. NHẬN TRÙNG: khoá chính (branch_id, movement_id) của event_log.
      2. NHẬN LỆCH THỨ TỰ: chỉ ghi đè snapshot khi movement_id MỚI HƠN.
    Nhờ vậy phát lại toàn bộ sự kiện từ đầu cũng không làm sai số liệu.
    """
    with pool.connection() as conn, conn.transaction():
        inserted = conn.execute(
            """INSERT INTO event_log (branch_id, movement_id, product_id, move_type,
                                      qty_delta, qty_after, node_time,
                                      kafka_partition, kafka_offset, kafka_ts, unit_price)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (branch_id, movement_id) DO NOTHING""",
            (e["branch_id"], e["movement_id"], e["product_id"], e["move_type"],
             e["qty_delta"], e["qty_after"], e["node_time"], partition, offset, kafka_ts, e.get("unit_price")),
        ).rowcount

        if inserted == 0:  # lớp chống trùng thứ nhất
            conn.execute("UPDATE sink_stats SET duplicates = duplicates + 1")
            return "duplicate"

        # Lớp thứ hai: cùng luật merge với gossip và đối soát (PT-10)
        merge_cells(conn, [{"branch_id": e["branch_id"], "product_id": e["product_id"],
                            "qty_on_hand": e["qty_after"], "last_movement": e["movement_id"],
                            "node_time": e["node_time"],
                            # Bộ đếm điều chuyển của ô (vòng 10, PT-16), cùng thời điểm với qty_after
                            "transfer_out_total": e.get("transfer_out_total", 0),
                            "transfer_in_total": e.get("transfer_in_total", 0)}], "kafka")
        conn.execute("UPDATE sink_stats SET processed = processed + 1, last_event_at = now()")
        return "new"


def handle_message(raw: bytes | None, partition: int, offset: int, kafka_ts: datetime | None = None) -> str:
    """Một thông điệp thô đọc từ Redpanda (vòng 8, PT-06). Trả 'new', 'duplicate' hoặc 'dead_letter'; sink commit offset
    sau khi hàm này trả về. Thông điệp hỏng (JSON lỗi, sai dạng, CSDL từ chối vĩnh viễn) vào dead_letter để sink không
    kẹt mãi ở offset đó. Lỗi CSDL tạm thời (OperationalError, gồm PoolTimeout; InterfaceError) và lỗi code
    (ProgrammingError) thì ném ra: không phải lỗi của thông điệp, không được nuốt vào dead_letter."""
    try:
        data = json.loads(raw)  # bytes không phải UTF-8: UnicodeDecodeError, cũng là ValueError
        if not isinstance(data, dict):
            raise ValueError(f"không phải object JSON: {type(data).__name__}")
    except (TypeError, ValueError) as e:
        return record_dead_letter(partition, offset, raw, "invalid_json", str(e))
    try:
        event = MovementEvent.model_validate(data).model_dump(mode="json")  # node_time về lại chuỗi ISO như relay gửi
    except ValidationError as e:
        return record_dead_letter(partition, offset, raw, "invalid_event", str(e))
    try:
        return apply_event(event, partition, offset, kafka_ts)
    except (psycopg.DataError, psycopg.IntegrityError) as e:  # transaction của apply_event đã rollback
        return record_dead_letter(partition, offset, raw, "apply_error", str(e))


def record_dead_letter(partition: int, offset: int, raw: bytes | None, reason: str, error: str) -> str:
    """Một câu INSERT, ngoài transaction của apply_event. Nhận lại cùng (phân hoạch, offset) thì không ghi thêm."""
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO dead_letter (kafka_partition, kafka_offset, raw, reason, error)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING""",
            (partition, offset, raw, reason, error.replace("\x00", "")[:500]),
        )
    return "dead_letter"


def merge_cells(conn, rows: list[dict], source: str) -> int:
    """Luật merge DUY NHẤT cho mọi kênh cập nhật snapshot (PT-10): sink ('kafka'), gossip, đối soát.

    Mỗi ô (chi nhánh, mã hàng) chỉ bị ghi đè khi movement_id MỚI HƠN cái đang có. So bằng movement_id
    chứ KHÔNG bằng node_time: đồng hồ các máy lệch nhau, còn movement_id do chính chi nhánh tăng dần.
    Luật này giao hoán, kết hợp, lũy đẳng: nhận theo thứ tự nào, nhận trùng, từ kênh nào cũng hội tụ.
    Gọi bên trong transaction của người gọi. Trả số ô thực sự được ghi (mới hoặc vá).
    Vòng 10 (PT-16): ô ghi cả bộ đếm điều chuyển cùng qty_on_hand (thiếu thì 0), nên mọi kênh mang "đang đi đường".
    """
    if not rows:
        return 0
    return conn.execute(
        """INSERT INTO inventory_snapshot (branch_id, product_id, qty_on_hand, last_movement,
                                           node_time, source, updated_at, transfer_out_total, transfer_in_total)
           SELECT branch_id, product_id, qty_on_hand, last_movement, node_time, %s, now(),
                  coalesce(transfer_out_total, 0), coalesce(transfer_in_total, 0)
           FROM jsonb_to_recordset(%s) AS r(branch_id int, product_id int, qty_on_hand int,
                                           last_movement bigint, node_time timestamptz,
                                           transfer_out_total int, transfer_in_total int)
           ON CONFLICT (branch_id, product_id) DO UPDATE
           SET qty_on_hand   = EXCLUDED.qty_on_hand,
               last_movement = EXCLUDED.last_movement,
               node_time     = EXCLUDED.node_time,
               source        = EXCLUDED.source,
               transfer_out_total = EXCLUDED.transfer_out_total,
               transfer_in_total  = EXCLUDED.transfer_in_total,
               updated_at    = now()
           WHERE inventory_snapshot.last_movement < EXCLUDED.last_movement""",
        (source, Jsonb(rows)),
    ).rowcount


# ---------------------------------------------------------------------------
# 1b. Kênh trực tiếp (vòng 3). workers/gossip.py gọi mạng TRƯỚC, rồi đưa dữ liệu đã lấy về vào đây.
# ---------------------------------------------------------------------------
def query_snapshot(conn) -> list[dict]:
    """Mọi ô của bảng tổng hợp kèm last_movement, cho bản sao khác gossip (GET /api/snapshot)."""
    return conn.execute(
        """SELECT branch_id, product_id, qty_on_hand, last_movement, node_time, transfer_out_total, transfer_in_total
           FROM inventory_snapshot ORDER BY branch_id, product_id"""
    ).fetchall()


def pick_stale(remote: list[dict], local: list[dict],
               pending: dict[tuple[int, int], int]) -> tuple[list[dict], dict[tuple[int, int], int]]:
    """Gossip: chọn ô cần vá từ snapshot của bản sao khác. Hàm thuần, không gọi mạng, không chạm CSDL.

    pending = các ô bản sao kia đi trước ở LẦN KIỂM TRƯỚC (10 giây trước) -> movement_id lúc đó.
    Chỉ vá ô mà bản sao này VẪN chưa tới movement_id đó: sink (kênh chính) đã có cả một vòng để giao mà
    không giao, tức là thật sự thiếu. Sink chậm vài giây (K1) thì không bao giờ bị vá.
    Trả (ô cần vá, kèm giá trị mới nhất của bản sao kia; pending cho lần kiểm sau).
    """
    mine = {(c["branch_id"], c["product_id"]): c["last_movement"] for c in local}
    patch, ahead = [], {}
    for c in remote:
        key = (c["branch_id"], c["product_id"])
        have = mine.get(key, 0)
        if c["last_movement"] <= have:
            continue
        if have < pending.get(key, 0):
            patch.append(c)
        else:
            ahead[key] = c["last_movement"]
    return patch, ahead


def _record_peer_ok(conn, peer: str, channel: str, patched: int) -> None:
    conn.execute(
        """INSERT INTO sync_peer (peer, channel, last_ok_at, cells_patched) VALUES (%s, %s, now(), %s)
           ON CONFLICT (peer) DO UPDATE
           SET last_ok_at = now(), failing_since = NULL,
               cells_patched = sync_peer.cells_patched + EXCLUDED.cells_patched""",
        (peer, channel, patched),
    )


def merge_replica_snapshot(peer: str, rows: list[dict]) -> int:
    """Gossip: merge các ô đã chọn từ bản sao `peer` và ghi lần trao đổi, trong MỘT transaction.
    rows = [] vẫn ghi last_ok_at (hai bên đã khớp). Dữ liệu từ node khác được kiểm trước khi ghi."""
    cells = [SnapshotCell.model_validate(c).model_dump(mode="json") for c in rows]
    with pool.connection() as conn, conn.transaction():
        n = merge_cells(conn, cells, "gossip")
        _record_peer_ok(conn, peer, "gossip", n)
    return n


def merge_branch_snapshot(branch_id: int, payload: dict) -> int:
    """Đối soát: merge snapshot đọc thẳng từ chi nhánh (nguồn sự thật) qua GET /api/snapshot (PT-07)."""
    if payload.get("branch_id") != branch_id:
        raise ValueError(f"gọi CN{branch_id} mà nhận số của CN{payload.get('branch_id')}")
    cells = [SnapshotCell.model_validate({**c, "branch_id": branch_id}).model_dump(mode="json")
             for c in payload["cells"]]
    with pool.connection() as conn, conn.transaction():
        n = merge_cells(conn, cells, "reconcile")
        _record_peer_ok(conn, f"CN{branch_id}", "reconcile", n)
    return n


def record_peer_error(peer: str, channel: str, error: str) -> None:
    """Gọi node khác lỗi: giữ mốc lỗi đầu tiên của đợt và lần được cuối."""
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO sync_peer (peer, channel, failing_since, last_error) VALUES (%s, %s, now(), %s)
               ON CONFLICT (peer) DO UPDATE
               SET failing_since = coalesce(sync_peer.failing_since, now()), last_error = EXCLUDED.last_error""",
            (peer, channel, error),
        )


def reconcile_targets(conn) -> list[dict]:
    """Chi nhánh cần đối soát NGAY BÂY GIỜ; rỗng nếu chưa tới lúc.

    Chỉ khi sink báo mất broker quá RECONCILE_AFTER_S giây VÀ sink vẫn còn kiểm (chết thì gossip lo),
    và chỉ chi nhánh có heartbeat trong NODE_TIMEOUT_S giây. Mọi mốc so bằng now() của replica_db
    (cùng một đồng hồ); đây là đếm thời gian chờ, không phải so thứ tự sự kiện.
    """
    return conn.execute(
        """SELECT n.branch_id, n.branch_url
           FROM node_status n CROSS JOIN sink_stats s
           WHERE s.broker_ok = false
             AND s.broker_lost_at    < now() - make_interval(secs => %(after)s)
             AND s.broker_checked_at > now() - make_interval(secs => %(stale)s)
             AND n.last_seen         > now() - make_interval(secs => %(alive)s)
             AND n.branch_url IS NOT NULL
           ORDER BY n.branch_id""",
        {"after": RECONCILE_AFTER_S, "stale": SINK_STALE_S, "alive": NODE_TIMEOUT_S},
    ).fetchall()


# ---------------------------------------------------------------------------
# 2. Heartbeat từ các chi nhánh
# ---------------------------------------------------------------------------
def record_heartbeat(hb: Heartbeat) -> None:
    node_time = datetime.fromtimestamp(hb.node_time_ms / 1000, tz=timezone.utc)
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO node_status (branch_id, branch_name, last_seen, node_time,
                                        outbox_backlog, rtt_ms, branch_url, recovering, catalog_version)
               VALUES (%s, %s, now(), %s, %s, %s, %s, %s, %s)
               ON CONFLICT (branch_id) DO UPDATE
               SET branch_name = EXCLUDED.branch_name, last_seen = now(),
                   node_time = EXCLUDED.node_time, outbox_backlog = EXCLUDED.outbox_backlog,
                   rtt_ms = EXCLUDED.rtt_ms, branch_url = EXCLUDED.branch_url, recovering = EXCLUDED.recovering,
                   catalog_version = EXCLUDED.catalog_version""",
            (hb.branch_id, hb.branch_name, node_time, hb.outbox_backlog, hb.rtt_ms, hb.branch_url, hb.recovering,
             hb.catalog_version),
        )


# ---------------------------------------------------------------------------
# 2b. Bộ phát hiện lỗi (vòng 5, PT-13): trạng thái theo tuổi heartbeat, kết luận theo đa số bản sao
# ---------------------------------------------------------------------------
def branch_state(age_s: float) -> str:
    """Tuổi heartbeat (giây) -> ONLINE / SUSPECT / OFFLINE. Timeout không phân biệt được chậm với chết (K14)."""
    if age_s < SUSPECT_AFTER_S:
        return "ONLINE"
    return "SUSPECT" if age_s < NODE_TIMEOUT_S else "OFFLINE"


def majority_state(states: list[str | None], total: int) -> str:
    """Kết luận từ góc nhìn của các bản sao (None = thiếu hoặc cũ). Đa số tính trên TỔNG số bản sao cấu hình, không
    trên số còn trả lời: bản sao bị cô lập (1/1 còn trả lời) không được tự kết luận chi nhánh khác đã chết."""
    quorum = total // 2 + 1
    for s in ("OFFLINE", "ONLINE"):
        if states.count(s) >= quorum:
            return s
    return "SUSPECT"


def record_peer_view(peer: str, payload: dict) -> None:
    """Lưu góc nhìn bản sao `peer` vừa trả qua GET /api/views (view_loop gọi mạng xong rồi mới gọi hàm này).
    Kiểm mọi dòng trước khi ghi: một dòng hỏng thì không ghi dòng nào. Ghi trong MỘT transaction."""
    if payload.get("node") != peer:
        raise ValueError(f"gọi bản sao {peer} mà nhận góc nhìn của {payload.get('node')}")
    views = [BranchView.model_validate(b) for b in payload["branches"]]
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO peer_view (peer, branch_id, state, seconds_since_seen, received_at)
               VALUES (%s, %s, %s, %s, now())
               ON CONFLICT (peer, branch_id) DO UPDATE
               SET state = EXCLUDED.state, seconds_since_seen = EXCLUDED.seconds_since_seen, received_at = now()""",
            [(peer, v.branch_id, v.state, v.seconds_since_seen) for v in views],
        )


# ---------------------------------------------------------------------------
# 2c. Ghi hộ (vòng 6, PT-14): nhận lượt bán khi đa số kết luận chi nhánh OFFLINE; chi nhánh tự kéo về và báo kết quả.
#     Bản sao không ghi vào CSDL chi nhánh (PT-07), chỉ sửa bảng handoff của chính nó.
# ---------------------------------------------------------------------------
def _verdict(conn, branch_id: int) -> str | None:
    """Kết luận đa số (PT-13) của bản sao này về một chi nhánh; None nếu chưa từng nhận heartbeat của nó."""
    return next((n["verdict"] for n in query_nodes(conn) if n["branch_id"] == branch_id), None)


def _pending_qty(conn, branch_id: int, product_id: int) -> int:
    return conn.execute(
        """SELECT coalesce(sum(qty), 0)::int AS q FROM handoff
           WHERE branch_id = %s AND product_id = %s AND status = 'PENDING'""",
        (branch_id, product_id),
    ).fetchone()["q"]


def store_handoff(req: HandoffSale) -> dict:
    """Lưu một lượt ghi hộ, trong MỘT transaction. Khoá ô snapshot trước (FOR UPDATE): hai lượt cùng mã xếp hàng lần
    lượt, nên tồn tạm tính không bị hai lượt cùng đọc một số (như PT-09). Gửi lại cùng request_id trả lượt cũ."""
    with pool.connection() as conn, conn.transaction():
        cell = conn.execute(
            "SELECT qty_on_hand FROM inventory_snapshot WHERE branch_id = %s AND product_id = %s FOR UPDATE",
            (req.branch_id, req.product_id),
        ).fetchone()
        old = conn.execute(
            """SELECT handoff_id, branch_id, product_id, qty, unit_price, status FROM handoff
               WHERE branch_id = %s AND request_id = %s""",
            (req.branch_id, req.request_id),
        ).fetchone()
        if old is None and _verdict(conn, req.branch_id) != "OFFLINE":
            raise HTTPException(409, {"error": "branch_not_offline"})
        # Giá chốt lúc nhận theo danh mục của bản sao này (vòng 9, PT-15); mã chưa có trong danh mục thì chưa có giá
        prod = conn.execute("SELECT price, active FROM product WHERE product_id = %s", (req.product_id,)).fetchone()
        if cell is None or prod is None:
            raise HTTPException(404, {"error": "product_not_found"})
        provisional = cell["qty_on_hand"] - _pending_qty(conn, req.branch_id, req.product_id)
        if old:
            return {"node": NODE_NAME, **old, "qty_on_hand": provisional, "replayed": True}
        if not prod["active"]:
            raise HTTPException(409, {"error": "product_discontinued"})
        if provisional < req.qty:
            raise HTTPException(422, {"error": "insufficient_stock", "qty_on_hand": provisional})
        row = conn.execute(
            """INSERT INTO handoff (branch_id, request_id, product_id, qty, unit_price) VALUES (%s, %s, %s, %s, %s)
               RETURNING handoff_id, branch_id, product_id, qty, unit_price, status""",
            (req.branch_id, req.request_id, req.product_id, req.qty, prod["price"]),
        ).fetchone()
    return {"node": NODE_NAME, **row, "qty_on_hand": provisional - req.qty}


def query_handoff(conn, branch_id: int) -> dict:
    """Ghi hộ của một chi nhánh ở bản sao này (GET /api/handoff). Chỉ đọc.
    accepting = còn nhận ghi hộ (kết luận đa số OFFLINE): chi nhánh chưa được ONLINE khi còn bản sao như vậy."""
    pending = conn.execute(
        """SELECT handoff_id, request_id, product_id, qty, unit_price FROM handoff
           WHERE branch_id = %s AND status = 'PENDING' ORDER BY handoff_id""",
        (branch_id,),
    ).fetchall()
    counts = conn.execute(
        """SELECT count(*) FILTER (WHERE status = 'PENDING')::int  AS pending,
                  count(*) FILTER (WHERE status = 'APPLIED')::int  AS applied,
                  count(*) FILTER (WHERE status = 'REJECTED')::int AS rejected
           FROM handoff WHERE branch_id = %s""",
        (branch_id,),
    ).fetchone()
    # Cùng dạng GET /api/inventory của chi nhánh, để POS dùng chung bảng hàng; qty_on_hand = tồn tạm tính
    stock = conn.execute(
        """SELECT p.product_id, p.name, p.unit, p.reorder_point, p.price, p.active,
                  s.qty_on_hand - coalesce(h.q, 0)::int AS qty_on_hand, NULL::int AS version
           FROM inventory_snapshot s JOIN product p USING (product_id)
           LEFT JOIN (SELECT product_id, sum(qty) AS q FROM handoff
                      WHERE branch_id = %(b)s AND status = 'PENDING' GROUP BY product_id) h USING (product_id)
           WHERE s.branch_id = %(b)s ORDER BY p.product_id""",
        {"b": branch_id},
    ).fetchall()
    return {"node": NODE_NAME, "branch_id": branch_id, "accepting": _verdict(conn, branch_id) == "OFFLINE",
            "counts": counts, "pending": pending, "stock": stock}


def record_handoff_ack(ack: HandoffAck) -> int:
    """Chi nhánh báo kết quả áp (sau khi đã commit). MỘT câu UPDATE, chỉ đổi lượt còn PENDING của đúng chi nhánh đó:
    ack trùng hay ack muộn không đổi lượt đã chốt. Trả số lượt được đổi."""
    rows = [r.model_dump() for r in ack.results]
    if not rows:
        return 0
    with pool.connection() as conn:
        return conn.execute(
            """UPDATE handoff h
               SET status = r.status, movement_id = r.movement_id, reason = r.reason, decided_at = now()
               FROM jsonb_to_recordset(%s) AS r(handoff_id bigint, status text, movement_id bigint, reason text)
               WHERE h.handoff_id = r.handoff_id AND h.branch_id = %s AND h.status = 'PENDING'""",
            (Jsonb(rows), ack.branch_id),
        ).rowcount


# ---------------------------------------------------------------------------
# 3. Truy vấn cho dashboard. Mọi hàm nhận `conn` để /api/overview gom vào một kết nối.
# ---------------------------------------------------------------------------
def query_nodes(conn):
    """Chi nhánh nào còn sống. Mỗi bản sao tự phán đoán theo heartbeat nó nhận được (`state`, `alive`), nên lúc mạng
    bị chia cắt, hai bản sao có thể thấy khác nhau; `views` ghép góc nhìn của mọi bản sao, `verdict` là kết luận theo
    đa số (PT-13)."""
    rows = conn.execute(
        """SELECT n.branch_id, n.branch_name, n.outbox_backlog, n.rtt_ms, n.last_seen, n.recovering, n.catalog_version,
                  n.last_seen > now() - make_interval(secs => %s)      AS alive,
                  round(extract(epoch FROM now() - n.last_seen))::int  AS seconds_since_seen,
                  extract(epoch FROM now() - n.last_seen)::float       AS age_s,
                  -- giờ chi nhánh trừ giờ bản sao lúc nhận heartbeat.
                  -- Gồm cả lệch đồng hồ lẫn thời gian gói tin đi trên mạng.
                  round(extract(epoch FROM n.node_time - n.last_seen) * 1000)::bigint AS clock_offset_ms,
                  s.snapshot_updated_at, s.last_movement
           FROM node_status n
           LEFT JOIN (SELECT branch_id, max(updated_at) AS snapshot_updated_at,
                             max(last_movement) AS last_movement
                      FROM inventory_snapshot GROUP BY branch_id) s USING (branch_id)
           ORDER BY n.branch_id""",
        (NODE_TIMEOUT_S,),
    ).fetchall()
    # Góc nhìn của bản sao khác còn mới (cùng đồng hồ replica_db: đo thời gian chờ, không so thứ tự sự kiện)
    peers = {(r["peer"], r["branch_id"]): r["state"] for r in conn.execute(
        "SELECT peer, branch_id, state FROM peer_view WHERE received_at > now() - make_interval(secs => %s)",
        (VIEW_STALE_S,),
    ).fetchall()}
    names = REPLICA_NAMES or [NODE_NAME]
    for n in rows:
        n["state"] = branch_state(n.pop("age_s"))
        n["views"] = {name: n["state"] if name == NODE_NAME else peers.get((name, n["branch_id"])) for name in names}
        n["verdict"] = majority_state(list(n["views"].values()), len(names))
    return rows


def query_views(conn) -> dict:
    """Góc nhìn của CHÍNH bản sao này về từng chi nhánh, cho bản sao khác kéo (GET /api/views, PT-13). Chỉ đọc."""
    rows = conn.execute(
        """SELECT branch_id, extract(epoch FROM now() - last_seen)::float AS age_s
           FROM node_status ORDER BY branch_id"""
    ).fetchall()
    return {"node": NODE_NAME, "branches": [
        {"branch_id": r["branch_id"], "state": branch_state(r["age_s"]),
         "seconds_since_seen": max(0, round(r["age_s"]))} for r in rows]}


def query_inventory(conn):
    """Tồn toàn chuỗi. Người xem thấy MỘT bảng, không cần biết số đến từ máy nào."""
    # FULL JOIN (vòng 9): lượt bán mặt hàng mới có thể tới trước bản ghi danh mục của nó; ô vẫn hiện, tên tạm
    rows = conn.execute(
        """SELECT product_id, coalesce(p.name, 'Mã ' || product_id || ' (chưa có trong danh mục)') AS name,
                  coalesce(p.unit, '') AS unit, coalesce(p.reorder_point, 0) AS reorder_point,
                  coalesce(p.active, true) AS active,
                  s.branch_id, s.qty_on_hand, s.updated_at, s.source, s.last_movement,
                  s.transfer_out_total - s.transfer_in_total AS transit
           FROM product p
           FULL JOIN inventory_snapshot s USING (product_id)
           ORDER BY product_id, s.branch_id"""
    ).fetchall()
    products: dict[int, dict] = {}
    for r in rows:
        p = products.setdefault(r["product_id"], {
            "product_id": r["product_id"], "name": r["name"], "unit": r["unit"],
            "reorder_point": r["reorder_point"], "active": r["active"], "total": 0, "in_transit": 0, "by_branch": {},
        })
        if r["branch_id"] is not None:
            p["by_branch"][r["branch_id"]] = {
                "qty": r["qty_on_hand"],
                "below_reorder": r["qty_on_hand"] < r["reorder_point"],
                "updated_at": r["updated_at"],
                "source": r["source"],  # 'reconcile' -> dashboard gắn nhãn "qua đối soát"
                "last_movement": r["last_movement"],  # phiên bản của ô, để dashboard đọc đơn điệu
            }
            # Vòng 10 (PT-16): đang đi đường = Σ out − Σ in; tồn toàn chuỗi gồm cả hàng đang đi đường
            p["in_transit"] += r["transit"]
            p["total"] += r["qty_on_hand"] + r["transit"]
    return list(products.values())


def query_events(conn, limit=30, move_type: str | None = None):
    """Sự kiện mới nhất theo lúc nhận; move_type lọc ngay trong CSDL theo tiền tố (TRANSFER = cả chuyển đi lẫn chuyển đến)."""
    return conn.execute(
        """SELECT e.*, coalesce(p.name, 'Mã ' || e.product_id) AS product_name,
                  -- trễ từ lúc chi nhánh ghi nhận tới lúc bản sao này nhận được
                  round(extract(epoch FROM e.received_at - e.node_time) * 1000)::bigint AS lag_ms
           FROM event_log e LEFT JOIN product p USING (product_id)
           WHERE e.move_type <> 'INIT' AND (%s::text IS NULL OR starts_with(e.move_type, %s))
           ORDER BY e.received_at DESC, e.movement_id DESC
           LIMIT %s""",
        (move_type, move_type, min(limit, 200)),
    ).fetchall()


def query_digest(conn):
    """Bản tóm tắt để SO SÁNH các bản sao với nhau.

    fingerprint = mã băm của toàn bộ bảng tổng hợp. Hai bản sao có cùng
    fingerprint nghĩa là chúng giữ ĐÚNG cùng một số liệu, đến từng ô.
    """
    d = conn.execute(
        """SELECT coalesce(sum(qty_on_hand), 0)::int AS total_qty,
                  count(*)::int AS rows,
                  md5(coalesce(string_agg(branch_id || ':' || product_id || ':' || qty_on_hand,
                                          ',' ORDER BY branch_id, product_id), '')) AS fingerprint
           FROM inventory_snapshot"""
    ).fetchone()
    d["last_movement_by_branch"] = {
        r["branch_id"]: r["m"] for r in conn.execute(
            "SELECT branch_id, max(last_movement) AS m FROM inventory_snapshot GROUP BY branch_id"
        ).fetchall()
    }
    d.update(query_stats(conn))
    # Lần trao đổi trực tiếp cuối với từng bản sao (gossip) và chi nhánh (đối soát)
    d["sync_peers"] = conn.execute(
        """SELECT peer, channel, last_ok_at, failing_since, last_error, cells_patched
           FROM sync_peer ORDER BY channel, peer"""
    ).fetchall()
    # Ghi hộ ở bản sao này theo chi nhánh (vòng 6), để dashboard cộng qua các bản sao
    d["handoff"] = {r.pop("branch_id"): r for r in conn.execute(
        """SELECT branch_id, count(*) FILTER (WHERE status = 'PENDING')::int  AS pending,
                             count(*) FILTER (WHERE status = 'APPLIED')::int  AS applied,
                             count(*) FILTER (WHERE status = 'REJECTED')::int AS rejected
           FROM handoff GROUP BY branch_id ORDER BY branch_id"""
    ).fetchall()}
    d["node"] = NODE_NAME
    d["fingerprint"] = d["fingerprint"][:8]  # 8 ký tự đầu là đủ để so bằng mắt
    return d


def query_stats(conn):
    return conn.execute(
        """SELECT processed, duplicates, last_event_at,
                  broker_ok, broker_lost_at, lag, broker_checked_at, brokers_up,
                  -- thông điệp hỏng sink đã bỏ qua (vòng 8), cho cảnh báo D-22
                  (SELECT count(*) FROM dead_letter)::int AS dead_letters,
                  (SELECT max(received_at) FROM dead_letter) AS last_dead_letter_at
           FROM sink_stats"""
    ).fetchone()


def query_trace(conn, branch_id: int, movement_id: int, product_id: int) -> dict:
    """Bản sao này biết sự kiện (branch_id, movement_id) bằng đường nào (GET /api/trace). Chỉ đọc.

    Ô vá bằng gossip hoặc đối soát không có dòng event_log, nên khi thiếu nhật ký thì suy ra từ ô snapshot:
    ô đã tới movement_id thì sự kiện đã nằm trong số tồn (qua kênh ghi ô), chưa tới thì bản sao chưa biết.
    """
    event = conn.execute(
        """SELECT move_type, qty_delta, qty_after, node_time, received_at,
                  kafka_partition, kafka_offset, kafka_ts
           FROM event_log WHERE branch_id = %s AND movement_id = %s""",
        (branch_id, movement_id),
    ).fetchone()
    cell = conn.execute(
        """SELECT qty_on_hand, last_movement, source, updated_at
           FROM inventory_snapshot WHERE branch_id = %s AND product_id = %s""",
        (branch_id, product_id),
    ).fetchone()
    if event:
        via = "kafka"
    elif cell is None or cell["last_movement"] < movement_id:
        via = "missing"
    else:  # sink chỉ ghi ô kèm dòng nhật ký, nên ô 'kafka' mà thiếu nhật ký nghĩa là sự kiện bị bỏ qua
        via = "superseded" if cell["source"] == "kafka" else cell["source"]
    return {"node": NODE_NAME, "branch_id": branch_id, "movement_id": movement_id,
            "product_id": product_id, "event": event, "cell": cell, "via": via}


# ---------------------------------------------------------------------------
# 4. Trạng thái đường đọc Redpanda (sink gọi mỗi 5 giây, SAU khi đã hỏi Redpanda xong)
# ---------------------------------------------------------------------------
def record_broker_check(ok: bool, lag: int | None, brokers_up: list[int] | None = None) -> None:
    """ok=False: giữ mốc mất broker đầu tiên của đợt này và giữ lag cũ.
    ok=True: xoá mốc mất, ghi lag mới. Dashboard dựa vào đây để báo "Đồng bộ dừng từ HH:MM:SS".
    brokers_up: broker còn sống theo metadata vừa hỏi; None = không hỏi được. Luôn ghi đè, không giữ số cũ."""
    with pool.connection() as conn:
        conn.execute(
            """UPDATE sink_stats
               SET broker_ok = %(ok)s,
                   broker_checked_at = now(),
                   broker_lost_at = CASE WHEN %(ok)s THEN NULL ELSE coalesce(broker_lost_at, now()) END,
                   lag = coalesce(%(lag)s::bigint, lag),
                   brokers_up = %(up)s""",
            {"ok": ok, "lag": lag, "up": brokers_up},
        )


# ---------------------------------------------------------------------------
# 5. Danh mục và doanh thu (vòng 9, PT-15)
# ---------------------------------------------------------------------------
def publish_catalog(product_id: int, change: CatalogChange, send: Callable[[dict], int]) -> dict:
    """Trụ sở sửa một mặt hàng (PUT /api/catalog/{id}): đưa trạng thái ĐẦY ĐỦ lên topic `catalog` bằng `send` (trả offset
    khi broker xác nhận, ném lỗi nếu không). Không ghi CSDL của mình: consumer của bản sao này áp như mọi node, nên topic
    là nguồn ghi duy nhất. Không có transaction nào quanh lời gọi mạng."""
    record = {"product_id": product_id, **change.model_dump()}
    try:
        offset = send(record)
    except Exception as e:
        raise HTTPException(503, {"error": "catalog_unavailable"}) from e
    return {"node": NODE_NAME, "product_id": product_id, "version": offset + 1}


def apply_catalog(record: dict, version: int) -> str:
    """Áp một bản ghi danh mục (workers/catalog.py, version = offset + 1): chỉ ghi đè khi phiên bản lớn hơn, nên áp lại
    hay lệch thứ tự không đổi gì. Bản sao không tạo ô tồn: ô chỉ đến từ sự kiện chi nhánh. Trả 'applied' hoặc 'stale'."""
    rec = CatalogRecord.model_validate(record)
    with pool.connection() as conn:
        n = conn.execute(
            """INSERT INTO product (product_id, name, unit, reorder_point, price, active, version)
               VALUES (%(product_id)s, %(name)s, %(unit)s, %(reorder_point)s, %(price)s, %(active)s, %(v)s)
               ON CONFLICT (product_id) DO UPDATE
               SET name = EXCLUDED.name, unit = EXCLUDED.unit, reorder_point = EXCLUDED.reorder_point,
                   price = EXCLUDED.price, active = EXCLUDED.active, version = EXCLUDED.version
               WHERE product.version < EXCLUDED.version""",
            {**rec.model_dump(), "v": version},
        ).rowcount
    return "applied" if n else "stale"


def catalog_version(conn) -> int:
    """Phiên bản danh mục bản sao này đang dùng = max(product.version); cũng là offset bắt đầu đọc topic."""
    return conn.execute("SELECT coalesce(max(version), 0) AS v FROM product").fetchone()["v"]


def query_catalog(conn) -> list[dict]:
    return conn.execute(
        "SELECT product_id, name, unit, reorder_point, price, active, version FROM product ORDER BY product_id"
    ).fetchall()


def query_revenue(conn) -> dict:
    """Doanh thu trong ngày theo chi nhánh, từ event_log của bản sao này: Σ(-qty_delta × unit_price) các lượt SALE.
    Ngày theo node_time (giờ chi nhánh) ở REVENUE_TZ, nên cùng một lượt rơi vào cùng ngày ở mọi bản sao; chỉ để gom
    nhóm, không so thứ tự (PT-05). Lượt vá bằng gossip/đối soát không có dòng nhật ký nên không tính (docs/db.md)."""
    return {r.pop("branch_id"): r for r in conn.execute(
        """SELECT branch_id, sum(-qty_delta::bigint * unit_price)::bigint AS amount, count(*)::int AS sales
           FROM event_log
           WHERE move_type = 'SALE' AND unit_price IS NOT NULL
             AND (node_time AT TIME ZONE %(tz)s)::date = (now() AT TIME ZONE %(tz)s)::date
           GROUP BY branch_id ORDER BY branch_id""",
        {"tz": REVENUE_TZ},
    ).fetchall()}


_SALES = """WITH s AS (
    SELECT (node_time AT TIME ZONE %(tz)s)::date AS day, product_id,
           -qty_delta::bigint AS qty, -qty_delta::bigint * unit_price AS amount
    FROM event_log
    WHERE move_type = 'SALE' AND unit_price IS NOT NULL
      AND (node_time AT TIME ZONE %(tz)s)::date BETWEEN %(f)s AND %(t)s
      AND (%(b)s::int IS NULL OR branch_id = %(b)s) AND (%(p)s::int IS NULL OR product_id = %(p)s))"""


def query_sales(conn, date_from: date, date_to: date, branch_id: int | None, product_id: int | None) -> dict:
    """Biểu đồ Tổng quan: doanh thu theo ngày (đủ mọi ngày trong khoảng) và 8 mặt hàng doanh thu cao nhất. Cùng luật
    với query_revenue (SALE có giá, ngày theo node_time ở REVENUE_TZ). Khoảng tối đa 92 ngày (giới hạn số dòng trả về)."""
    if not 0 <= (date_to - date_from).days < 92:
        raise HTTPException(422, {"error": "bad_date_range"})
    args = {"tz": REVENUE_TZ, "f": date_from, "t": date_to, "b": branch_id, "p": product_id}
    days = conn.execute(
        _SALES + """
        SELECT d::date AS day, coalesce(sum(s.amount), 0)::bigint AS amount, coalesce(sum(s.qty), 0)::bigint AS qty
        FROM generate_series(%(f)s::date, %(t)s::date, interval '1 day') d LEFT JOIN s ON s.day = d::date
        GROUP BY d ORDER BY d""", args).fetchall()
    products = conn.execute(
        _SALES + """
        SELECT s.product_id, coalesce(p.name, 'Mã ' || s.product_id) AS name,
               sum(s.amount)::bigint AS amount, sum(s.qty)::bigint AS qty
        FROM s LEFT JOIN product p USING (product_id)
        GROUP BY s.product_id, p.name ORDER BY amount DESC, s.product_id LIMIT 8""", args).fetchall()
    return {"days": days, "products": products}


# ---------------------------------------------------------------------------
# 6. Điều chuyển (vòng 10, PT-16, Saga biên đạo). Bản sao KHÔNG quyết bước nào: chỉ đưa lệnh tạo, lệnh huỷ của trụ sở
#    lên topic `transfer` (như danh mục) và ghép trạng thái phiếu từ topic để dashboard theo dõi.
# ---------------------------------------------------------------------------
def _send_transfer(record: dict, send: Callable[[dict], int]) -> int:
    try:
        return send(record)
    except Exception as e:
        raise HTTPException(503, {"error": "transfer_unavailable"}) from e


def publish_transfer(transfer_id: str, req: TransferRequest, send: Callable[[dict], int]) -> dict:
    """Trụ sở tạo phiếu (PUT /api/transfer/{id}): đưa bản ghi REQUESTED lên topic bằng `send` (trả offset khi broker xác
    nhận). Không ghi CSDL của mình; không có transaction nào quanh lời gọi mạng."""
    with pool.connection() as conn:
        if not conn.execute("SELECT 1 FROM product WHERE product_id = %s", (req.product_id,)).fetchone():
            raise HTTPException(404, {"error": "product_not_found"})
        # Vòng 12: phiếu đáp ứng yêu cầu phải đúng CN đích, mã hàng của yêu cầu bản sao này đã thấy (số lượng được ít hơn)
        if req.stock_request_id and not conn.execute(
                "SELECT 1 FROM stock_request_snapshot WHERE stock_request_id = %s AND branch_id = %s AND product_id = %s",
                (req.stock_request_id, req.to_branch, req.product_id)).fetchone():
            raise HTTPException(422, {"error": "stock_request_mismatch"})
        # Chặn phiếu vượt tồn CN gửi theo số bản sao này đang có (có thể trễ: lúc xuất CN gửi vẫn kiểm lại, PT-09)
        cell = conn.execute("SELECT qty_on_hand FROM inventory_snapshot WHERE branch_id = %s AND product_id = %s",
                            (req.from_branch, req.product_id)).fetchone()
        have = cell["qty_on_hand"] if cell else 0
        if req.qty > have:
            raise HTTPException(422, {"error": "insufficient_stock", "qty_on_hand": have})
    record = {"transfer_id": transfer_id, "step": "REQUESTED", **req.model_dump(), "reason": None}
    return {"node": NODE_NAME, "transfer_id": transfer_id, "offset": _send_transfer(record, send)}


def request_cancel(transfer_id: str, send: Callable[[dict], int]) -> dict:
    """Trụ sở yêu cầu huỷ (POST /api/transfer/{id}/cancel). Đọc phiếu xong (đóng kết nối) rồi mới gửi lên topic. Quyết định
    thật ở CN nguồn: bản sao chưa thấy phiếu đã xuất mà vẫn gửi lệnh thì CN nguồn bỏ qua (PT-16)."""
    with pool.connection() as conn:
        t = conn.execute(
            """SELECT transfer_id, from_branch, to_branch, product_id, qty, expire_s, status, stock_request_id
               FROM transfer_snapshot WHERE transfer_id = %s""",
            (transfer_id,),
        ).fetchone()
    if t is None:
        raise HTTPException(404, {"error": "transfer_not_found"})
    status = t.pop("status")
    if status != "REQUESTED":
        raise HTTPException(409, {"error": "transfer_not_cancellable", "status": status})
    record = {**t, "step": "CANCEL_REQUESTED", "reason": None}
    return {"node": NODE_NAME, "transfer_id": transfer_id, "offset": _send_transfer(record, send)}


def apply_transfer(record: dict, offset: int) -> str:
    """Áp một bản ghi topic `transfer` vào transfer_snapshot, MỘT transaction kèm tiến độ. Chỉ đi tới; mốc là giờ bản sao
    này nhận bước đó (chỉ hiển thị, đếm D-25). Sai dạng: ValueError, không ghi gì. Trả 'applied' hoặc 'stale'."""
    rec = TransferRecord.model_validate(record)
    with pool.connection() as conn, conn.transaction():
        conn.execute(
            """INSERT INTO topic_progress (topic, next_offset) VALUES (%s, %s)
               ON CONFLICT (topic) DO UPDATE SET next_offset = greatest(topic_progress.next_offset, EXCLUDED.next_offset)""",
            (TRANSFER_TOPIC, offset + 1),
        )
        if rec.step == "CANCEL_REQUESTED":
            n = conn.execute(
                """UPDATE transfer_snapshot SET cancel_requested = true
                   WHERE transfer_id = %s AND status = 'REQUESTED' AND NOT cancel_requested""",
                (rec.transfer_id,),
            ).rowcount
        else:
            n = conn.execute(
                """INSERT INTO transfer_snapshot (transfer_id, from_branch, to_branch, product_id, qty, status, reason,
                                                 expire_s, stock_request_id, shipped_at, finished_at)
                   VALUES (%(transfer_id)s, %(from_branch)s, %(to_branch)s, %(product_id)s, %(qty)s, %(step)s, %(reason)s,
                           %(expire_s)s, %(stock_request_id)s, CASE WHEN %(step)s = 'SHIPPED' THEN now() END,
                           CASE WHEN %(step)s IN ('RECEIVED', 'CANCELLED') THEN now() END)
                   ON CONFLICT (transfer_id) DO UPDATE
                   SET status = EXCLUDED.status, reason = EXCLUDED.reason,
                       shipped_at = coalesce(transfer_snapshot.shipped_at, EXCLUDED.shipped_at),
                       finished_at = EXCLUDED.finished_at
                   WHERE (transfer_snapshot.status = 'REQUESTED' AND EXCLUDED.status <> 'REQUESTED')
                      OR (transfer_snapshot.status = 'SHIPPED' AND EXCLUDED.status = 'RECEIVED')""",
                rec.model_dump(),
            ).rowcount
    return "applied" if n else "stale"


def transfer_offset(conn) -> int:
    """Offset bắt đầu đọc topic `transfer` (tiến độ trong CSDL)."""
    r = conn.execute("SELECT next_offset FROM topic_progress WHERE topic = %s", (TRANSFER_TOPIC,)).fetchone()
    return r["next_offset"] if r else 0


def query_transfers(conn) -> list[dict]:
    """100 phiếu mới nhất cho dashboard; age_s = giây từ bước gần nhất bản sao này thấy (một đồng hồ, D-25, D-26)."""
    return conn.execute(
        """SELECT t.transfer_id, t.from_branch, t.to_branch, t.product_id,
                  coalesce(p.name, 'Mã ' || t.product_id) AS name, t.qty, t.status, t.reason, t.cancel_requested,
                  t.expire_s, t.requested_at, t.shipped_at, t.finished_at,
                  extract(epoch FROM now() - coalesce(t.finished_at, t.shipped_at, t.requested_at))::int AS age_s
           FROM transfer_snapshot t LEFT JOIN product p USING (product_id)
           ORDER BY t.requested_at DESC, t.transfer_id LIMIT 100"""
    ).fetchall()


# ---------------------------------------------------------------------------
# 7. Yêu cầu thêm hàng (vòng 12, PT-16). Chi nhánh gửi qua relay; bản sao ghép để dashboard xử lý và chỉ đưa lệnh "báo
#    không đủ hàng" của trụ sở lên topic (như huỷ phiếu), không quyết bước nào của chi nhánh.
# ---------------------------------------------------------------------------
def decline_stock_request(stock_request_id: str, send: Callable[[dict], int]) -> dict:
    """Trụ sở báo không đủ hàng (POST /api/stock-request/{id}/decline). Đọc xong (đóng kết nối) rồi mới gửi lên topic."""
    with pool.connection() as conn:
        r = conn.execute(
            """SELECT r.stock_request_id, r.branch_id, r.product_id, r.qty, r.status,
                      EXISTS (SELECT 1 FROM transfer_snapshot t WHERE t.stock_request_id = r.stock_request_id
                              AND t.status IN ('REQUESTED', 'SHIPPED')) AS busy
               FROM stock_request_snapshot r WHERE r.stock_request_id = %s""",
            (stock_request_id,),
        ).fetchone()
    if r is None:
        raise HTTPException(404, {"error": "stock_request_not_found"})
    if r["status"] != "OPEN" or r["busy"]:
        raise HTTPException(409, {"error": "stock_request_not_declinable",
                                  "status": r["status"] if r["status"] != "OPEN" else "IN_PROGRESS"})
    record = {"stock_request_id": stock_request_id, "step": "STOCK_DECLINED", "branch_id": r["branch_id"],
              "product_id": r["product_id"], "qty": r["qty"]}
    return {"node": NODE_NAME, "stock_request_id": stock_request_id, "offset": _send_transfer(record, send)}


def apply_stock_request(record: dict, offset: int) -> str:
    """Áp bản ghi yêu cầu vào stock_request_snapshot, MỘT transaction kèm tiến độ; chỉ đi tới (OPEN -> DECLINED)."""
    rec = StockRequestRecord.model_validate(record)
    with pool.connection() as conn, conn.transaction():
        conn.execute(
            """INSERT INTO topic_progress (topic, next_offset) VALUES (%s, %s)
               ON CONFLICT (topic) DO UPDATE SET next_offset = greatest(topic_progress.next_offset, EXCLUDED.next_offset)""",
            (TRANSFER_TOPIC, offset + 1),
        )
        n = conn.execute(
            """INSERT INTO stock_request_snapshot (stock_request_id, branch_id, product_id, qty, status, finished_at)
               VALUES (%(stock_request_id)s, %(branch_id)s, %(product_id)s, %(qty)s,
                       CASE WHEN %(step)s = 'STOCK_DECLINED' THEN 'DECLINED' ELSE 'OPEN' END,
                       CASE WHEN %(step)s = 'STOCK_DECLINED' THEN now() END)
               ON CONFLICT (stock_request_id) DO UPDATE SET status = EXCLUDED.status, finished_at = EXCLUDED.finished_at
               WHERE stock_request_snapshot.status = 'OPEN' AND EXCLUDED.status = 'DECLINED'""",
            rec.model_dump(),
        ).rowcount
    return "applied" if n else "stale"


def query_stock_requests(conn) -> list[dict]:
    """100 yêu cầu mới nhất cho dashboard, kèm các phiếu đáp ứng; age_s theo đồng hồ bản sao này (chỉ hiển thị)."""
    return conn.execute(
        """SELECT r.stock_request_id, r.branch_id, r.product_id, coalesce(p.name, 'Mã ' || r.product_id) AS name, r.qty,
                  r.status, r.requested_at, r.finished_at,
                  extract(epoch FROM now() - coalesce(r.finished_at, r.requested_at))::int AS age_s,
                  coalesce((SELECT json_agg(json_build_object('transfer_id', t.transfer_id, 'from_branch', t.from_branch,
                                   'qty', t.qty, 'status', t.status, 'reason', t.reason) ORDER BY t.requested_at)
                            FROM transfer_snapshot t WHERE t.stock_request_id = r.stock_request_id), '[]') AS transfers
           FROM stock_request_snapshot r LEFT JOIN product p USING (product_id)
           ORDER BY r.requested_at DESC, r.stock_request_id LIMIT 100"""
    ).fetchall()
