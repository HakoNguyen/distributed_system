"""Đồng hồ chi nhánh lệch lớn (vòng 8): node_time chỉ để hiển thị (PT-05), không được làm truy vấn dashboard tràn số.
Trước vòng 8, clock_offset_ms và lag_ms ép ::int nên lệch quá ~24 ngày (2^31 ms) thì /api/nodes, /api/events lỗi."""
import time
from datetime import datetime, timedelta, timezone

import pytest
from fixtures import event

from services.replica import apply_event

DAY_MS = 86_400_000


@pytest.mark.parametrize("days", [30, -30])
def test_large_clock_skew_does_not_overflow(db, replica_client, days):
    """PT-05: heartbeat từ chi nhánh có đồng hồ lệch ±30 ngày: /api/nodes trả 200, clock_offset_ms đúng cỡ lệch."""
    r = replica_client.post("/api/heartbeat", json={
        "branch_id": 2, "branch_name": "CN2", "node_time_ms": int(time.time() * 1000) + days * DAY_MS})
    assert r.status_code == 200

    r = replica_client.get("/api/nodes")
    assert r.status_code == 200
    offset = r.json()[0]["clock_offset_ms"]
    assert abs(offset - days * DAY_MS) < 60_000


def test_events_from_skewed_branch_clock_list_fine(db, replica_client):
    """PT-05: sự kiện mang node_time cách 30 ngày: /api/events, /api/overview trả 200, lag_ms đúng cỡ lệch."""
    old = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    apply_event(event(7, qty_after=40) | {"node_time": old})

    r = replica_client.get("/api/events")
    assert r.status_code == 200
    assert abs(r.json()[0]["lag_ms"] - 30 * DAY_MS) < 60_000
    assert replica_client.get("/api/overview").status_code == 200
