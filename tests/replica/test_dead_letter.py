"""Thông điệp hỏng trên Redpanda (vòng 8, PT-06): ghi vào dead_letter rồi commit qua, sink không chết; lỗi CSDL tạm
thời thì ném ra để sink đọc lại đúng offset đó, không vào dead_letter."""
import psycopg
import pytest
from fixtures import count, dead_letters, one_row, raw_event, snapshot_cell
from psycopg_pool import PoolTimeout

from services import replica


def test_invalid_json_goes_to_dead_letter(db):
    """PT-06: JSON lỗi vào dead_letter kèm phân hoạch, offset, nội dung thô; không áp gì."""
    assert replica.handle_message(b'{"branch_id": 2, ', 1, 42) == "dead_letter"

    [row] = dead_letters()
    assert (row["kafka_partition"], row["kafka_offset"], row["raw"], row["reason"]) == \
        (1, 42, b'{"branch_id": 2, ', "invalid_json")
    assert row["error"]
    assert count("event_log") == 0 and count("inventory_snapshot") == 0
    assert one_row("sink_stats")["processed"] == 0


def test_missing_field_goes_to_dead_letter(db):
    """PT-06: thiếu trường thì invalid_event, lỗi ghi rõ tên trường thiếu."""
    assert replica.handle_message(raw_event(drop="qty_after"), 0, 5) == "dead_letter"

    [row] = dead_letters()
    assert row["reason"] == "invalid_event"
    assert "qty_after" in row["error"]
    assert count("event_log") == 0


@pytest.mark.parametrize("raw", [
    raw_event(qty_delta="abc"),          # sai kiểu
    raw_event(move_type="FOO"),          # ngoài miền
    raw_event(node_time="hôm qua"),      # không phải thời điểm
    raw_event(product_id=0),             # khoá phải dương
    b"[1, 2]",                           # JSON nhưng không phải object
    b"null",
    b'"chuoi"',
], ids=["qty_delta_str", "move_type_foo", "node_time_text", "product_0", "array", "null", "string"])
def test_wrong_type_goes_to_dead_letter(db, raw):
    """PT-06: sai kiểu, giá trị ngoài miền, JSON không phải object: vào dead_letter, không áp gì."""
    assert replica.handle_message(raw, 2, 9) == "dead_letter"

    [row] = dead_letters()
    assert row["reason"] in ("invalid_json", "invalid_event")
    assert row["raw"] == raw
    assert count("event_log") == 0


def test_db_rejection_goes_to_dead_letter(db):
    """PT-06: CSDL từ chối vĩnh viễn (qty_delta vượt kiểu INT của cột: DataError) thì apply_error; transaction áp đã
    rollback nên event_log không có dòng. Vòng 9: mã hàng chưa có trong product không còn là lỗi (bỏ khoá ngoại)."""
    assert replica.handle_message(raw_event(qty_delta=2**40), 0, 7) == "dead_letter"

    [row] = dead_letters()
    assert row["reason"] == "apply_error"
    assert count("event_log") == 0 and count("inventory_snapshot") == 0


def test_redelivered_bad_message_stored_once(db):
    """PT-04, PT-06: sink chết giữa ghi dead_letter và commit offset thì nhận lại cùng thông điệp: chỉ lưu một lần."""
    assert replica.handle_message(b"{bad", 1, 3) == "dead_letter"
    assert replica.handle_message(b"{bad", 1, 3) == "dead_letter"

    assert count("dead_letter") == 1


def test_valid_message_still_applied(db):
    """PT-04, PT-06: thông điệp đúng vẫn áp như cũ, nhận lại thì là bản trùng; dead_letter trống."""
    assert replica.handle_message(raw_event(), 0, 1) == "new"
    assert replica.handle_message(raw_event(), 0, 1) == "duplicate"

    assert snapshot_cell(2, 1) == {"qty_on_hand": 40, "last_movement": 7}
    assert count("dead_letter") == 0


@pytest.mark.parametrize("error", [psycopg.OperationalError("mất kết nối"), PoolTimeout("pool hết chờ"),
                                   psycopg.InterfaceError("kết nối đã đóng")],
                         ids=["operational", "pool_timeout", "interface"])
def test_transient_db_error_is_raised_not_dead_lettered(db, monkeypatch, error):
    """PT-06: lỗi CSDL tạm thời không phải lỗi của thông điệp: ném ra để sink không commit và đọc lại đúng offset đó;
    không vào dead_letter."""
    def broken(*args, **kwargs):
        raise error
    monkeypatch.setattr(replica, "apply_event", broken)

    with pytest.raises(type(error)):
        replica.handle_message(raw_event(), 0, 1)

    assert count("dead_letter") == 0


def test_code_error_is_raised_not_dead_lettered(db, monkeypatch):
    """PT-06: lỗi code (ProgrammingError) làm sink chết như trước, không nuốt thông điệp vào dead_letter."""
    def broken(*args, **kwargs):
        raise psycopg.ProgrammingError("lỗi code")
    monkeypatch.setattr(replica, "apply_event", broken)

    with pytest.raises(psycopg.ProgrammingError):
        replica.handle_message(raw_event(), 0, 1)

    assert count("dead_letter") == 0


def test_raw_with_nul_and_broken_utf8_is_stored(db):
    """PT-06: nội dung thô có byte NUL, UTF-8 hỏng vẫn ghi được (raw là BYTEA), sink không kẹt ở bước ghi dead_letter."""
    raw = b'{"a": "\x00\xff\xfe"}'
    assert replica.handle_message(raw, 0, 11) == "dead_letter"

    assert dead_letters()[0]["raw"] == raw


def test_stats_and_digest_expose_dead_letters(db, replica_client):
    """PT-06: /api/stats và digest có số thông điệp hỏng và lần cuối, cho dashboard (D-22)."""
    assert replica_client.get("/api/stats").json()["dead_letters"] == 0
    assert replica_client.get("/api/stats").json()["last_dead_letter_at"] is None

    replica.handle_message(b"{bad", 0, 1)
    replica.handle_message(raw_event(drop="node_time"), 0, 2)

    stats = replica_client.get("/api/stats").json()
    assert stats["dead_letters"] == 2
    assert stats["last_dead_letter_at"] is not None
    assert replica_client.get("/api/digest").json()["dead_letters"] == 2
