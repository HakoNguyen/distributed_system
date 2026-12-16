"""Danh mục và giá (vòng 9, PT-15): topic compacted `catalog` là nguồn ghi duy nhất.

- `catalog_loop`: luồng nền trong MỌI branch_api và replica_api (api/main.py khởi động). Đọc phân hoạch 0 bằng `assign`
  từ offset = max(product.version) lấy trong CSDL (tiến độ nằm trong CSDL, không commit offset của consumer group: chi
  nhánh mất dữ liệu về phiên bản 0 và tự đọc lại topic từ đầu). Mỗi thông điệp gọi services.<role>.apply_catalog với
  version = offset + 1; áp lũy đẳng nên đọc lại không sao. Lỗi CSDL thì đọc lại từ phiên bản trong CSDL, không bỏ sót.
- `send`: replica_api gọi khi nhận PUT /api/catalog/{id}; chờ broker xác nhận (acks=all), trả offset. Ngoài mọi
  transaction.
Mỗi BROKER_CHECK_EVERY_S giây hỏi watermark để biết còn đọc được broker: `state` hiện ở /api/status (chi nhánh, P-12)
và digest (bản sao, D-24). Không nằm trên đường bán hàng (PT-01): quầy bán theo danh mục đang có trong CSDL.

Vòng 10 (PT-16): cùng consumer đọc thêm phân hoạch 0 của topic `transfer` từ `topic_progress` trong CSDL, mỗi bản ghi gọi
services.<role>.apply_transfer(record, offset); chi nhánh gọi `expire_transfers` mỗi BROKER_CHECK_EVERY_S giây, kể cả
khi mất broker (đếm hạn bằng đồng hồ CSDL của chính nó). `send_transfer`: replica_api gọi khi trụ sở tạo, huỷ phiếu.
"""
import json
import threading
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from common.config import BRANCH_ID, BROKER_CHECK_EVERY_S, CATALOG_TOPIC, KAFKA_BROKERS, NODE_NAME, ROLE, TRANSFER_TOPIC
from common.db import pool
from services import branch, replica

TAG = f"[catalog {'cn' + str(BRANCH_ID) if ROLE == 'branch' else NODE_NAME}]"
# Lần hỏi broker gần nhất (trong bộ nhớ tiến trình): failing_since giữ mốc lỗi đầu tiên của đợt lỗi hiện tại
state: dict = {"last_ok_at": None, "failing_since": None, "last_error": None}
_producer: Producer | None = None
_producer_lock = threading.Lock()


def status(version: int) -> dict:
    return {"version": version, **state}


def _version() -> int:
    if ROLE == "branch":
        return branch.catalog_version()
    with pool.connection() as conn:
        return replica.catalog_version(conn)


def _transfer_offset() -> int:
    if ROLE == "branch":
        return branch.transfer_offset()
    with pool.connection() as conn:
        return replica.transfer_offset(conn)


def _apply(topic: str, record: dict, offset: int) -> str:
    svc = branch if ROLE == "branch" else replica
    if topic == TRANSFER_TOPIC:
        if not isinstance(record, dict):
            raise ValueError("bản ghi không phải object")
        # Vòng 12: cùng topic có yêu cầu thêm hàng, phân biệt bằng step STOCK_*
        if str(record.get("step", "")).startswith("STOCK_"):
            return svc.apply_stock_request(record, offset)
        return svc.apply_transfer(record, offset)
    return svc.apply_catalog(record, offset + 1)


def send(record: dict) -> int:
    """Đưa một bản ghi lên topic `catalog`, chờ xác nhận; trả offset. Ném lỗi nếu broker không xác nhận trong 8 giây."""
    return _produce(CATALOG_TOPIC, str(record["product_id"]), record)


def send_transfer(record: dict) -> int:
    """Đưa một bước phiếu điều chuyển (tạo, yêu cầu huỷ) hoặc lệnh báo không đủ hàng (vòng 12) lên topic `transfer`,
    khoá = transfer_id hoặc stock_request_id; trả offset (vòng 10)."""
    return _produce(TRANSFER_TOPIC, record.get("transfer_id") or record["stock_request_id"], record)


def _produce(topic: str, key: str, record: dict) -> int:
    global _producer
    with _producer_lock:
        if _producer is None:
            _producer = Producer({
                "bootstrap.servers": KAFKA_BROKERS,
                "client.id": f"catalog-{NODE_NAME}",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 8000,
                "topic.metadata.refresh.interval.ms": 5000,
                "socket.timeout.ms": 10000,
            })
        producer = _producer
    out: dict = {}

    def on_delivery(err, msg):
        out.update(err=err, offset=None if err else msg.offset())

    producer.produce(topic, key=key, value=json.dumps(record, ensure_ascii=False).encode(), on_delivery=on_delivery)
    producer.flush(12)
    if out.get("err") is not None or out.get("offset") is None:
        if out.get("err") is not None and out["err"].fatal():  # producer idempotent hỏng hẳn: lần sau tạo mới
            with _producer_lock:
                _producer = None
        raise RuntimeError(out.get("err") or "broker chưa xác nhận")
    return out["offset"]


def _check(consumer: Consumer) -> None:
    now = datetime.now(timezone.utc)
    try:
        for topic in (CATALOG_TOPIC, TRANSFER_TOPIC):
            if consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=3, cached=False) is None:
                raise RuntimeError(f"không hỏi được watermark topic {topic}")
        if state["failing_since"]:
            print(f"{TAG} Đọc lại được topic {CATALOG_TOPIC}, {TRANSFER_TOPIC}")
        state.update(last_ok_at=now, failing_since=None, last_error=None)
    except Exception as e:
        if not state["failing_since"]:
            print(f"{TAG} Không đọc được topic {CATALOG_TOPIC}, {TRANSFER_TOPIC} ({e}); bán tiếp theo danh mục đang có")
        state.update(failing_since=state["failing_since"] or now, last_error=f"{type(e).__name__}: {e}"[:200])


def catalog_loop() -> None:
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        # librdkafka bắt buộc có group.id; không commit nên group không giữ gì (tiến độ nằm trong CSDL)
        "group.id": f"catalog-cn{BRANCH_ID}" if ROLE == "branch" else f"catalog-{NODE_NAME}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",   # offset ngoài khoảng (topic tạo lại) thì đọc lại từ đầu
        "topic.metadata.refresh.interval.ms": 5000,
        "socket.timeout.ms": 10000,
    })
    assigned, next_check = False, 0.0
    while True:
        try:
            if not assigned:
                start, tstart = _version(), _transfer_offset()
                consumer.assign([TopicPartition(CATALOG_TOPIC, 0, start), TopicPartition(TRANSFER_TOPIC, 0, tstart)])
                assigned = True
                print(f"{TAG} Đọc topic {CATALOG_TOPIC} từ offset {start}, {TRANSFER_TOPIC} từ offset {tstart}")
            if time.monotonic() >= next_check:
                _check(consumer)
                if ROLE == "branch" and (n := branch.expire_transfers()):
                    print(f"{TAG} Tự huỷ {n} phiếu điều chuyển quá hạn chưa xuất")
                next_check = time.monotonic() + BROKER_CHECK_EVERY_S
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    state["last_error"] = str(msg.error())[:200]
                continue
            try:
                result = _apply(msg.topic(), json.loads(msg.value()), msg.offset())
            except ValueError as e:  # bản ghi hỏng (JSON lỗi, sai model): bỏ qua, đọc tiếp
                print(f"{TAG} BỎ bản ghi hỏng {msg.topic()} offset {msg.offset()} ({e})"[:300])
                continue
            if result == "applied":
                key = msg.key().decode() if msg.key() else "?"
                print(f"{TAG} Áp {msg.topic()} {key} offset {msg.offset()}")
        except Exception as e:  # CSDL lỗi giữa chừng: đọc lại từ phiên bản trong CSDL (áp lại lũy đẳng), không bỏ sót
            print(f"{TAG} Lỗi ({type(e).__name__}: {e}); đọc lại sau 1 giây"[:300])
            assigned = False
            time.sleep(1)


def start() -> None:
    threading.Thread(target=catalog_loop, daemon=True).start()
