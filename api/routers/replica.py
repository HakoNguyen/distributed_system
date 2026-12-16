"""Endpoint của bản sao trung tâm (ROLE=replica): nhận heartbeat, phục vụ dashboard.

Nginx ở máy A chia yêu cầu cho các bản sao. Người dùng không biết mình đang được
bản sao nào phục vụ; mỗi phản hồi vẫn ghi "served_by" để lúc demo nhìn thấy được.
"""
from datetime import date
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Path as PathParam
from fastapi.responses import FileResponse

from common.config import NODE_NAME
from common.db import pool
from common.models import TRANSFER_ID, CatalogChange, HandoffAck, HandoffSale, Heartbeat, TransferRequest
from services import replica
from workers import catalog

WEB = Path(__file__).resolve().parent.parent / "web"

router = APIRouter()


@router.get("/", include_in_schema=False)
def dashboard():
    # no-cache: build lại image thì trình duyệt hỏi lại ngay, không hiện giao diện cũ lúc demo
    return FileResponse(WEB / "dashboard.html", headers={"Cache-Control": "no-cache"})


@router.get("/health")
def health():
    with pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok", "node": NODE_NAME}


@router.post("/api/heartbeat")
def heartbeat(hb: Heartbeat):
    replica.record_heartbeat(hb)
    return {"ok": True, "node": NODE_NAME}


@router.get("/api/overview")
def overview():
    """Mọi thứ dashboard cần, lấy trong MỘT lần gọi, để mỗi lần làm mới chỉ do
    đúng một bản sao trả lời (không trộn số của hai bản sao)."""
    with pool.connection() as conn:
        version = replica.catalog_version(conn)
        return {
            "served_by": NODE_NAME,
            "nodes": replica.query_nodes(conn),
            "inventory": replica.query_inventory(conn),
            "events": replica.query_events(conn),
            "digest": replica.query_digest(conn) | {"catalog": catalog.status(version)},
            # Vòng 9: danh mục, phiên bản của bản sao này, doanh thu trong ngày theo chi nhánh (từ event_log của nó)
            "catalog": replica.query_catalog(conn),
            "catalog_version": version,
            "revenue": replica.query_revenue(conn),
            # Vòng 10: phiếu điều chuyển ghép từ topic transfer, cho bảng theo dõi và D-25, D-26
            "transfers": replica.query_transfers(conn),
            # Vòng 12: yêu cầu thêm hàng của các chi nhánh
            "stock_requests": replica.query_stock_requests(conn),
        }


@router.get("/api/digest")
def digest():
    with pool.connection() as conn:
        return replica.query_digest(conn) | {"catalog": catalog.status(replica.catalog_version(conn))}


@router.put("/api/catalog/{product_id}")
def put_catalog(req: CatalogChange, product_id: int = PathParam(gt=0)):
    """Trụ sở thêm hoặc sửa một mặt hàng (vòng 9, PT-15): đưa lên topic catalog, trả phiên bản. Không ghi CSDL."""
    return replica.publish_catalog(product_id, req, catalog.send)


@router.get("/api/catalog")
def get_catalog():
    with pool.connection() as conn:
        return replica.query_catalog(conn)


@router.put("/api/transfer/{transfer_id}")
def put_transfer(req: TransferRequest, transfer_id: str = PathParam(pattern=TRANSFER_ID)):
    """Trụ sở tạo phiếu điều chuyển (vòng 10, PT-16): đưa bản ghi REQUESTED lên topic transfer. Không ghi CSDL."""
    return replica.publish_transfer(transfer_id, req, catalog.send_transfer)


@router.post("/api/transfer/{transfer_id}/cancel")
def cancel_transfer(transfer_id: str):
    """Trụ sở yêu cầu huỷ phiếu chưa xuất; CN nguồn quyết (PT-16)."""
    return replica.request_cancel(transfer_id, catalog.send_transfer)


@router.post("/api/stock-request/{stock_request_id}/decline")
def decline_stock_request(stock_request_id: str):
    """Trụ sở báo không đủ hàng cho yêu cầu của chi nhánh (vòng 12): đưa STOCK_DECLINED lên topic. Không ghi CSDL."""
    return replica.decline_stock_request(stock_request_id, catalog.send_transfer)


@router.get("/api/stock-request")
def get_stock_requests():
    with pool.connection() as conn:
        return replica.query_stock_requests(conn)


@router.get("/api/transfer")
def get_transfers():
    with pool.connection() as conn:
        return replica.query_transfers(conn)


@router.get("/api/snapshot")
def snapshot():
    """Mọi ô kèm last_movement, để bản sao khác gossip (workers/gossip.py)."""
    with pool.connection() as conn:
        return {"node": NODE_NAME, "cells": replica.query_snapshot(conn)}


@router.get("/api/views")
def views():
    """Góc nhìn của bản sao này về từng chi nhánh (ONLINE/SUSPECT/OFFLINE), để bản sao khác kết luận theo đa số (PT-13)."""
    with pool.connection() as conn:
        return replica.query_views(conn)


@router.post("/api/handoff")
def handoff(req: HandoffSale):
    """POS ghi hộ một lượt bán khi đa số kết luận chi nhánh OFFLINE (vòng 6, PT-14)."""
    return replica.store_handoff(req)


@router.get("/api/handoff")
def handoff_pending(branch_id: int):
    """Ghi hộ của một chi nhánh ở bản sao này: chi nhánh kéo về khi phục hồi, POS đọc tồn tạm tính. Chỉ đọc."""
    with pool.connection() as conn:
        return replica.query_handoff(conn, branch_id)


@router.post("/api/handoff/ack")
def handoff_ack(ack: HandoffAck):
    """Chi nhánh báo kết quả áp, sau khi đã commit. Bản sao chỉ sửa bảng của chính nó (PT-07)."""
    return {"node": NODE_NAME, "updated": replica.record_handoff_ack(ack)}


@router.get("/api/trace")
def trace(branch_id: int, movement_id: int, product_id: int):
    """Truy vết: bản sao này nhận sự kiện qua Redpanda, được vá bằng gossip/đối soát, hay chưa biết."""
    with pool.connection() as conn:
        return replica.query_trace(conn, branch_id, movement_id, product_id)


# Các endpoint rời để gọi bằng tay khi cần
@router.get("/api/nodes")
def nodes():
    with pool.connection() as conn:
        return replica.query_nodes(conn)


@router.get("/api/inventory")
def inventory():
    with pool.connection() as conn:
        return replica.query_inventory(conn)


@router.get("/api/events")
def events(limit: int = 30, move_type: Literal["SALE", "RECEIPT", "TRANSFER", "TRANSFER_OUT", "TRANSFER_IN"] | None = None):
    with pool.connection() as conn:
        return replica.query_events(conn, limit, move_type)


@router.get("/api/sales")
def sales(date_from: date, date_to: date, branch_id: int | None = None, product_id: int | None = None):
    """Biểu đồ Tổng quan: doanh thu theo ngày, mặt hàng bán chạy. Chỉ đọc."""
    with pool.connection() as conn:
        return replica.query_sales(conn, date_from, date_to, branch_id, product_id)


@router.get("/api/stats")
def stats():
    with pool.connection() as conn:
        return replica.query_stats(conn)
