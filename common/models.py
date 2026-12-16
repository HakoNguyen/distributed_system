"""Model Pydantic cho request của cả hai vai."""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, model_validator


class StockChange(BaseModel):
    """Bán hoặc nhập hàng ở chi nhánh."""
    product_id: int
    qty: int = Field(gt=0, le=1000)
    # Không bắt buộc. Nếu gửi kèm, server chỉ sửa khi version vẫn khớp
    # (khoá lạc quan); lệch thì trả 409 để client đọc lại.
    version: int | None = None
    # Không bắt buộc. Client tự sinh (vd. uuid). Gửi lại cùng request_id thì
    # server trả kết quả cũ chứ không trừ tồn lần hai.
    request_id: str | None = None


class Heartbeat(BaseModel):
    """Chi nhánh gửi tới mọi bản sao trung tâm, mỗi 5 giây."""
    branch_id: int
    branch_name: str
    node_time_ms: int  # giờ máy chi nhánh
    outbox_backlog: int = 0
    rtt_ms: int | None = None  # RTT đo được ở lần heartbeat trước
    # Địa chỉ POS của chi nhánh (BRANCH_URL), để bản sao đối soát khi mất broker (vòng 3)
    branch_url: str | None = Field(default=None, pattern=r"^https?://\S+$", max_length=200)
    # Chi nhánh đang RECOVERING: chưa nhận bán, đang áp ghi hộ (vòng 6). Không đổi ONLINE/SUSPECT/OFFLINE.
    recovering: bool = False
    # Phiên bản danh mục chi nhánh đang dùng = max(product.version) (vòng 9); dashboard báo chi nhánh dùng danh mục cũ
    catalog_version: int | None = Field(default=None, ge=0)


class MovementEvent(BaseModel):
    """Một sự kiện đọc từ Redpanda (docs/api.md mục 3). Sink kiểm trước khi áp; sai thì vào dead_letter (vòng 8)."""
    branch_id: int = Field(gt=0)
    movement_id: int = Field(gt=0)
    product_id: int = Field(gt=0)
    move_type: Literal["INIT", "SALE", "RECEIPT", "TRANSFER_OUT", "TRANSFER_IN"]
    qty_delta: int
    qty_after: int = Field(ge=0)
    node_time: datetime
    # Giá lúc bán (vòng 9, PT-15), đồng; chỉ SALE có, INIT/RECEIPT/TRANSFER_* là null
    unit_price: int | None = Field(default=None, ge=0, strict=True)
    # Bộ đếm điều chuyển của dòng tồn ngay sau biến động (vòng 10, PT-16); thiếu thì 0
    transfer_out_total: int = Field(default=0, ge=0)
    transfer_in_total: int = Field(default=0, ge=0)


class SnapshotCell(BaseModel):
    """Một ô (chi nhánh, mã hàng) nhận từ node khác qua GET /api/snapshot. Kiểm trước khi merge."""
    branch_id: int
    product_id: int
    qty_on_hand: int = Field(ge=0)
    last_movement: int = Field(gt=0)
    node_time: datetime | None = None
    # Bộ đếm điều chuyển của ô (vòng 10, PT-16): đi cùng qty_on_hand qua gossip, đối soát
    transfer_out_total: int = Field(default=0, ge=0)
    transfer_in_total: int = Field(default=0, ge=0)


class BranchView(BaseModel):
    """Góc nhìn của một bản sao khác về một chi nhánh, nhận qua GET /api/views (vòng 5, PT-13). Kiểm trước khi ghi."""
    branch_id: int
    state: Literal["ONLINE", "SUSPECT", "OFFLINE"]
    seconds_since_seen: int = Field(ge=0)


class HandoffSale(BaseModel):
    """POS ghi hộ một lượt bán lên bản sao khi chi nhánh OFFLINE (vòng 6, PT-14). Chỉ SALE."""
    branch_id: int
    product_id: int
    qty: int = Field(gt=0, le=1000)
    # Bắt buộc: POS gửi lại (lỗi mạng, chuyển bản sao) thì chỉ lưu một lần; chi nhánh áp lại không trừ hai lần
    request_id: str = Field(min_length=1, max_length=100)


class HandoffItem(BaseModel):
    """Một lượt ghi hộ PENDING chi nhánh kéo về từ GET /api/handoff. Dữ liệu từ node khác: kiểm trước khi áp."""
    handoff_id: int = Field(gt=0)
    request_id: str = Field(min_length=1, max_length=100)
    product_id: int
    qty: int = Field(gt=0, le=1000)
    # Giá bản sao chốt lúc nhận (vòng 9, PT-15): chi nhánh áp đúng giá này, không lấy giá hiện tại của mình
    unit_price: int = Field(ge=0, strict=True)


class HandoffResult(BaseModel):
    """Kết quả áp một lượt ghi hộ, chi nhánh báo sau khi đã commit."""
    handoff_id: int
    status: Literal["APPLIED", "REJECTED"]
    movement_id: int | None = None
    reason: Literal["insufficient_stock", "product_not_found"] | None = None


class HandoffAck(BaseModel):
    """Body của POST /api/handoff/ack."""
    branch_id: int
    results: list[HandoffResult]


class CatalogChange(BaseModel):
    """Body của PUT /api/catalog/{product_id} (vòng 9, PT-15): trạng thái ĐẦY ĐỦ của một mặt hàng, không phải phần thay
    đổi, để topic compacted chỉ cần giữ bản ghi mới nhất của từng mã. Tiền là số nguyên (đồng): strict, không nhận 1.5."""
    name: str = Field(min_length=1, max_length=100)
    unit: str = Field(min_length=1, max_length=20)
    price: int = Field(ge=0, le=100_000_000, strict=True)
    reorder_point: int = Field(ge=0, le=100_000, strict=True)
    active: bool = True


class CatalogRecord(CatalogChange):
    """Giá trị một thông điệp trên topic `catalog` (khoá = mã hàng). Phiên bản = offset + 1, không nằm trong JSON.
    Dữ liệu đọc từ Redpanda: kiểm trước khi áp."""
    product_id: int = Field(gt=0)


TRANSFER_ID = r"^[A-Za-z0-9_-]{1,64}$"  # dashboard sinh; dùng làm khoá topic và request_id '<id>:OUT'


class TransferRequest(BaseModel):
    """Body của PUT /api/transfer/{transfer_id} (vòng 10, PT-16): trụ sở tạo phiếu điều chuyển. Số nguyên, strict."""
    from_branch: int = Field(gt=0, strict=True)
    to_branch: int = Field(gt=0, strict=True)
    product_id: int = Field(gt=0, strict=True)
    qty: int = Field(gt=0, le=1000, strict=True)
    # Hạn xuất (giây), CN nguồn tự đếm bằng đồng hồ CSDL của nó từ lúc nhận phiếu; quá hạn chưa xuất thì tự huỷ
    expire_s: int = Field(default=600, ge=10, le=86400, strict=True)
    # Vòng 12: yêu cầu thêm hàng mà phiếu đáp ứng (NULL = trụ sở tự tạo)
    stock_request_id: str | None = Field(default=None, pattern=TRANSFER_ID)

    @model_validator(mode="after")
    def _two_branches(self):
        if self.from_branch == self.to_branch:
            raise ValueError("CN nguồn và CN đích phải khác nhau")
        return self


class TransferRecord(TransferRequest):
    """Giá trị một thông điệp trên topic `transfer` (khoá = transfer_id): một BƯỚC của phiếu, không phải trạng thái đầy
    đủ (topic không compact). Dữ liệu đọc từ Redpanda: kiểm trước khi áp."""
    transfer_id: str = Field(pattern=TRANSFER_ID)
    step: Literal["REQUESTED", "CANCEL_REQUESTED", "SHIPPED", "CANCELLED", "RECEIVED"]
    reason: Literal["cancelled", "expired", "rejected"] | None = None


class StockRequestCreate(BaseModel):
    """Body của POST /api/stock-request (vòng 12): chi nhánh xin trụ sở thêm hàng; trụ sở chọn nơi chuyển."""
    stock_request_id: str = Field(pattern=TRANSFER_ID)   # POS sinh, gửi lại cùng mã không tạo yêu cầu thứ hai
    product_id: int = Field(gt=0, strict=True)
    qty: int = Field(gt=0, le=1000, strict=True)


class StockRequestRecord(StockRequestCreate):
    """Bản ghi yêu cầu thêm hàng trên topic `transfer` (khoá = stock_request_id, vòng 12). Dữ liệu đọc từ Redpanda: kiểm
    trước khi áp."""
    step: Literal["STOCK_REQUESTED", "STOCK_DECLINED"]
    branch_id: int = Field(gt=0, strict=True)
