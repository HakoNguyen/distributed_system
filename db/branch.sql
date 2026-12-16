-- =====================================================================
-- Lược đồ của MỘT node chi nhánh.
-- Node này chỉ chứa tồn kho của chính nó và không biết gì về chi nhánh
-- khác. Đó là "mảnh dữ liệu" của nó.
-- =====================================================================

-- Tồn kho hiện tại. Mỗi dòng = một mã hàng tại chi nhánh này.
CREATE TABLE inventory (
    product_id  INT         PRIMARY KEY REFERENCES product,
    branch_id   INT         NOT NULL,
    qty_on_hand INT         NOT NULL CHECK (qty_on_hand >= 0),  -- không bao giờ âm
    version     INT         NOT NULL DEFAULT 1,  -- tăng mỗi lần sửa, để phát hiện xung đột
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Điều chuyển (vòng 10, PT-16): tổng đã xuất / đã nhận, tích luỹ, đổi CÙNG transaction với qty_on_hand. Đi theo mọi
    -- sự kiện và snapshot; trung tâm tính "đang đi đường" = Σ out − Σ in của mọi chi nhánh, nên tổng chuỗi bảo toàn.
    transfer_out_total INT NOT NULL DEFAULT 0 CHECK (transfer_out_total >= 0),
    transfer_in_total  INT NOT NULL DEFAULT 0 CHECK (transfer_in_total >= 0)
);

-- Sổ cái biến động: CHỈ GHI THÊM, không sửa, không xoá.
-- Mỗi lần bán / nhập là một dòng. movement_id tăng dần trong node này,
-- nên cặp (branch_id, movement_id) cho biết thứ tự sự kiện mà không cần
-- tin vào đồng hồ.
CREATE TABLE stock_movement (
    movement_id BIGSERIAL   PRIMARY KEY,
    product_id  INT         NOT NULL REFERENCES product,
    move_type   TEXT        NOT NULL CHECK (move_type IN ('INIT', 'SALE', 'RECEIPT', 'TRANSFER_OUT', 'TRANSFER_IN')),
    qty_delta   INT         NOT NULL,   -- âm khi bán, dương khi nhập
    qty_after   INT         NOT NULL,   -- tồn ngay sau biến động này
    request_id  TEXT        UNIQUE,     -- mã yêu cầu từ client: gửi lại không bị trừ hai lần
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),  -- giờ theo đồng hồ CỦA NODE NÀY
    -- Giá bán TẠI THỜI ĐIỂM BÁN (vòng 9, PT-15), đồng; chỉ SALE có. Đổi giá sau không sửa dòng này.
    unit_price  INT         CHECK (unit_price >= 0),
    CHECK ((move_type = 'SALE') = (unit_price IS NOT NULL))
);

-- Outbox = hộp thư đi. Được ghi CÙNG transaction với nghiệp vụ; sau đó
-- relay mới đọc ra và gửi lên Redpanda. sent_at IS NULL = chưa gửi.
CREATE TABLE outbox (
    event_id   BIGINT      PRIMARY KEY REFERENCES stock_movement (movement_id),
    payload    JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at    TIMESTAMPTZ
);

-- Chỉ mục riêng cho các dòng chưa gửi, để relay quét nhanh dù outbox dài.
CREATE INDEX outbox_unsent ON outbox (event_id) WHERE sent_at IS NULL;

-- Trạng thái gửi của relay, hiện lên POS ("Gửi lên Redpanda: lỗi từ HH:MM:SS"). Đúng một dòng.
CREATE TABLE relay_status (
    id            INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_ok_at    TIMESTAMPTZ,  -- lần cuối Redpanda xác nhận cả một lô
    failing_since TIMESTAMPTZ,  -- lần lỗi đầu tiên của đợt lỗi hiện tại; NULL = đang gửi được
    last_error    TEXT          -- lỗi gần nhất
);
INSERT INTO relay_status (id) VALUES (1);

-- Lượt ghi hộ chi nhánh đã TỪ CHỐI lúc tự kéo về áp (vòng 6, PT-14): không đủ tồn thật hoặc không có mã hàng.
-- Quyết định đã chốt: kéo lại lượt đó (ack bị mất) thì vẫn REJECTED, kể cả khi tồn đã tăng.
-- Lượt áp được không cần bảng riêng: nằm trong stock_movement theo request_id.
CREATE TABLE handoff_rejected (
    request_id  TEXT        PRIMARY KEY,
    product_id  INT         NOT NULL,
    qty         INT         NOT NULL,
    reason      TEXT        NOT NULL CHECK (reason IN ('insufficient_stock', 'product_not_found')),
    qty_on_hand INT,                                -- tồn lúc từ chối (NULL nếu không có mã hàng)
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Phiếu điều chuyển liên quan chi nhánh này (vòng 10, PT-16, Saga biên đạo). Chi nhánh là CN nguồn (quyết xuất hoặc huỷ)
-- hoặc CN đích (quyết nhận). Bảng này cũng là OUTBOX của các bước chi nhánh làm: published_at IS NULL = bước hiện tại
-- (status) chưa gửi lên topic `transfer`; relay gửi rồi mới đánh dấu (PT-03).
CREATE TABLE transfer (
    transfer_id  TEXT        PRIMARY KEY,
    from_branch  INT         NOT NULL,
    to_branch    INT         NOT NULL CHECK (to_branch <> from_branch),
    product_id   INT         NOT NULL,   -- không khoá ngoại: CN đích có thể nhận phiếu trước bản ghi danh mục của mã mới
    qty          INT         NOT NULL CHECK (qty BETWEEN 1 AND 1000),
    -- Chỉ đi tới: REQUESTED -> SHIPPED -> RECEIVED; REQUESTED -> CANCELLED (huỷ hoặc quá hạn trước khi xuất)
    status       TEXT        NOT NULL CHECK (status IN ('REQUESTED', 'SHIPPED', 'RECEIVED', 'CANCELLED')),
    reason       TEXT        CHECK (reason IN ('cancelled', 'expired', 'rejected')),  -- rejected: CN nguồn từ chối (vòng 12)
    expire_s     INT         NOT NULL CHECK (expire_s BETWEEN 10 AND 86400),
    seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),  -- giờ CSDL NÀY lúc nhận phiếu: mốc đếm quá hạn (chỉ đo thời gian chờ)
    movement_id  BIGINT,                              -- TRANSFER_OUT (CN nguồn) hoặc TRANSFER_IN (CN đích)
    published_at TIMESTAMPTZ,                         -- NULL = bước của chi nhánh này chưa lên topic
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    stock_request_id TEXT                             -- yêu cầu thêm hàng mà phiếu đáp ứng (vòng 12); NULL = trụ sở tự tạo
);
CREATE INDEX transfer_unpublished ON transfer (transfer_id) WHERE published_at IS NULL;

-- Yêu cầu thêm hàng chi nhánh này gửi trụ sở (vòng 12, PT-16). Cũng là OUTBOX của bước gửi: published_at IS NULL =
-- STOCK_REQUESTED chưa lên topic `transfer`. Trạng thái chỉ đi tới: OPEN -> DECLINED (trụ sở báo không đủ hàng).
CREATE TABLE stock_request (
    stock_request_id TEXT        PRIMARY KEY,            -- POS sinh
    product_id       INT         NOT NULL,
    qty              INT         NOT NULL CHECK (qty BETWEEN 1 AND 1000),
    status           TEXT        NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'DECLINED')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at     TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Tiến độ đọc topic của consumer (vòng 10; hiện chỉ `transfer`), ghi CÙNG transaction với lần áp: mất kết nối giữa
-- chừng thì đọc lại đúng chỗ, áp lại lũy đẳng. IF NOT EXISTS: CSDL test chứa cả schema chi nhánh và bản sao.
CREATE TABLE IF NOT EXISTS topic_progress (
    topic       TEXT   PRIMARY KEY,
    next_offset BIGINT NOT NULL
);
