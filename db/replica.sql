-- =====================================================================
-- Lược đồ của MỘT BẢN SAO TRUNG TÂM. Mỗi máy chạy một bản sao như vậy.
-- Bản sao KHÔNG giữ bản chính của tồn kho. Nó chỉ giữ một bảng tổng hợp
-- (snapshot) dựng lại từ các sự kiện chi nhánh gửi lên, qua Redpanda.
-- Chân lý về tồn kho của chi nhánh nào thì nằm ở chính chi nhánh đó.
-- =====================================================================

-- Trạng thái từng node, cập nhật mỗi lần nhận heartbeat.
CREATE TABLE node_status (
    branch_id      INT         PRIMARY KEY,
    branch_name    TEXT        NOT NULL,
    last_seen      TIMESTAMPTZ NOT NULL,  -- giờ CỦA TRUNG TÂM lúc nhận heartbeat
    node_time      TIMESTAMPTZ NOT NULL,  -- giờ CỦA CHI NHÁNH ghi trong heartbeat
    outbox_backlog INT         NOT NULL DEFAULT 0, -- số sự kiện chi nhánh chưa gửi được
    rtt_ms         INT,                            -- thời gian một vòng heartbeat, đo ở chi nhánh
    branch_url     TEXT,                           -- địa chỉ POS chi nhánh tự báo; đối soát gọi <branch_url>/api/snapshot
    recovering     BOOLEAN     NOT NULL DEFAULT false, -- chi nhánh tự báo đang RECOVERING (vòng 6); không đổi state, verdict
    catalog_version BIGINT                          -- phiên bản danh mục chi nhánh đang dùng, theo heartbeat (vòng 9)
);

-- Bảng tổng hợp tồn kho toàn chuỗi. Mỗi dòng = một mã hàng ở một chi nhánh.
-- Vòng 9: KHÔNG có khoá ngoại tới product. Lượt bán mặt hàng mới (topic inventory.movement) có thể tới trước bản ghi
-- danh mục của nó (topic catalog): giữ ô, tên hiện khi danh mục tới; không để lượt đó vào dead_letter.
CREATE TABLE inventory_snapshot (
    branch_id     INT         NOT NULL,
    product_id    INT         NOT NULL,
    qty_on_hand   INT         NOT NULL,
    last_movement BIGINT      NOT NULL,  -- movement_id mới nhất đã áp vào dòng này
    node_time     TIMESTAMPTZ,           -- giờ chi nhánh ghi nhận biến động đó
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),  -- giờ trung tâm cập nhật
    -- Kênh đã ghi giá trị hiện tại của ô: kafka (sink), gossip (bản sao khác), reconcile (đối soát với
    -- chi nhánh). Không nằm trong dấu vân tay: cùng số mà khác nguồn vẫn là khớp.
    source        TEXT        NOT NULL DEFAULT 'kafka' CHECK (source IN ('kafka', 'gossip', 'reconcile')),
    -- Bộ đếm điều chuyển của ô (vòng 10, PT-16), cùng thời điểm với qty_on_hand, merge cùng ô theo last_movement.
    -- Đang đi đường của một mã = Σ out − Σ in. Không nằm trong dấu vân tay.
    transfer_out_total INT    NOT NULL DEFAULT 0,
    transfer_in_total  INT    NOT NULL DEFAULT 0,
    PRIMARY KEY (branch_id, product_id)
);

-- Nhật ký mọi sự kiện đã nhận. Khoá chính (branch_id, movement_id)
-- chính là cơ chế chống trùng: nhận lại lần hai thì INSERT không vào.
CREATE TABLE event_log (
    branch_id       INT         NOT NULL,
    movement_id     BIGINT      NOT NULL,
    product_id      INT         NOT NULL,
    move_type       TEXT        NOT NULL,
    qty_delta       INT         NOT NULL,
    qty_after       INT         NOT NULL,
    node_time       TIMESTAMPTZ NOT NULL,             -- giờ chi nhánh tạo sự kiện
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(), -- giờ trung tâm nhận được
    kafka_partition INT,
    kafka_offset    BIGINT,
    kafka_ts        TIMESTAMPTZ,  -- timestamp Kafka (topic LogAppendTime: giờ broker leader ghi), để truy vết
    unit_price      INT,          -- giá lúc bán (vòng 9), chỉ SALE; doanh thu = Σ(-qty_delta × unit_price)
    PRIMARY KEY (branch_id, movement_id)
);
CREATE INDEX event_log_recent ON event_log (received_at DESC);

-- Bộ đếm của sink và trạng thái đường đọc Redpanda, hiện lên dashboard.
CREATE TABLE sink_stats (
    id            INT    PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    processed     BIGINT NOT NULL DEFAULT 0,  -- sự kiện mới đã áp vào snapshot
    duplicates    BIGINT NOT NULL DEFAULT 0,  -- sự kiện trùng đã bỏ qua
    last_event_at TIMESTAMPTZ,
    -- Sink tự kiểm broker mỗi 5 giây (workers/sink.py)
    broker_ok         BOOLEAN,      -- NULL = chưa kiểm lần nào
    broker_lost_at    TIMESTAMPTZ,  -- lần lỗi đầu tiên của đợt mất broker hiện tại; NULL = đang đọc được
    lag               BIGINT,       -- số sự kiện trên Redpanda bản sao này chưa áp (đo lần được gần nhất)
    broker_checked_at TIMESTAMPTZ,  -- lần kiểm gần nhất; cũ quá nghĩa là chính sink đã dừng
    brokers_up        INT[]         -- mã broker còn sống theo metadata lần kiểm gần nhất; NULL = không hỏi được
);
INSERT INTO sink_stats (id) VALUES (1);

-- Lần trao đổi trực tiếp cuối với từng nơi (vòng 3): bản sao khác (gossip, peer = 'A') hoặc chi nhánh
-- (đối soát khi mất broker, peer = 'CN2'). Dòng tạo ở lần trao đổi đầu tiên.
CREATE TABLE sync_peer (
    peer          TEXT        PRIMARY KEY,
    channel       TEXT        NOT NULL CHECK (channel IN ('gossip', 'reconcile')),
    last_ok_at    TIMESTAMPTZ,                     -- lần cuối gọi được và merge xong
    failing_since TIMESTAMPTZ,                     -- lỗi đầu tiên của đợt lỗi hiện tại; NULL = đang gọi được
    last_error    TEXT,
    cells_patched BIGINT      NOT NULL DEFAULT 0   -- tổng số ô đã vá nhờ nơi này (chỉ ô thật sự thiếu)
);

-- Góc nhìn của bản sao KHÁC về từng chi nhánh (vòng 5, PT-13), kéo qua GET /api/views mỗi 5 giây.
-- Góc nhìn của chính bản sao này không lưu: tính từ node_status. Cũ quá 15 giây (received_at) thì bỏ.
CREATE TABLE peer_view (
    peer               TEXT        NOT NULL,   -- tên bản sao đã đánh giá: 'A'
    branch_id          INT         NOT NULL,
    state              TEXT        NOT NULL CHECK (state IN ('ONLINE', 'SUSPECT', 'OFFLINE')),
    seconds_since_seen INT         NOT NULL,   -- tuổi heartbeat theo đồng hồ của peer, chỉ để hiển thị
    received_at        TIMESTAMPTZ NOT NULL DEFAULT now(),  -- giờ bản sao NÀY nhận góc nhìn
    PRIMARY KEY (peer, branch_id)
);

-- Lượt bán GHI HỘ cho chi nhánh đang OFFLINE (vòng 6, PT-14). POS gửi lên khi kết luận đa số là OFFLINE; chi nhánh
-- khởi động lại tự kéo về áp (bản sao không ghi vào CSDL chi nhánh, PT-07) rồi báo kết quả để đổi status.
-- handoff_id = thứ tự nhận ở bản sao này, là thứ tự áp (không dùng created_at: đồng hồ, PT-05).
CREATE TABLE handoff (
    handoff_id  BIGSERIAL   PRIMARY KEY,
    branch_id   INT         NOT NULL,
    request_id  TEXT        NOT NULL,
    product_id  INT         NOT NULL,
    qty         INT         NOT NULL CHECK (qty BETWEEN 1 AND 1000),
    unit_price  INT         NOT NULL CHECK (unit_price >= 0),  -- giá bản sao chốt lúc nhận (vòng 9); chi nhánh áp đúng giá này
    status      TEXT        NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'APPLIED', 'REJECTED')),
    movement_id BIGINT,                              -- APPLIED: biến động chi nhánh tạo ra
    reason      TEXT,                                -- REJECTED: insufficient_stock, product_not_found
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),  -- giờ bản sao nhận, chỉ để hiển thị
    decided_at  TIMESTAMPTZ,                         -- lúc chi nhánh báo kết quả
    UNIQUE (branch_id, request_id)                   -- POS gửi lại cùng request_id: chỉ lưu một lần
);
CREATE INDEX handoff_pending ON handoff (branch_id, handoff_id) WHERE status = 'PENDING';

-- Thông điệp hỏng đọc từ Redpanda (vòng 8, PT-06): JSON lỗi, thiếu trường, sai kiểu, hoặc CSDL từ chối vĩnh viễn.
-- Sink ghi vào đây rồi mới commit offset qua, để một thông điệp hỏng không làm sink chết và kẹt mãi ở offset đó.
-- Lỗi CSDL tạm thời (mất kết nối) KHÔNG vào đây: sink đọc lại đúng offset đó. Không có lệnh phát lại.
CREATE TABLE dead_letter (
    dead_letter_id  BIGSERIAL   PRIMARY KEY,
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    raw             BYTEA,                 -- nội dung thô (BYTEA: TEXT không nhận byte NUL, UTF-8 hỏng)
    reason          TEXT        NOT NULL CHECK (reason IN ('invalid_json', 'invalid_event', 'apply_error')),
    error           TEXT,                  -- chi tiết lỗi, tối đa 500 ký tự
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (kafka_partition, kafka_offset) -- nhận lại cùng thông điệp (chưa kịp commit) chỉ lưu một lần
);

-- Phiếu điều chuyển ghép từ topic `transfer` (vòng 10, PT-16), cho dashboard theo dõi. Bản sao KHÔNG quyết bước nào
-- (CN nguồn quyết xuất/huỷ, CN đích quyết nhận); trạng thái chỉ đi tới. Mốc thời gian là giờ bản sao NÀY nhận bản ghi
-- bước đó: chỉ để hiển thị và đếm thời gian chờ (D-25, D-26), không so thứ tự.
CREATE TABLE transfer_snapshot (
    transfer_id      TEXT        PRIMARY KEY,
    from_branch      INT         NOT NULL,
    to_branch        INT         NOT NULL,
    product_id       INT         NOT NULL,
    qty              INT         NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('REQUESTED', 'SHIPPED', 'RECEIVED', 'CANCELLED')),
    reason           TEXT        CHECK (reason IN ('cancelled', 'expired', 'rejected')),
    cancel_requested BOOLEAN     NOT NULL DEFAULT false,  -- đã thấy lệnh huỷ trên topic khi phiếu còn REQUESTED
    expire_s         INT         NOT NULL,
    requested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    shipped_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,                         -- RECEIVED hoặc CANCELLED
    stock_request_id TEXT                                 -- yêu cầu thêm hàng mà phiếu đáp ứng (vòng 12)
);

-- Yêu cầu thêm hàng của các chi nhánh ghép từ topic `transfer` (vòng 12), cho dashboard. Chỉ đi tới: OPEN -> DECLINED.
-- Tên khác bảng `stock_request` của chi nhánh: CSDL test chứa cả hai schema.
CREATE TABLE stock_request_snapshot (
    stock_request_id TEXT        PRIMARY KEY,
    branch_id        INT         NOT NULL,
    product_id       INT         NOT NULL,
    qty              INT         NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('OPEN', 'DECLINED')),
    requested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),  -- giờ bản sao NÀY nhận (chỉ hiển thị)
    finished_at      TIMESTAMPTZ
);

-- Tiến độ đọc topic (vòng 10): như ở CSDL chi nhánh. IF NOT EXISTS: CSDL test chứa cả hai schema.
CREATE TABLE IF NOT EXISTS topic_progress (
    topic       TEXT   PRIMARY KEY,
    next_offset BIGINT NOT NULL
);
