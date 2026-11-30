-- =====================================================================
-- Danh mục sản phẩm: dữ liệu chủ do trụ sở quản lý (vòng 9, PT-15).
--
-- File này là danh mục NỀN, phiên bản 0, giống hệt nhau ở mọi CSDL (chi nhánh
-- và bản sao): chi nhánh khởi động lần đầu mà không có broker vẫn bán được.
-- Mọi thay đổi sau đó (thêm mặt hàng, đổi giá, ngừng bán, sửa ngưỡng) chỉ đi
-- qua topic compacted `catalog`; mỗi node áp theo `version` = offset + 1 của
-- thông điệp, chỉ ghi đè khi phiên bản mới hơn (docs/db.md mục 1).
-- =====================================================================
CREATE TABLE product (
    product_id    INT     PRIMARY KEY,
    name          TEXT    NOT NULL,
    unit          TEXT    NOT NULL,
    reorder_point INT     NOT NULL,   -- dưới mức này thì cần đặt thêm hàng
    price         INT     NOT NULL CHECK (price >= 0),  -- giá bán hiện tại, số nguyên (đồng)
    active        BOOLEAN NOT NULL DEFAULT true,         -- false = ngừng bán (vẫn nhập được)
    version       BIGINT  NOT NULL DEFAULT 0             -- offset + 1 của bản ghi catalog đã áp; 0 = danh mục nền
);

INSERT INTO product (product_id, name, unit, reorder_point, price) VALUES
 ( 1, 'Sữa tươi có đường 180ml',  'hộp',  30,   8000),
 ( 2, 'Mì gói tôm chua cay',      'gói',  50,   5000),
 ( 3, 'Nước suối 500ml',          'chai', 40,   6000),
 ( 4, 'Bánh mì sandwich',         'gói',  15,  15000),
 ( 5, 'Cà phê sữa lon 235ml',     'lon',  25,  12000),
 ( 6, 'Trứng gà vỉ 10 quả',       'vỉ',   10,  32000),
 ( 7, 'Gạo thơm túi 5kg',         'túi',   8, 125000),
 ( 8, 'Dầu ăn chai 1 lít',        'chai', 10,  55000),
 ( 9, 'Nước mắm 500ml',           'chai', 10,  38000),
 (10, 'Bột giặt 800g',            'túi',   8,  42000),
 (11, 'Kem đánh răng 180g',       'tuýp', 12,  35000),
 (12, 'Dầu gội 650ml',            'chai',  8, 115000),
 (13, 'Giấy vệ sinh lốc 10 cuộn', 'lốc',  10,  68000),
 (14, 'Nước ngọt lon 330ml',      'lon',  40,  10000),
 (15, 'Snack khoai tây 52g',      'gói',  20,  12000),
 (16, 'Kẹo cao su vỉ',            'vỉ',   20,   5000),
 (17, 'Sữa chua lốc 4 hộp',       'lốc',  15,  28000),
 (18, 'Xúc xích tiệt trùng',      'gói',  20,  18000),
 (19, 'Trà xanh chai 455ml',      'chai', 30,  10000),
 (20, 'Khăn giấy ướt',            'gói',  12,  22000);
