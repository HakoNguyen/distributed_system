# Demo trực tiếp trên 2 máy, khoảng 10 phút

Ba màn nối thành một câu chuyện: **bán ở máy B, thấy ở máy A → máy B mất mạng đúng lúc đang chuyển hàng → Redpanda
sập**. Màn 3 trả lời hai câu hỏi của thầy. Các bước dựng máy, env, firewall ở `docs/demo.md` mục 1–3; file này chỉ ghi
những gì khác khi demo trên 2 máy.

> **Cảnh báo:** đến 02/12/2026, mọi số đo đều làm trên **một máy** mô phỏng 3 node. Chế độ 2 máy thật chưa từng chạy
> (giả định chưa kiểm ở `docs/plan.md` mục 6: container gọi được IP overlay của chính máy mình). Phải tổng duyệt đủ
> 3 màn **ít nhất 2 lần, trước hôm bảo vệ ít nhất 2 ngày**. Hỏng thì dùng phương án dự phòng ở cuối file.

## Hai máy làm được gì, không làm được gì

| | Máy A (máy chiếu) | Máy B |
|---|---|---|
| Chạy | CN1, bản sao A, nginx, **broker duy nhất**, Console | CN2, bản sao B, nginx |
| Người | Bạn 1: dashboard, POS CN1, terminal | Bạn 2: POS CN2, terminal |

- **Chỉ có 1 broker** (Redpanda không nhận RF=2, cụm cần đủ 3 máy). Vì vậy không làm được K7a/K7b (cụm Raft bầu
  leader mới) ở hôm demo trực tiếp. Nói trước điều này, và nếu thầy muốn xem thì mở video K7a (`demo-video/out/K07a.webm`).
- **Không có máy C**, nên rút mạng máy B thì dashboard A chỉ ghi CN2 **"Nghi ngờ, chưa đủ đa số"**, không bao giờ ghi
  "Mất liên lạc". Đây là đúng thiết kế (PT-13: đa số tính trên **tổng 3** bản sao cấu hình, A một mình chỉ có 1/3).
  Hãy biến nó thành điểm nói: "một máy không phân biệt được *máy kia chết* với *đường mạng đứt*, nên không tự kết luận".
- Dòng C trên bảng bản sao luôn ghi "Không liên lạc được". Nói một câu: "máy C hôm nay không mang theo".

## Chuẩn bị

### Trước hôm demo (một lần)

1. Nối mạng overlay (Tailscale) và mở firewall: `docs/demo.md` mục 1.
2. Sửa env theo `docs/demo.md` mục 2, đoạn **"Chỉ có 2 máy thật?"**. Ở **cả** `may-a.env` và `may-b.env`:
   `BROKER_SEEDS=<IP A>:33145`, `KAFKA_BROKERS=<IP A>:19092`; ở `may-b.env` thêm `#` trước `COMPOSE_PROFILES=broker`.
   Chép thành `.env` ở gốc repo từng máy, điền `DB_PASSWORD`, `REPLICATION_PASSWORD` (giống nhau ở hai máy).
3. Hai máy đều chạy `make reset`, xong thì kiểm tra theo bảng "Kiểm tra từng bước" ở `docs/demo.md` mục 3.
   Phải thấy: dashboard có thẻ CN1, CN2, và bảng bản sao có dòng A, B cùng ghi **Khớp từng ô**.
4. Thử lệnh ngắt mạng ở máy B: `tailscale down`, rồi `tailscale up`. Lệnh này chỉ ngắt mạng overlay, Internet và
   máy chiếu vẫn chạy. Nối lại phải trong vài giây.
5. Tổng duyệt đủ 3 màn, bấm giờ.

### 30 phút trước khi vào phòng

1. Hai máy chạy `make reset` (dữ liệu sạch). Chờ dashboard có CN1, CN2 và A, B **Khớp từng ô**.
2. Dựng sẵn tình huống cho màn 2 (giống K18):
   - POS CN1 (máy A, `localhost:8001`): chuyển sang chế độ **Nhập**, nhập 100 gói **Mì gói** (mã 2).
   - POS CN2 (máy B, `localhost:8001`): bán 30 gói Mì gói, để CN2 còn 38, dưới ngưỡng 50.
   - Chờ thẻ "Cần đặt thêm hàng" ở dashboard hiện dòng **CN2 · Mì gói** có nút **Chuyển … từ CN1**.
3. Mở sẵn các tab.
   - Máy A: dashboard `http://localhost/`, POS CN1 `http://localhost:8001`, một terminal ở gốc repo.
   - Máy B: POS CN2 `http://localhost:8001` (mở **thẳng** cổng 8001, không qua nginx, để lúc mất mạng vẫn dùng được),
     một terminal.
4. Máy chiếu nối vào máy A. Máy B đặt quay về phía thầy, hoặc bạn 2 cầm lên cho thầy xem khi cần.

**Từ màn 1 đến hết màn 2: không bán Mì gói ở CN2.** Nếu bán thì tổng toàn chuỗi đổi và mất điểm "tổng đứng yên".
Cần bán thì chọn món khác, ví dụ Nước suối.

## Màn 1. Bán ở máy B, thấy ở máy A (khoảng 2 phút, K1 + K2)

**Làm:**
1. Bạn 1 chỉ vào dashboard máy A, vào thanh địa chỉ `localhost/`, nói: "đây là địa chỉ duy nhất người dùng biết".
2. Bạn 2 bán 2–3 phiếu ở POS CN2 (Nước suối, Bánh mì…, **không** Mì gói).

**Thấy:**
- Dashboard máy A: ô CN2 nháy vàng, giảm số sau 1–2 giây; sự kiện hiện ở cột phải kèm độ trễ.
- Bảng "Các bản sao trung tâm": dòng A và B **cùng dấu vân tay**, cùng ghi *Khớp từng ô*.
- Dòng đầu dashboard: "Lần làm mới này do bản sao máy **A**/**B** trả lời", vệt nhỏ xen kẽ `A B A B`.

**Nói:**
- Chi nhánh ghi vào CSDL của chính nó cùng outbox trong một transaction. Relay đẩy sang Redpanda, mỗi bản sao tự đọc
  rồi áp (PT-01, PT-02).
- Dấu vân tay giống nhau nghĩa là hai máy giữ đúng cùng một số liệu, khớp đến từng ô.
- Hệ thống này **nhất quán cuối**, độ trễ 1–2 giây hiện ngay trên màn hình. Nếu làm nhất quán mạnh thì cứ mất mạng
  là ngừng bán.
- Nginx vừa chia tải vừa che vị trí, người dùng không cần biết máy nào trả lời.

## Màn 2. Máy B mất mạng đúng lúc đang chuyển hàng (khoảng 4–5 phút, K18 + K20 + K3/K4)

**Làm:**
1. Máy A, dashboard, thẻ "Cần đặt thêm hàng": bấm **Chuyển … từ CN1**. Tab Điều chuyển mở với form đã điền sẵn,
   bấm **Tạo phiếu**.
2. Bạn 2 cho thầy xem POS CN2: dải "CN1 sẽ chuyển … : chờ CN1 xuất".
3. Bạn 2 chạy trên máy B:
   ```powershell
   tailscale down
   ```
4. Máy A, POS CN1: dải vàng "Cần xuất …", bấm **Xuất**.
5. Bạn 2 bán vài phiếu ở POS CN2 (không Mì gói). Trong lúc chờ khoảng 60 giây, bạn 1 nói phần "Nói" bên dưới, rồi chỉ
   vào dashboard.
6. Bạn 2 chạy trên máy B:
   ```powershell
   tailscale up
   ```
7. POS CN2: khi nút **Nhận** hiện ra, bấm **Nhận**. Bấm thêm lần nữa.

**Thấy:**
- Lúc mất mạng, **POS CN2 vẫn bán được**. Dải đỏ "Chưa gửi được lên trung tâm từ … giây", số sự kiện chờ trong
  outbox tăng dần. POS CN2 vẫn ghi "chờ CN1 xuất" vì chưa đọc được tin hàng đã xuất.
- Dashboard máy A:
  - Dòng B trên bảng bản sao chuyển sang "Không liên lạc được"; vệt served-by chỉ còn `A A A`.
  - Thẻ CN2: **"Nghi ngờ, chưa đủ đa số"**, vì chỉ có góc nhìn của A.
  - Tab Tồn kho, dòng Mì gói: CN1 giảm, **"Đang đi đường"** bằng số vừa xuất, cột **"Toàn chuỗi" không đổi**.
  - Sau khoảng 60 giây hiện cảnh báo **D-25** "CN1 đã xuất 1 phút, CN2 chưa nhận".
- Nối mạng lại:
  - Trong 10–20 giây, outbox CN2 về 0, các lượt bán lúc mất mạng hiện ở dashboard (cột Trễ tô vàng).
  - Dòng B trở về *Khớp từng ô*, cùng dấu vân tay với A.
  - POS CN2 hiện "Sắp đến" kèm nút Nhận. Bấm Nhận thì CN2 tăng, "Đang đi đường" về "–", tổng vẫn không đổi. Bấm Nhận
    lần hai được thông báo "(đã ghi từ trước)", tồn không cộng thêm.

**Nói:**
- **Chịu lỗi:** máy B mất mạng nhưng cửa hàng vẫn bán, vì đường bán hàng không có lời gọi mạng nào (PT-01). Hệ chọn
  sẵn sàng hơn nhất quán: mỗi bên vẫn chạy, chỉ là số liệu bên kia cũ đi.
- **Phát hiện lỗi:** A thấy mất CN2, nhưng không tự kết luận là CN2 chết, vì một máy không phân biệt được *máy kia chết*
  với *đường mạng đứt*. Phải đa số 2/3 bản sao cùng thấy mới kết luận (PT-13). Hôm nay chỉ có 2 máy nên dashboard chỉ
  dừng ở "nghi ngờ".
- **Giao dịch trên hai CSDL:** nếu dùng 2PC thì phiếu treo và tồn CN1 bị khoá suốt lúc CN2 mất mạng. MiniGo dùng
  **Saga biên đạo**: CN1 làm xong bước xuất của mình, hàng đang đi đường vẫn được tính vào tổng toàn chuỗi, CN2 nhận khi
  có mạng lại. Không mất phiếu (topic giữ vô hạn), không nhận hai lần (`request_id` `<phiếu>:IN`) (PT-16).
- **Tự phục hồi:** không ai can thiệp. Outbox gửi bù từ đúng chỗ dừng, Redpanda nhớ offset của từng bản sao, nginx tự
  đưa bản sao B trở lại.

## Màn 3. Redpanda sập (khoảng 3 phút, K9, trả lời hai câu hỏi của thầy)

Màn này để **cuối**, vì sau khi broker bật lại, consumer mất khoảng 55 giây mới đọc tiếp, sẽ làm chậm màn nào đứng sau.

**Làm:**
1. Bạn 1 chạy trên máy A:
   ```powershell
   docker compose stop redpanda
   ```
2. Bán vài phiếu ở **cả hai** POS (CN1 máy A, CN2 máy B).
3. Chờ khoảng 25 giây, chỉ vào dashboard.
4. Bạn 1 chạy trên máy A:
   ```powershell
   docker compose start redpanda
   ```

**Thấy:**
- Hai POS **vẫn bán được**, báo gửi lên Redpanda lỗi, outbox giữ sự kiện.
- Sau 4–7 giây, dashboard ghi "Đồng bộ qua Redpanda dừng từ HH:MM:SS … sau 15 giây sẽ đối soát thẳng với chi nhánh".
- Khoảng 15–25 giây sau đó, dashboard ghi "đang đối soát thẳng với chi nhánh". Các ô vừa bán đổi số kèm **chấm cam
  "đối soát"**. Dòng A và B **cùng dấu vân tay**, dù broker vẫn đang dừng.
- Bật broker lại: outbox hai chi nhánh về 0. Khoảng một phút sau, sự kiện đến muộn hiện ra, **dấu vân tay không đổi**:
  không mất lượt nào, không lượt nào bị áp hai lần.

**Nói, câu 1: "Nếu Redpanda gặp sự cố thì xử lý thế nào?"** Ba lớp:
1. **Phòng:** chạy đủ 3 máy thì Redpanda là cụm 3 broker, RF=3, `acks=all`. Mất 1 broker thì cụm bầu leader mới và
   không mất gì (K7a, có video). Hôm nay chỉ có 2 máy nên chỉ chạy 1 broker.
2. **Chống:** mất hẳn broker thì quầy vẫn bán. Sự kiện nằm trong outbox, relay chỉ đánh dấu đã gửi khi broker xác nhận
   (PT-03). Màn hình hiện rõ "đồng bộ dừng từ lúc nào".
3. **Phục hồi:** broker chỉ là đường nhanh, nguồn sự thật là sổ cái của chi nhánh. Sau 15 giây, bản sao đọc thẳng
  snapshot của chi nhánh qua API. Bản sao chỉ đọc, không ghi về chi nhánh (PT-07), và merge bằng cùng một luật với sink.
  Khi broker sống lại, outbox gửi bù. Áp sự kiện là lũy đẳng (PT-04, PT-05), nên không bị cộng hai lần.

**Nói, câu 2: "ReplicaA và ReplicaB trao đổi thông tin thế nào?"**
- Hai bản sao **không** chép dữ liệu cho nhau theo kiểu chủ-tớ. Mỗi bản sao tự đọc sự kiện từ Redpanda, hoặc tự đối
  soát với chi nhánh như vừa thấy.
- Định kỳ chúng **gossip**: so dấu vân tay, thấy lệch thì kéo những ô lệch về rồi merge theo `movement_id`, bản mới hơn
  thắng (K8).
- Chúng cũng trao đổi **góc nhìn** "chi nhánh nào còn sống" để kết luận theo đa số (PT-13), như ở màn 2.
- Chỉ vào bảng "Các bản sao trung tâm" làm bằng chứng. Nếu thầy hỏi sâu: `curl localhost:8000/api/digest`, trường
  `sync_peers` ghi bản sao đã đồng bộ với ai, bằng cách nào.

## Nếu thầy hỏi thêm

| Thầy hỏi | Trả lời bằng |
|---|---|
| Mất 1 broker thì sao? | Video `demo-video/out/K07a.webm` (45 giây) |
| Mất cả máy A thì sao? | Video `K07c.webm`: B, C vẫn đồng bộ qua 2 broker còn lại |
| Hai bản sao lệch nhau thì vá thế nào? | Video `K08.webm`, hoặc làm trực tiếp: trên máy B `docker compose stop sink`, bán vài phiếu, `docker compose start sink`, xem dòng B "Đang đuổi theo" rồi về khớp |
| Mất CSDL chi nhánh? | Video `K10a-K10c.webm`: promote standby, fencing |
| Chi nhánh sập hẳn thì khách mua thế nào? | Video `K15.webm`: ghi hộ qua bản sao. Không làm trực tiếp: cần 3 máy, hoặc phải kill tiến trình |
| Sao không nhất quán mạnh? | Đánh đổi CAP: muốn mạnh thì mỗi lượt bán phải chờ mọi máy, mất mạng là ngừng bán |

## Phương án dự phòng

1. **Nếu mạng phòng thi hỏng hoặc Tailscale không nối được:** chạy cả 3 node trên máy A (`make local-up`, đã đo kỹ),
   đi đúng 3 màn trên, chỉ đổi thao tác:

   | Thao tác | Trên 1 máy |
   |---|---|
   | POS CN2 | `localhost:8011` |
   | Ngắt mạng máy B | `make cut N=b` (mất khoảng 40 giây, nói trong lúc chờ) |
   | Nối lại | `make heal N=b` |
   | Dừng Redpanda | `docker stop minigo-a-redpanda-1 minigo-b-redpanda-1 minigo-c-redpanda-1` |
   | Bật lại | `docker start minigo-a-redpanda-1 minigo-b-redpanda-1 minigo-c-redpanda-1` |

   Chế độ này có đủ 3 bản sao, nên màn 2 sẽ ghi CN2 **"Mất liên lạc (2/3 bản sao)"**, và làm thêm được K7a trực tiếp
   (`docker stop minigo-b-redpanda-1`).
2. **Nếu mọi thứ đều hỏng:** chiếu file `demo-video/MiniGo-demo-K1-K20.webm`. Mốc thời gian: K1 00:00, K3–K4 02:14,
   K7a 05:16, K7b 06:01, K8 07:54, K9 08:48, K18 19:44, K20 22:08.

## Sau mỗi lần tổng duyệt

Chạy `make reset` trên cả hai máy để có dữ liệu sạch. Nếu quên `tailscale up` ở máy B thì máy B ở lại trạng thái mất
mạng.
