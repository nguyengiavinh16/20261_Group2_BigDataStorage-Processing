# Bàn giao phần sẵn sàng review — MLS-01 đến MLS-05

Ngày 21/12/2026 · R5 ML, Serving & Evaluation · Python 3.11 · profile `local`.

## Task

**Draft để R1–R5 review.** Bàn giao protocol/ứng viên đánh giá, thiết kế API/dashboard,
Mongo schema/index, sink Kafka → Mongo và dashboard feed/case. Code, test và bằng chứng local
có thể review ngay; phê duyệt protocol và nghiệm thu dịch vụ thật theo dõi riêng.

Tài liệu liên quan: [protocol R5](../README.md), [lệnh MLS-01–05](../README_COMMANDS.md#mls-01),
[API](../../serving/API.md), [quyết định stack và wireframe](../../serving/dashboard/DECISIONS.md),
[bàn giao MLS-07–10](HANDOFF-MLS-07-10.vi.md).

| Task | Có thể bàn giao ngay | Phần cần xác nhận trước khi đóng task |
|---|---|---|
| MLS-01 | Protocol, logic chọn vụ/đối chứng/metric, CSV ứng viên | Nhóm duyệt protocol/cohort trong PR; R3/R4 xác minh coverage; ADR-0010 cho thử nghiệm BTC |
| MLS-02 | Tài liệu API, quyết định stack, wireframe feed/case/wallet, link Grafana | Người review chấp nhận thiết kế; chưa xác nhận tái dùng W1 do workspace thiếu `_backup/` |
| MLS-03 | Mongo schema/index, alert API, cursor/filter và test contract | Apply index, đọc seed trên Mongo thật, đo p95 trên dữ liệu local triển khai |
| MLS-04 | Sink live/replay, validate, upsert/case/TTL, commit offset và test | Kafka → Mongo thật, redelivery/restart và TTL thực tế |
| MLS-05 | Feed REST/WS, UI case, biểu đồ, gộp pump theo run/case | Browser + API + WS + sink thật; đo feed ≤2 giây và case <2 giây |

## MLS-01 — Protocol và danh sách vụ

### Phần bàn giao

- [ml/README.md](../README.md): tiêu chí chọn vụ, đối chứng, cửa sổ match và cách đọc kết quả.
- [events.py](../src/cg_ml/evaluation/events.py): loại trùng ID, metadata thiếu dữ liệu,
  quote không phù hợp và các vụ cùng symbol chồng lấn trong 60 phút; giữ lý do loại.
- Đối chứng chọn xác định cho cùng symbol, nằm ngoài khoảng ±2 ngày quanh mọi nhãn cùng cặp.
- [metrics.py](../src/cg_ml/evaluation/metrics.py): recall, precision, precision@10,
  trung vị độ trễ và alert sai/ngày; dùng event-time. Cửa sổ mặc định −10 đến +30 phút;
  chỉ `PUMP_SUSPECTED` tính là phát hiện, dump đứng riêng.
- [pump_events_candidates.csv](../evaluation/pump_events_candidates.csv): 318 ứng viên từ Gold R4.
  Kiểm tra hiện tại: cả 318 quote BTC; 314 dòng có `has_trade_data=True`, 4 dòng False.
  Các cờ này là metadata nguồn, chưa chứng minh đủ feature/giao dịch quanh mọi vụ trên máy nhận.

### Cần R3/R4 và nhóm duyệt

- Cohort chính thức, thời điểm thông báo và nguồn nhãn; xác minh số vụ có coverage thực sự.
- Strict USD vẫn mặc định và loại BTC. Luồng BTC mới dùng manifest và chính sách
  `btc-previous-closed-1m-v1`, chờ duyệt [ADR-0010](../../docs/decisions/ADR-0010-btc-replay.md).
  Chưa gộp kết quả BTC vào O6 USD hoặc đổi nhãn BTC thành USDT.
- Ground truth cùng quote BTC chưa đủ để chấp nhận sự kiện nếu thiếu dữ liệu USD tương ứng.
  Ví dụ PPT-BTC bị loại trên Gold hiện tại vì không có feature của cặp đó.
- Ghi phê duyệt trong PR; chưa đánh dấu MLS-01 hoàn tất chỉ vì có CSV và test.

Nội dung sẵn để gửi xin duyệt: [OUTREACH-MLS-01.md](../evaluation/OUTREACH-MLS-01.md).
Tài liệu này không tự gửi tin nhắn cho thành viên nhóm.

## MLS-02 — API, stack và wireframe

### Phần bàn giao

- [API.md](../../serving/API.md): route, tham số, pagination và shape response.
- [DECISIONS.md](../../serving/dashboard/DECISIONS.md): chọn FastAPI phục vụ HTML/CSS,
  JavaScript ES modules và SVG cùng origin; không cần bước npm build cho runtime.
- Wireframe ba trang chính: feed cảnh báo O1, case điều tra O2, wallet O3;
  có đường dẫn thị trường O5, data quality O7 và Grafana.
- Module xử lý dữ liệu/render tách khỏi transport để kiểm thử logic;
  replay hiển thị run ID, `?demo=1` là dữ liệu giả có phạm vi riêng.
- `/settings` cấp link Grafana từ cấu hình; timestamp JSON giữ integer epoch microseconds UTC,
  UI format khi hiển thị.

### Giới hạn cần ghi nhận

Workspace không có `_backup/`, nên chưa xác nhận đã tái dùng dashboard W1.
Trang giả lập dùng kiểm tra bố cục, không chứng minh chất lượng detector hoặc SLA streaming.

## MLS-03 — Mongo schema/index và alert API

### Phần bàn giao

- [mongo_schema.py](../../serving/src/cg_serving/mongo_schema.py): collections/index và
  access pattern; lệnh apply idempotent, index theo truy vấn feed/symbol/case/risk.
- [api.py](../../serving/src/cg_serving/api.py), [queries.py](../../serving/src/cg_serving/queries.py),
  [repo.py](../../serving/src/cg_serving/repo.py): query thuần tách lớp I/O Mongo.
- `GET /alerts`: filter symbol/sàn/type/severity/risk/thời gian, `limit` và cursor;
  `GET /alerts/{alert_id}` trả alert hoặc 404; OpenAPI ở `/docs`.
- API bỏ `_id`, `_stored_at_ts_us`, `computed_at` trước khi trả alert/feature;
  test response validate theo schema. Pagination dùng tuple để giữ các bản ghi trùng timestamp/điểm.
- Replay dùng collection riêng, query bắt buộc `mode=replay&replay_run_id=...`.

### Bằng chứng và bước nhận bàn giao

Test API/query/contract và smoke qua TestClient/mongomock đã kiểm tra các endpoint.
Snapshot smoke có 30 request `/alerts`, p95 khoảng 2,18 ms. Đây là số đo trong test,
chưa xác nhận mục tiêu p95 <300 ms với Mongo thật trên môi trường triển khai.
R1/R5 cần apply index, seed và đối chiếu API trên database thật trước khi nghiệm thu.

## MLS-04 — Sink Kafka → Mongo

### Phần bàn giao

- [sink_logic.py](../../serving/src/cg_serving/sink_logic.py): validate/mapping thành operation;
  [sink.py](../../serving/src/cg_serving/sink.py): consumer và Mongo I/O.
- Mode `live|replay` đọc topic registry; hai consumer group riêng.
  Message sai JSON/schema/mode được log và đếm, không làm crash vòng lặp.
- Alert upsert theo `alert_id`; feature theo khóa cửa sổ xác định, kèm run trong replay.
  Case giữ tập alert ID, cập nhật status/max risk/first-last window và đếm không tăng do redelivery.
- Kafka auto-commit và auto-offset-store tắt; chỉ store/commit offset sau khi Mongo ghi thành công.
  Lỗi ghi Mongo để offset chưa tiến lên cho lần phát lại sau.
- Feature TTL mặc định 7 ngày theo trường Date `computed_at`; replay tính tuổi lưu từ lúc sink nhận,
  giữ nguyên timestamp nghiệp vụ để dữ liệu lịch sử không hết hạn ngay.
- Metric `cg_sink_messages_total{topic,result}` và `cg_sink_invalid_total{topic}`.

| Live | Replay |
|---|---|
| `alerts` | `alerts_replay` |
| `cases` | `cases_replay` |
| `symbol_features_recent` | `symbol_features_replay` |

### Bằng chứng và bước nhận bàn giao

Test xác minh upsert, replay isolation, case merge khi redelivery/out-of-order,
message sai và thứ tự write → store offset → commit; lỗi Mongo không được commit.
Các test engine dùng recorder/fake driver; không gọi đó là Kafka thật.
Smoke Gold đi qua mapping/validator và Mongo giả; chưa xác nhận restart/rebalance hoặc TTL monitor thật.

Có [test integration Mongo](../../serving/tests/test_integration.py) dùng database tạm riêng,
thực hiện write path → API và redelivery. Test này không tự chạy Kafka consumer;
skip vì Mongo chưa kết nối được không được tính là nghiệm thu đạt.

## MLS-05 — Feed WebSocket và case điều tra

### Phần bàn giao

- `GET /cases`, `/cases/{case_id}`, `/symbols/{symbol}/features`;
  case trả alert liên quan và feature từ first alert −30 phút đến last alert +30 phút,
  có giới hạn số cửa sổ trả về.
- `WS /ws/alerts`: filter và push alert mới theo thời gian sink ghi Mongo, kèm `_id` làm tie-breaker.
  Alert backlog có timestamp detector cũ vẫn được gửi; REST cung cấp lịch sử.
- UI `#/feed`, `#/cases`, `#/cases/<id>`: giá/volume, reasons/value/threshold, alert liên quan,
  filter, cursor và reconnect. Mode/run được giữ qua REST pagination và WS.
- Phần sửa R3/R5 gộp pump sau khi lọc theo run/case; giữ số alert và bản có risk cao nhất.
  Dump đứng riêng; trang case giữ dữ liệu chi tiết. Toast critical pump được chống lặp theo run/case.
- Logic group/filter/format/transport/chart có test; các message mẫu trong test được kiểm tra schema.

Nguồn: [dashboard/](../../serving/dashboard/),
[dashboard README](../../serving/dashboard/README.md),
[test WS/replay](../../serving/tests/test_r5_workflow.py),
[test feed](../../serving/dashboard/test/lib.test.mjs).

### Bằng chứng và bước nhận bàn giao

Test WebSocket bằng TestClient kiểm tra alert mới, filter lỗi và batch trùng thời gian;
test JS kiểm tra gộp case mà không ẩn dump. Chưa xác nhận luồng browser ↔ API/WS ↔ sink thật.
Snapshot smoke case có p95 khoảng 18,99 ms qua TestClient/mongomock, chưa phải thời gian mở trang.
Cần đo alert hiện trên UI ≤2 giây sau khi vào Mongo và mở case <2 giây trên cụm.
WS hiện không có replay cursor xuyên reconnect; REST được dùng để lấy lịch sử.

## How tested

- `make lint test`: lint/format đạt, contract 25 passed; toàn bộ Python 735 passed,
  12 skipped, 42 deselected. Các test integration chưa chạy không tính là nghiệm thu cụm.
- `node --test serving/dashboard/test`: 34 passed.
- Đã kiểm tra đích của các liên kết local và các code block trong tài liệu bàn giao.

Bằng chứng dữ liệu thật hiện có là Gold → mapping sink → API qua TestClient/mongomock:
4.059 feature replay, 1 alert/case, 629 ví, 19 dòng O7; alert/wallet validate schema và live/replay tách biệt.
Run này là `r5-attached-gold-v1`, không phải Kafka/Flink replay của R3.

Snapshot: `ml/.artifacts/r3-sync-20261221/dashboard-smoke.json`.
Log của bản bàn giao: `ml/.artifacts/handoff-mls01-05-20261221/` (ngoài Git).

Lệnh chỉ kiểm tra code, không mở dịch vụ:

```bash
make lint test
node --test serving/dashboard/test
```

Lệnh mở API/sink và các bước R1 chuẩn bị nằm trong
[README_COMMANDS.md](../README_COMMANDS.md#mls-03); người vận hành chủ động chạy trên môi trường local.

## Acceptance criteria và contracts impact

- [x] MLS-01: có protocol, CSV ứng viên, logic và lý do loại có kiểm thử.
- [ ] MLS-01: nhóm duyệt protocol/cohort/ngày đối chứng trong PR.
- [x] MLS-02: có API spec, quyết định stack và wireframe ba trang + link Grafana.
- [x] MLS-03/04/05: có code, unit/contract test và smoke local có ghi rõ môi trường.
- [ ] MLS-03: xác nhận index/seed/API và p95 với Mongo thật.
- [ ] MLS-04: xác nhận Kafka/Mongo, restart/redelivery và TTL thực tế.
- [ ] MLS-05: xác nhận browser/WS/sink thật và hai mốc SLA.
- [x] Tài liệu bàn giao không đổi contract, topic, DDL hay định nghĩa feature dùng chung.

R1 review Mongo/Kafka/deployment/monitoring; R2 cung cấp input đúng contract;
R3 review shape/reasons/case và protocol; R4 review nhãn/coverage/đối chứng;
R5 ghi kết quả review và hoàn thiện kiểm chứng dịch vụ. Chưa commit/push hay đánh dấu toàn task hoàn tất.
