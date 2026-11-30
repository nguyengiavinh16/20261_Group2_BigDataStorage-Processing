# R5 · ML, Serving & Evaluation: công nghệ, lợi ích và giải thích chi tiết

Phạm vi: MLS-01 → MLS-06 (protocol đánh giá, thiết kế API, API đọc Mongo, sink Kafka→Mongo, dashboard, báo cáo O6).

---

## 0. Tóm tắt một đoạn

R5 biến kết quả của hệ thống thành thứ người dùng nhìn thấy và giảng viên chấm được. Có ba lớp: **sink** đưa alert từ Kafka vào MongoDB một cách idempotent; **API và dashboard** đọc Mongo để hiển thị feed live (O1), trang case (O2) và danh sách case; **khung đánh giá** đo recall, precision và độ trễ trên các vụ pump thật (O6) với luật được viết trước, để không "chọn kết quả đẹp". Logic nghiệp vụ tách thành hàm Python thuần có test, còn lớp kết nối (Kafka, Mongo, FastAPI, MLflow) chỉ nối I/O.

---

## 1. Bức tranh tổng thể

```
                       ┌────────────── R3 ──────────────┐
   alerts.v1 ─────────▶│ sink (live)  ──▶ alerts         │
   features.symbol_1m ▶│              ──▶ cases (upsert) │──▶ MongoDB ──▶ API (FastAPI) ──▶ Dashboard (O1, O2)
                       │              ──▶ symbol_features │          ▲        │
   replay.alerts.v1 ──▶│ sink (replay)──▶ alerts_replay  │          │        └─ WS /ws/alerts (poll 1 s)
                       └─────────────────────────────────┘          │
                                                                    │
   replay.alerts.v1 + gold.pump_cases ──▶ evaluation (run.py) ──────┘ đọc alerts_replay theo run id
                                              │
                                              ▼
                                  reports/<run>.md + .json  ──▶ MLflow (--mlflow)   (O6)
```

Hai đường dữ liệu không bao giờ trộn: **live** ghi vào `alerts`/`cases`, **replay** ghi vào `alerts_replay`. Sink từ chối alert replay trên topic live và ngược lại.

---

## 2. Bảng công nghệ

| Thành phần | Công nghệ | Dùng để | Lợi ích chính | Nằm ở đâu |
|---|---|---|---|---|
| Ngôn ngữ | Python 3.11 | Toàn bộ R5 | Hệ sinh thái dữ liệu và ML mạnh, cùng ngôn ngữ với Flink/Spark code của team | `ml/`, `serving/` |
| API | **FastAPI** + Uvicorn | REST, WebSocket, phục vụ UI, OpenAPI | Tự sinh `/docs`, kiểm tham số tự động, async cho WebSocket, dependency injection để test | `serving/src/cg_serving/api.py` |
| Lưu trữ phục vụ | **MongoDB** + pymongo | alerts, cases, features gần đây, wallet_risk | Document khớp với JSON contract, index theo access pattern, TTL tự xóa dữ liệu cũ | `mongo_schema.py`, `repo.py` |
| Sink | **confluent-kafka** | Consumer có kiểm soát offset | Commit thủ công sau khi ghi xong, không mất message khi crash | `sink.py` |
| Contract | JSON Schema (`jsonschema`) qua `cryptoguard_common.contracts` | Kiểm message trước khi ghi | Sai contract thì đếm và log, không làm sập sink | `sink_logic.py` |
| Metric | **prometheus-client** | `cg_sink_*`, `cg_api_*`, `cg_ws_clients` | Chuẩn của cụm (Prometheus/Grafana do R1 cài) | `obs.py` |
| Dashboard | HTML + JS thuần (ES modules), **Chart.js** 4.4.1 | Feed, trang case | Không có bước build, dễ đọc khi chấm, không cần Node trong image | `serving/dashboard/` |
| Đẩy live | **WebSocket** + polling Mongo | Feed O1 | Không cần replica set; độ trễ ≈ 1 s | `api.py` (`ws_alerts`), `queries.py` (`StreamCursor`) |
| Đánh giá | Python thuần: `metrics.py`, `events.py`, `report.py` | Recall, precision, độ trễ, CI | Định nghĩa nằm trong code, test được, tái lập được | `ml/src/cg_ml/evaluation/` |
| Thống kê | Wilson score interval | Khoảng tin cậy recall | Ổn định khi số vụ ít (n = 5–10), không cho khoảng âm hay > 1 | `report.py` |
| Theo dõi thí nghiệm | **MLflow** (tracking) | Lưu params, metrics, báo cáo | Mỗi lần đánh giá có run id, so sánh được giữa các version | `run.py` (`--mlflow`) |
| ML (P4, chưa làm) | scikit-learn (IsolationForest), XGBoost, pandas, pyarrow, trino | Model baseline và supervised | Đã khai báo trong `ml/requirements.txt`, sẽ dùng ở MLS-08 | `ml/src/cg_ml/training/` (kế hoạch) |
| Kiểm thử | pytest, contract tests, test thuần | Mọi logic có test | Lỗi logic bị bắt trước khi lên cụm | `*/tests/` |
| Triển khai | Dockerfile (python:3.11-slim), Kubernetes (kind → GCP) | API + sink trong image | Cùng một image cho local và cloud, cấu hình qua `config/*.yaml` | `serving/Dockerfile` |

---

## 3. Giải thích chi tiết từng phần

### 3.1 Protocol đánh giá (MLS-01)

**Vấn đề:** nếu quyết định "vụ nào tính, cửa sổ nào khớp, metric nào" sau khi đã thấy kết quả, báo cáo chỉ là trang trí. Protocol được viết và duyệt trước.

**Thành phần:**
- `ml/README.md` ghi luật: tiêu chí chọn vụ, ngày đối chứng, cửa sổ match (mặc định −10 phút đến +30 phút quanh thời điểm thông báo), định nghĩa metric, và quy tắc trung thực (không ghi đè version, event time, luôn ghi `replay_run_id`).
- `events.py` áp dụng bốn tiêu chí: có dữ liệu Binance, quote là USD stablecoin, trong ngân sách dữ liệu local, và không chồng lấn trong 60 phút cùng symbol. Mỗi vụ bị loại đều có **lý do**, để báo cáo nói rõ "loại 7 vụ, 6 vụ quote BTC, 1 vụ chồng lấn".
- `pick_control_days` chọn ngày đối chứng **xác định** (không ngẫu nhiên): cùng input luôn cho cùng output, nên người khác chạy lại được.

**Tiêu chí quote USD và lý do:** `canonical_trade` chỉ điền `quote_qty_usd` khi quote thuộc `USD_QUOTES`. Nếu thiếu, `volume_usd` null, `volume_z` null, và rule pump-v1 không bao giờ bắn. Vụ quote BTC vì vậy không thể phát hiện **theo thiết kế**, nên đưa nó vào mẫu số của recall sẽ kéo recall xuống một cách sai.

**Bẫy cần quyết định ở P0:** mô tả dataset trên Papers With Code ghi các vụ giao dịch cặp `SYM/BTC`. Nếu đúng, có thể chỉ còn một phần nhỏ vụ dùng được. Có hai hướng: chỉ dùng vụ USDT (mặc định trong protocol, không đổi contract), hoặc để R2/R3 quy đổi BTC→USD (đổi hành vi contract, cần ADR).

**Metric:**

| Metric | Ý nghĩa | Vì sao chọn |
|---|---|---|
| Recall | Bao nhiêu vụ được phát hiện | Câu hỏi chính: hệ thống có bắt được pump không |
| Precision | Bao nhiêu alert là pump thật | Đo mức làm phiền người điều tra |
| Precision@10 | Trong 10 alert rủi ro cao nhất, bao nhiêu đúng | Đo chất lượng xếp hạng, quan trọng với người xem feed |
| Độ trễ trung vị | Từ thông báo đến window đầu tiên khớp (giây) | Đo "phát hiện sớm đến mức nào", tính theo event time |
| Alert sai / ngày | Số alert pump sai trên mỗi ngày-symbol đã replay | Đo nhiễu; mẫu số là `days_covered` |

### 3.2 Thiết kế API và wireframe (MLS-02)

`serving/API.md` là hợp đồng đọc trước khi viết code:
- Mọi response là document theo contract, **bỏ `_id`** và các field nội bộ. UI không phải biết Mongo.
- Thời gian giữ dạng `*_ts_us` (số nguyên micro giây). API không format ngày giờ, UI tự làm. Tránh lỗi múi giờ và so sánh chuỗi.
- Bảng endpoint ghi rõ index Mongo mà mỗi truy vấn dùng. Ví dụ `GET /alerts?symbol=` dùng index `(symbol, detected_at_ts_us)`. Mọi index trong `mongo_schema.py` đều có một access pattern tương ứng, và test kiểm tra điều này.
- Wireframe ba trang (feed, case, ví) để thống nhất trước khi làm UI.

`dashboard/DECISIONS.md` là ADR ngắn, ghi ba quyết định và đánh đổi (xem mục 3.5).

### 3.3 API đọc Mongo (MLS-03)

**Tách lớp:** `queries.py` (thuần) lo validate, tạo filter, cursor, shape response. `repo.py` chỉ gọi Mongo. `api.py` chỉ nối HTTP với hai lớp trên. Nhờ vậy phần lớn test chạy được mà không cần FastAPI hay Mongo.

**Phân trang bằng cursor, không dùng `skip`:**
- `skip(n)` phải duyệt qua n dòng trước đó. Khi có alert mới được chèn vào đầu, trang kế sẽ **trùng** hoặc **bỏ sót** một dòng.
- Cursor là khóa `(detected_at_ts_us, _id)` đã mã hóa base64url. Trang kế lấy các dòng "nhỏ hơn" khóa đó. Kết quả ổn định khi dữ liệu mới đến.
- Test `test_cursor_walk_returns_every_alert_exactly_once_newest_first` đi hết 25 alert với trang 7 và kiểm tra không trùng, không thiếu.

**Validate trước khi chạm Mongo:** symbol phải đúng `BASE-QUOTE`, exchange thuộc tập cho phép, loại alert thuộc enum, địa chỉ ví là `0x` + 40 ký tự hex thường, `limit` trong giới hạn, `from ≤ to`. Lỗi trả `400` với lý do. Không để chuỗi lạ đi vào truy vấn.

**Lỗi thường gặp đã tránh:** `alert_filter` dùng `$and`/`$or` thay vì ghép chuỗi. Không có chỗ nào nội suy giá trị người dùng vào truy vấn.

### 3.4 Sink Kafka → Mongo (MLS-04)

**Đảm bảo giao hàng:** Kafka giao message ít nhất một lần. Sink tắt auto-commit và chỉ gọi `commit` **sau khi** bulk write thành công. Nếu crash giữa chừng, batch được giao lại và xử lý tiếp, không mất.

**Vì giao lại nên phải idempotent:**

| Đích | Cách ghi | Vì sao an toàn khi giao lại |
|---|---|---|
| `alerts` | replace, `_id = alert_id` | Ghi lại cùng document, không tạo bản sao |
| `alerts_replay` | replace, `_id = alert_id` | Như trên |
| `symbol_features_recent` | replace, `_id = symbol\|exchange\|window_seconds\|window_start` | Khóa xác định từ dữ liệu |
| `cases` | pipeline update, giữ **tập** `alert_ids` | `alert_count = size(alert_ids)`, không phải `$inc` |

**Vì sao không dùng `$inc` cho `alert_count`:** nếu batch bị giao lại, `$inc` sẽ đếm trùng. Tập `alert_ids` cộng thêm một id đã có thì không đổi gì. Test kiểm tra pipeline không chứa `$inc`.

**Case dùng event time:** `first_alert_ts_us` và `last_alert_ts_us` lấy từ `window_start`/`window_end`, nên timeline của case không phụ thuộc tốc độ xử lý.

**Đóng case:** mỗi 30 giây, sink đóng các case đang `open` mà `last_alert_ts_us` cũ hơn `case_merge_minutes` (cấu hình `detector.case_merge_minutes`). Chỉ chạy ở live mode, vì đó là đồng hồ tường.

**TTL và kiểu dữ liệu:** index TTL chỉ hoạt động trên trường kiểu `Date`. Sink tạo `computed_at` là `datetime` UTC từ `computed_at_ts_us`, đồng thời giữ `computed_at_ts_us` theo contract.

**Message lỗi không làm sập sink:** lỗi JSON, sai contract, topic lạ, replay lẫn live đều được đếm (`cg_sink_invalid`) và log kèm `reason` ổn định, rồi bỏ qua.

### 3.5 Dashboard và feed live (MLS-05)

**Vì sao polling Mongo mỗi 1 giây, không dùng change stream:** change stream yêu cầu replica set. Cụm kind local đang chạy Mongo standalone, nên change stream không dùng được ở P1–P3. Polling cho độ trễ ≤ 2 s (mục tiêu của team) với chi phí thấp, và khi lên P4 có thể đổi sang change stream mà không đổi giao thức WebSocket.

**`StreamCursor` tránh gửi trùng và tránh bỏ sót ở biên:** truy vấn dùng `detected_at ≥ mốc` (bao gồm biên) và bỏ qua các id đã gửi tại đúng mốc đó. Test kiểm tra một alert cùng timestamp đến ở hai lần poll chỉ được gửi một lần.

**WebSocket không gửi backlog:** chỉ alert mới sau khi kết nối. Lịch sử đi qua `GET /alerts` có phân trang. Hai kênh tách nhau nên client reconnect không tải lại cả nghìn bản ghi.

**Client tự phục hồi:** nếu mất kết nối, UI thử lại với backoff 1 s → 2 s → … → 10 s. Khi người dùng đổi bộ lọc, socket cũ được đóng **có chủ đích** và không kích hoạt reconnect (đã sửa một lỗi tạo nhiều socket song song).

**Bảo mật hiển thị:** dữ liệu alert đến từ hệ thống phát hiện, có thể chứa chuỗi do người ngoài kiểm soát (tên symbol, lý do). Mọi giá trị đều đi qua `textContent`, không dùng `innerHTML`, nên một chuỗi chứa thẻ HTML chỉ hiện như chữ.

**Trang case:** biểu đồ kết hợp cột (volume USD) và đường (giá đóng cửa) trong ±30 phút quanh case. Cột của phút có alert được tô đỏ. Bảng lý do hiển thị mã, giá trị và ngưỡng, nên người điều tra thấy vì sao hệ thống báo động.

**Chart.js từ cdnjs:** phiên bản cố định 4.4.1, có chú thích `VERIFY` để xác nhận trước khi deploy (AGENTS.md yêu cầu đánh dấu thông tin bên ngoài chưa chắc).

### 3.6 Báo cáo đánh giá O6 (MLS-06)

**Hai lớp:** `report.py` (thuần) nhận alert và tập vụ, trả về dict và Markdown. `run.py` là CLI: đọc JSONL hoặc Mongo, ghi file, tùy chọn log MLflow.

**Chặn trộn run:** `check_single_replay_run` từ chối alert không có `replay_run_id` (alert live) và từ chối alert từ nhiều run. Đây là cách thực thi quy tắc "replay không lẫn live" trong code, không chỉ trên giấy.

**Theo từng version:** alert được nhóm theo `rule_version` (và `model_version` nếu có). Mỗi nhóm được đo trên **cùng tập vụ** và cùng `days_covered`, nên so sánh pump-v1 với pump-v2 hay model là công bằng.

**Khoảng tin cậy Wilson:** với n = 5, recall 3/5 có khoảng khoảng 0.23–0.88. Báo cáo không chỉ đưa một con số. Nếu n < 5, báo cáo ghi cảnh báo "không đủ để kết luận".

**Báo cáo kèm đủ ngữ cảnh để tái lập:** cửa sổ match, `days_covered`, danh sách vụ dùng và bị loại (kèm lý do), `replay_run_id`, `rule_version`, và chi tiết từng vụ (phát hiện hay không, độ trễ bao nhiêu).

**MLflow:** `--mlflow` log tham số, metric theo version và hai file báo cáo. Tùy chọn, và nếu thiếu thư viện thì chỉ cảnh báo, không làm hỏng việc ghi file local.

---

## 4. Lợi ích tổng hợp

- **Đúng và kiểm chứng được:** logic chính có test, và contract được kiểm ở mọi message.
- **Chịu lỗi:** giao lại không tạo bản trùng, crash không làm mất dữ liệu, message xấu không làm sập hệ thống.
- **Trung thực:** luật đánh giá viết trước, lý do loại vụ được ghi, khoảng tin cậy đi kèm, không ghi đè kết quả cũ.
- **Dễ chấm:** giảng viên thấy trực tiếp feed, trang case, và báo cáo có bảng so sánh rule qua các version.
- **Tách biệt:** live và replay tách nhau ở topic, collection và code; thay đổi logic không đụng I/O.
- **Dễ mở rộng sang P4:** ML thêm vào qua MLflow và cùng protocol đánh giá, không cần viết lại.

## 5. Đánh đổi và hạn chế

- **Polling thay vì change stream:** không scale tốt với hàng trăm client. Chấp nhận được cho đồ án, có đường nâng cấp ở P4.
- **Dashboard không có framework:** ít tính năng hơn React, nhưng không cần build và dễ đọc.
- **Chọn vụ USDT có thể làm mẫu nhỏ:** đây là đánh đổi có ý thức, cần team quyết định ở P0.
- **Case đóng theo đồng hồ tường:** một alert đến trễ hơn `case_merge_minutes` có thể không gộp được vào case cũ. Hiếm, và được ghi trong sink.
- **Cursor lưu `_id` dạng chuỗi:** hợp lệ với UUID và đủ cho MVP. Nếu đổi kiểu id, cần sửa `encode_cursor`.
- **`alert_ids` lớn dần:** mỗi case có một mảng id. Với case dài hàng trăm alert vẫn ổn, nhưng nên giới hạn nếu xuất hiện case rất dài.

---

## 6. Đã kiểm tra gì, chưa kiểm tra gì

**Đã kiểm tra trong môi trường làm việc (không có pip, không có Kafka/Mongo):**
- 66 test thuần pass (test sink logic, queries, pagination qua Mongo giả, events, report, CLI end-to-end). 2 test HTTP bị bỏ qua vì thiếu FastAPI.
- Mọi file Python compile được; không có import thừa (kiểm tra bằng AST, không phải ruff).
- Mọi file JavaScript pass `node --check`.
- Patch series áp lên repo gốc bằng `git am` và cho cây thư mục giống hệt bản làm việc.

**Chưa kiểm tra (cần chạy trên máy bạn):**
- `make lint test` thật: pytest, ruff, và jsonschema (contract validation) không có trong sandbox. Test runner của mình là bản thay thế nhỏ, không phải pytest.
- FastAPI và WebSocket trên uvicorn thật; test HTTP có sẵn nhưng chưa chạy.
- Truy vấn Mongo thật và pipeline update của `cases` (cần MongoDB ≥ 4.2; **VERIFY** phiên bản trong `infra/`).
- Sink với Kafka thật (`make seed-samples` rồi chạy `--mode live`).
- Dashboard mở trên trình duyệt: chưa xem giao diện, chưa kiểm độ trễ ≤ 2 s.
- `ruff format --check`: có thể cần format lại vài dòng dài.
- Đánh giá end-to-end: phụ thuộc R2 (ING-07) và R3 (DET-07), chưa có trong repo.
- MLflow logging.

---

## 7. Việc cần làm tối nay

```bash
# 1) Áp các commit vào repo của nhóm (từ thư mục gốc repo, trên nhánh mới)
git checkout -b feat/MLS-01-06-r5-serving-eval
git am /path/to/patches/*.patch

# 2) Kiểm tra (đúng quy trình CONTRIBUTING)
make dev-install && make lint test

# 3) Chạy cụm local và kiểm sink + API
make up && make up-serving && make seed-samples
PYTHONPATH=serving/src python -m cg_serving.mongo_schema
PYTHONPATH=serving/src python -m cg_serving.sink --mode live &
PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000
# mở http://localhost:8000/  và  http://localhost:8000/ui/cases.html?id=<case_id>
```

Nếu muốn đẩy lên GitHub theo CONTRIBUTING (một PR mỗi task): tạo PR MLS-01 vào `main`, các PR sau base vào nhánh task trước. Các nhánh `feat/MLS-0X-...` đã có sẵn trong repo làm việc.

---

## 8. Phát hiện cần báo team

1. **Quote của dataset pump (R3, R4):** nếu các vụ là SYM/BTC, cần quyết định trước khi chạy O6. Xem §3.1.
2. **Tên mã cảnh báo chưa thống nhất (R3, contract owner):** `alert.v1` có loại `RISKY_FUNDING_INFLOW`, còn `docs/data-contracts.md` dùng mã `RISKY_INFLOW_TO_EXCHANGE` cho cùng khái niệm (P3). Nên thống nhất một tên.
3. **Index unique của features (đã sửa trong MLS-03):** thiếu `window_seconds`, sẽ va chạm khi P4 thêm cửa sổ 300 s.
4. **Thư mục `_backup/` không có trong repo:** mock dashboard W1 mà MLS-02 nhắc tới không xem được, nên thiết kế không tái dùng được ý tưởng đó.
5. **Replay (R2, R3):** MLS-06 chạy end-to-end khi ING-07 và DET-07 xong. Phần R5 đã sẵn sàng, có thể thử ngay bằng `--alerts-file`.
6. **Quyết định cần duyệt:** ADR dashboard (`serving/dashboard/DECISIONS.md`) cần chuyển sang `docs/decisions/` và được cả 5 vai trò duyệt theo CODEOWNERS.
