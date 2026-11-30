# CryptoGuard API: thiết kế (MLS-02)

Trạng thái: **thiết kế được chốt**, handler được triển khai dần theo MLS-03 (alerts), MLS-05 (cases, features, dashboard, WS) và MLS-07 (wallets). Route nào chưa làm trả `501`.

## 1. Nguyên tắc

| Quy tắc | Nội dung |
|---|---|
| Shape theo contract | Mọi document trả về đúng shape trong `contracts/schemas/` (`alert.v1`, `wallet_risk.v1`, `symbol_features_1m.v1`), **bỏ `_id`** và các field nội bộ (`alert_ids` của case, `computed_at` datetime của TTL) |
| Thời gian | Giữ nguyên `*_ts_us` (số nguyên µs UTC). UI tự format. API không trả chuỗi ngày giờ |
| Không tính lại feature | API chỉ đọc Mongo. Feature và rule nằm ở R3/R4 (`cryptoguard_common.features`) |
| Phân trang | Cursor opaque (base64url của `[detected_at_ts_us, _id]`), không dùng `skip` (chậm và không ổn định khi có dữ liệu mới) |
| Lỗi | `400` tham số sai (`{"detail": "..."}`), `404` không tồn tại, `501` chưa triển khai |
| Live vs replay | API **chỉ đọc `alerts` (live)**. Replay nằm ở `alerts_replay` và không có route nào trả ra cho dashboard chính |

## 2. Endpoint

| Method | Path | Tham số chính | Trả về | Index Mongo | Task |
|---|---|---|---|---|---|
| GET | `/health` | | `{"status":"ok"}` | | MLS-03 ✅ |
| GET | `/alerts` | `symbol`, `exchange`, `alert_type`, `min_risk` (0–1), `from_ts_us`, `to_ts_us`, `limit` (≤500, mặc định 50), `cursor` | `{"items":[Alert…], "next_cursor": str\|null}` | `detected_at_ts_us desc`; `symbol+detected_at`; `alert_type+risk_score` | MLS-03 |
| GET | `/alerts/{alert_id}` | | Alert v1 | `_id` | MLS-03 |
| GET | `/cases` | `status` (`open`\|`closed`), `symbol`, `limit` (≤200) | `{"items":[Case…]}` sắp theo `last_alert_ts_us desc` (hoặc `max_risk desc` khi `status=open`) | `last_alert_ts_us`; `symbol+last`; `status+max_risk` | MLS-05 |
| GET | `/cases/{case_id}` | | `{"case":{…}, "alerts":[Alert…], "features":[SymbolFeatures…]}` (xem §2.1) | `_id` ; `alerts.case_id+window_start` ; `symbol_features_recent` | MLS-05 |
| GET | `/symbols/{symbol}/features` | `exchange` (mặc định `ALL`), `from_ts_us`, `to_ts_us`, `limit` (≤2000) | `{"items":[SymbolFeatures1m…]}` tăng dần theo `window_start_ts_us` | `symbol+exchange+window_start` (unique) | MLS-05 |
| GET | `/wallets/{address}/risk` | `address` = `0x` + 40 ký tự hex thường | WalletRisk v1; `404` nếu chưa từng thấy | `_id` | MLS-07 |
| GET | `/wallets/{address}/graph` | `hops` (1–3) | nodes/edges quanh ví (P4, tùy chọn) | Trino hoặc Neo4j | MLS-07 |
| WS | `/ws/alerts` | `symbol`, `alert_type`, `min_risk` (query string) | stream các Alert v1 mới (xem §3) | poll `alerts` | MLS-05 |
| GET | `/` | | chuyển hướng tới `/ui/index.html` | | MLS-05 |
| GET | `/ui/*` | | file tĩnh của dashboard | | MLS-05 |
| GET | `/docs` | | OpenAPI (tự sinh bởi FastAPI) | | MLS-03 ✅ |

### 2.1 Trang case (`/cases/{case_id}`)

```json
{
  "case": {
    "case_id": "ABC-USDT:binance:1794812400000000",
    "symbol": "ABC-USDT", "exchange": "binance", "status": "open",
    "first_alert_ts_us": 1794812400000000, "last_alert_ts_us": 1794812460000000,
    "max_risk": 0.93, "alert_types": ["PUMP_SUSPECTED"], "alert_count": 2
  },
  "alerts":   [ /* Alert v1, sắp theo window_start_ts_us tăng dần */ ],
  "features": [ /* SymbolFeatures1m v1 trong [first − 30 phút, last + 30 phút] */ ]
}
```

`alert_ids` (dùng để idempotent, xem `sink_logic.py`) **không** xuất hiện trong response.

### 2.2 Ví dụ

```bash
curl -s "localhost:8000/alerts?symbol=ABC-USDT&min_risk=0.7&limit=2"
# {"items":[{...Alert v1...},{...}],"next_cursor":"WzE3OTQ4MTI0NjAwMDAwMDAsICIzZjFjMmE5ZS04YjdkLTRjMWUtOWE1NS0wZDJiNmY3ZTFhMDEiXQ"}
curl -s "localhost:8000/alerts?symbol=ABC-USDT&min_risk=0.7&limit=2&cursor=WzE3…"   # trang kế
```

## 3. WebSocket `/ws/alerts`

- Server gửi **chỉ alert mới sau khi client kết nối** (không gửi backlog). Lịch sử đi qua `GET /alerts`.
- Mỗi message là một Alert v1 JSON (không có `_id`).
- Bộ lọc `symbol`, `alert_type`, `min_risk` áp dụng phía server.
- Cơ chế: server hỏi Mongo mỗi **1 s** cho alert có `detected_at_ts_us` mới hơn mốc đã gửi (xem ADR trong `serving/dashboard/DECISIONS.md`). Độ trễ mục tiêu: alert hiện trên UI **≤ 2 s** sau khi vào Mongo.
- Client tự kết nối lại với backoff (1 s → 2 s → … tối đa 10 s).
- Đóng với mã `1011` nếu Mongo lỗi liên tục (client nên hiện trạng thái "mất kết nối").

## 4. Ngân sách hiệu năng và quan sát

| Mục | Mục tiêu (local) |
|---|---|
| p95 mọi route đọc | < 300 ms với dữ liệu seed |
| Feed live | ≤ 2 s từ Mongo tới UI |
| Trang case mở | < 2 s |

Metric (prefix `cg_`): `cg_api_requests_total{route,status}`, `cg_api_latency_ms{route}` (histogram), `cg_ws_clients` (gauge). Label `route` dùng **template** (`/cases/{case_id}`), không dùng URL thực, để tránh bùng nổ cardinality.

## 5. Wireframe (3 trang + link Grafana)

Header chung: logo, link **Feed** · **Cases** · **Ví** · link tới Grafana (O7, O8) và Superset (O5).

### 5.1 Trang Feed (O1)

```
┌────────────────────────────────────────────────────────────────────────────┐
│ CryptoGuard   Feed   Cases   Ví          [Grafana ↗] [Dashboard thị trường ↗] ● Live │
├────────────────────────────────────────────────────────────────────────────┤
│ Loại: [Tất cả ▾]  Sàn: [Tất cả ▾]  Symbol: [____]  Rủi ro ≥ [0.70 ▾]         │
├────────────────────────────────────────────────────────────────────────────┤
│ ● CRITICAL 0.93  PUMP_SUSPECTED  ABC-USDT  binance   14:02:03 (2 s trước)   │
│    VOLUME_Z_HIGH 14.2 (≥5.0) · PRICE_SPIKE 64.1% (≥15) · TAKER_BUY 0.91      │
│    → Mở case ABC-USDT:binance:1794812400000000                              │
│ ● HIGH 0.78      PUMP_SUSPECTED  XYZ-USDT  binance   14:01:10                │
│    VOLUME_Z_HIGH 6.3 · PRICE_SPIKE 18.0%                                    │
│ ...                                                       [Tải thêm ↓]       │
└────────────────────────────────────────────────────────────────────────────┘
```

Alert mới hiện ở đầu danh sách và có viền nhấp nháy một lần. Thứ tự là `detected_at` giảm dần.

### 5.2 Trang case (O2)

```
┌────────────────────────────────────────────────────────────────────────────┐
│ ← Cases   ABC-USDT · binance · OPEN · max risk 0.93 · 2 alert              │
├────────────────────────────────────────────────────────────────────────────┤
│  Giá (close) và volume_usd theo phút, từ −30 đến +30 phút quanh case       │
│   ▁▂▃▅█▇▅▃▂▁      (đường giá)                                               │
│   ▂▂▃▇█▆▃▂▁▁      (cột volume, đỏ = window có alert)                        │
├────────────────────────────────────────────────────────────────────────────┤
│ Lý do                                                                       │
│  Code                  Giá trị   Ngưỡng   Alert                             │
│  VOLUME_Z_HIGH         14.2      5.0      14:01:00                         │
│  PRICE_SPIKE           64.12     15.0     14:01:00                         │
│  TAKER_BUY_DOMINANT    0.91      0.75     14:02:00                         │
├────────────────────────────────────────────────────────────────────────────┤
│ Alert trong case: [14:01:00 PUMP 0.93] [14:02:00 PUMP 0.88]                 │
└────────────────────────────────────────────────────────────────────────────┘
```

### 5.3 Trang ví (O3)

```
┌────────────────────────────────────────────────────────────────────────────┐
│ Ví  0x7f3a…0001     Rủi ro 0.62  (ngày dữ liệu: 2026-11-15)                  │
├────────────────────────────────────────────────────────────────────────────┤
│ Taint 0.50 · khoảng cách tới ví bẩn: 1 bước                                 │
│ Ví bẩn gần nhất: 0x1111…1111  nguồn: darklist                               │
│ Đường đi:  0x7f3a…0001 ──▶ 0x1111…1111 (darklist)                           │
│ Nhãn trực tiếp: (không có)     Là ví sàn: không                             │
│ Vào 3 ví · ra 41 ví · tổng vào $180,000 · tổng ra $179,500                  │
├────────────────────────────────────────────────────────────────────────────┤
│ (P4) [Xem đồ thị quanh ví]                                                  │
└────────────────────────────────────────────────────────────────────────────┘
```

Nguồn nhãn (OFAC, darklist) hiển thị cạnh mỗi nhãn để người điều tra biết dữ liệu đến từ đâu.

## 6. Phạm vi và câu hỏi mở

- Auth: không có trong MVP (dữ liệu công khai, chạy local). Nếu đưa lên cloud công khai, cần thêm auth ở P4 (ghi ADR).
- Grafana và Superset (O5, O7, O8) do R1 cài đặt. R5 thiết kế nội dung, nhưng API không phục vụ các dashboard này.
