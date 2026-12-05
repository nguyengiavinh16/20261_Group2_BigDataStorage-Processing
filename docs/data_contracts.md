# Data contracts: "hợp đồng dữ liệu" giữa các mảng

> Hãy hình dung 5 người cùng lắp một dây chuyền. Người 2 đưa hộp cho Người 3, nên cả hai phải
> thống nhất trước hộp to bao nhiêu và bên trong đựng gì. Tài liệu này là bản thỏa thuận đó.
> **Ai muốn đổi tên trường, tên topic hay tên bảng thì phải sửa file này trước, báo cả nhóm, rồi mới sửa code.**

Các hằng số trong tài liệu này cũng có trong code:
- Tên topic: [`common/topics.py`](../common/topics.py)
- Schema bản ghi: [`common/schemas.py`](../common/schemas.py), [`common/avro/`](../common/avro)
- Danh sách cặp coin theo dõi: [`config/pairs.yaml`](../config/pairs.yaml)

---

## 1. Kafka topics

Mọi message đều là **JSON UTF-8**. Message key là chuỗi UTF-8.

| Topic | Key | Ghi bởi | Đọc bởi | Nội dung |
|---|---|---|---|---|
| `raw.trades.binance` / `.coinbase` / `.kraken` / `.okx` | symbol gốc của sàn (`PEPEUSDT`, `BTC-USD`) | Collectors | Normalizer, S3 sink | Raw envelope (mục 2) |
| `raw.depth.binance` (nâng cao) | symbol gốc | Collector depth | Spoofing detector | Raw envelope |
| `raw.eth.transfers` | token_address | ETH collector | Normalizer on-chain | Raw envelope |
| `canonical.trades` | symbol chung (`PEPE-USDT`) | Normalizer | Detector, S3 sink | Canonical trade v2 (mục 3) |
| `canonical.eth.transfers` | token_address | Normalizer on-chain | Detector (nâng cao), S3 sink | Canonical transfer (mục 4) |
| `features.symbol_1m` | `exchange:symbol` | Detector | Redis sink, dashboard | Feature theo cửa sổ (mục 5) |
| `alerts` | `symbol` | Detector | Mongo sink, FastAPI | Alert (mục 6) |
| `dlq.trades`, `dlq.eth` | source | Normalizer | Data quality | DLQ record (mục 7) |
| `late.trades` | symbol chung | Detector | Data quality | Canonical trade đến muộn hơn watermark |

Cấu hình mặc định: 6 partition cho `raw.*` và `canonical.*`, 3 partition cho các topic còn lại,
retention 7 ngày (`dlq.*` 14 ngày).

## 2. Raw envelope (topic `raw.*`)

Collector **không sửa** dữ liệu gốc. Nó chỉ bọc dữ liệu gốc trong một "phong bì":

```json
{
  "source": "binance",
  "channel": "trade",
  "ingest_ts": "2026-11-16T07:00:00.190Z",
  "ingest_ts_ms": 1794812400190,
  "collector_id": "binance-7f9c",
  "payload": { "e": "trade", "s": "PEPEUSDT", "t": 512334901, "p": "0.00002011", "q": "5000000", "T": 1794812400121, "m": false }
}
```

## 3. Canonical trade v2 (topic `canonical.trades`)

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `event_id` | string | `"{exchange}:{native_symbol}:{trade_id}"`, khóa để loại trùng |
| `exchange` | string | `binance`, `coinbase`, `kraken`, `okx` |
| `symbol` | string | Mã chung dạng `BASE-QUOTE`, ví dụ `PEPE-USDT` |
| `base`, `quote` | string | `PEPE`, `USDT` (Kraken `XBT` được đổi thành `BTC`) |
| `trade_id` | string | ID trade của sàn |
| `price` | float | Giá |
| `qty` | float | Khối lượng (đơn vị base) |
| `quote_qty` | float | `price * qty` |
| `quote_qty_usd` | float \| null | Giá trị USD. Quote là USD/USDT/USDC thì bằng `quote_qty`, còn lại là `null` ở MVP |
| `taker_side` | `"buy"` \| `"sell"` | Chiều của **taker** (bên chủ động), đã chuẩn hóa |
| `event_ts` | string ISO-8601 UTC | Thời điểm khớp lệnh |
| `event_ts_ms` | int | Như trên nhưng ở dạng epoch mili giây (để Flink dùng làm event-time) |
| `ingest_ts` | string ISO-8601 UTC | Thời điểm collector nhận |
| `source_mode` | `"live"` \| `"replay"` | Dữ liệu sống hay phát lại từ lịch sử |
| `schema_version` | int | Luôn là `2` |

## 4. Canonical ETH transfer (topic `canonical.eth.transfers`)

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `event_id` | string | `"{tx_hash}:{log_index}"` |
| `block_number`, `log_index` | int | |
| `block_ts` | string ISO UTC | |
| `tx_hash` | string | |
| `token_address` | string (lowercase) | |
| `token_symbol` | string | Lấy từ `token_registry` |
| `from_address`, `to_address` | string (lowercase) | |
| `amount` | float | Đã chia `10^decimals` |
| `amount_usd` | float \| null | |
| `confirmations` | int | Số block xác nhận lúc phát ra |
| `removed` | bool | `true` nghĩa là bản ghi bị hủy do reorg ("retract") |
| `schema_version` | int | `1` |

## 5. Feature theo cửa sổ (topic `features.symbol_1m`, bảng `gold.symbol_minute_features`)

| Trường | Ý nghĩa |
|---|---|
| `exchange`, `symbol` | |
| `window_start`, `window_end` | ISO UTC |
| `window_size_s` | 60 hoặc 300 |
| `trade_count` | Số trade trong cửa sổ |
| `volume_base`, `volume_usd` | Tổng khối lượng |
| `open`, `high`, `low`, `close`, `vwap` | Giá |
| `price_change_pct` | `(close - open) / open * 100` |
| `taker_buy_ratio` | `volume_usd của taker mua / volume_usd`, nằm trong [0, 1] |
| `baseline_mean_usd`, `baseline_std_usd` | Volume bình thường của cùng giờ trong 7 ngày trước |
| `volume_z` | `(volume_usd - baseline_mean_usd) / baseline_std_usd` |
| `incomplete` | `true` nếu cửa sổ có gap trade_id (thiếu dữ liệu) |

## 6. Alert (topic `alerts`, collection MongoDB `alerts`)

```json
{
  "alert_id": "6f1c…",
  "case_id": "binance:ABC-USDT:2026-11-16T07:01",
  "alert_type": "PUMP_SUSPECTED",
  "exchange": "binance",
  "symbol": "ABC-USDT",
  "risk_score": 0.93,
  "severity": "high",
  "reasons": [
    {"code": "VOLUME_Z", "value": 14.2, "threshold": 5.0, "text": "Volume gấp 14.2 độ lệch chuẩn so với bình thường"},
    {"code": "PRICE_CHANGE", "value": 64.0, "threshold": 15.0, "text": "Giá tăng 64% trong 1 phút"}
  ],
  "features": { "...": "bản sao feature của cửa sổ gây ra alert" },
  "window_start": "2026-11-16T07:00:00Z",
  "window_end": "2026-11-16T07:01:00Z",
  "detected_at": "2026-11-16T07:01:05.300Z",
  "event_to_alert_ms": 5179,
  "detector_version": "rules-1.0",
  "model_version": null,
  "source_mode": "replay",
  "schema_version": 1
}
```

`alert_type` có các giá trị `PUMP_SUSPECTED`, `DUMP_PHASE`, `WASH_TRADING_SUSPECTED`,
`CROSS_VENUE_DIVERGENCE`, `SPOOFING_SUSPECTED`.
`severity` có 3 mức: `low` (dưới 0.5), `medium` (0.5–0.8), `high` (từ 0.8 trở lên).

## 7. DLQ record (topic `dlq.*`)

```json
{"source": "okx", "reason": "MISSING_FIELD:px", "stage": "normalizer", "failed_at": "…Z", "raw": { "...": "envelope gốc" }}
```

## 8. Redis (dữ liệu tra cứu nhanh)

| Key | Kiểu | Nội dung | Ghi bởi | Đọc bởi |
|---|---|---|---|---|
| `wallet_risk:{address}` | hash | `score`, `hops`, `nearest_bad`, `path` (JSON list), `sources`, `updated_at` | Batch graph | Detector, API |
| `wallet_neighbors:{address}` | string JSON | Subgraph 2-hop quanh ví (`nodes`, `edges`, `related_wallets`) phục vụ O4 | Batch graph | API |
| `inflow:risky:{exchange}` | ZSET | Score = `event_ts_ms`, member = JSON giao dịch từ ví rủi ro nạp vào ví sàn | `eth_inflow_tracker` | Detector |
| `baseline:{exchange}:{symbol}:{hour_of_week}` | hash | `mean_usd`, `std_usd`, `n` | Batch (Spark) | Detector |
| `features:last:{exchange}:{symbol}` | string JSON | Feature mới nhất | Detector / Feature sink | API |
| `news:recent:{base}` | string JSON | Danh sách timestamp/URL tin tức GDELT gần nhất của đồng coin | Airflow GDELT DAG | Detector |
| `model:pump:current` | string | Phiên bản model đang dùng (`models:/pump_detector/3`) | ML | Detector |

`hour_of_week` = `weekday * 24 + hour`, tính theo UTC, nằm trong khoảng 0–167 (thứ Hai 00h = 0).
Địa chỉ ví luôn viết **chữ thường**.

## 9. MongoDB (database `cryptoguard`)

| Collection | Nội dung | Index |
|---|---|---|
| `alerts` | Alert ở mục 6 | `detected_at`, `(symbol, detected_at)`, `case_id`, `alert_type` |
| `cases` | `case_id`, `exchange`, `symbol`, `status`, `alert_ids`, `first_alert_at`, `last_alert_at`, `max_risk`, `types` | `case_id` (unique), `last_alert_at` |
| `dq_reports` | Báo cáo data quality theo nguồn và ngày | `(source, date)` |

## 10. MinIO (Bronze) và Iceberg (Silver/Gold)

**Buckets:** `bronze` (file gốc), `warehouse` (bảng Iceberg), `mlflow` (artifact của model).

**Đường dẫn Bronze:**

```
bronze/binance_vision/{trades|klines_1m}/symbol={SYMBOL}/date={YYYY-MM-DD}/{file}.zip
bronze/aws_eth/token_transfers/date={YYYY-MM-DD}/{file}.parquet
bronze/ofac/date={YYYY-MM-DD}/sdn_advanced.xml
bronze/darklist/date={YYYY-MM-DD}/darklist.json
bronze/pump_dataset/{file}
bronze/gdelt/date={YYYY-MM-DD}/{file}.zip
bronze/kafka/{topic}/date={YYYY-MM-DD}/hour={HH}/{file}.jsonl
```

**Iceberg catalog:** tên `lake`, loại JDBC (metadata lưu trong Postgres), dữ liệu nằm ở `s3://warehouse/`.

| Bảng | Cột chính | Partition |
|---|---|---|
| `lake.ref.symbol_map` | `exchange, native_symbol, symbol, base, quote` | |
| `lake.ref.token_registry` | `token_address, symbol, decimals, is_stable` | |
| `lake.ref.exchange_wallets` | `address, exchange, label, source` | |
| `lake.silver.trades` | các trường canonical trade + `date` | `exchange, date` |
| `lake.silver.minute_price` | `token, minute_ts, price_usd` | `days(minute_ts)` |
| `lake.silver.token_transfers_usd` | các trường của mục 4 + `date` | `date` |
| `lake.silver.labels` | `address, chain, label_type, source, confidence, valid_from, valid_to, details` | |
| `lake.silver.pump_events` | `pump_id, exchange, symbol, announced_at, source` | |
| `lake.gold.symbol_minute_features` | các trường của mục 5 + `date` | `date` |
| `lake.gold.wallet_edges` | `src, dst, total_usd, tx_count, first_ts, last_ts` | |
| `lake.gold.wallet_risk` | `address, risk_score, taint_score, hops_to_bad, nearest_bad, path, pagerank, fan_in, fan_out, is_exchange, computed_at` | |
| `lake.gold.pump_cases` | `case_id, exchange, symbol, start_ts, end_ts, is_true_pump, matched_pump_id` | |
| `lake.gold.dq_daily` | `source, date, records, dup_pct, schema_error_pct, gaps, p95_lag_ms, dlq_count` | `date` |

## 11. REST API (FastAPI, cổng 8000)

| Method | Path | Mô tả |
|---|---|---|
| GET | `/health` | Kiểm tra API còn sống |
| GET | `/alerts?symbol=&type=&since=&min_risk=&limit=` | Danh sách alert (hỗ trợ lọc `symbol` theo chuỗi con không phân biệt hoa/thường) |
| GET | `/alerts/{alert_id}` | Chi tiết một alert |
| WS | `/ws/alerts` | Đẩy alert mới theo thời gian thực |
| GET | `/cases?status=&limit=` | Danh sách case |
| GET | `/cases/{case_id}` | Case cùng các alert và feature trước/sau (O2) |
| PATCH | `/cases/{case_id}` | Cập nhật trạng thái case (`open` \| `investigating` \| `closed`) |
| GET | `/wallets/{address}/risk` | Điểm rủi ro ví (O3) |
| GET | `/wallets/{address}/subgraph?max_hops=2` | Đồ thị con điều tra dòng tiền quanh ví (O4) |
| GET | `/symbols/{symbol}/features?exchange=&limit=` | Feature gần nhất của một coin |
| GET | `/market/overview?limit=20` | Top coin bất thường & dữ liệu heatmap (O5) |
| GET | `/market/cross-venue?limit=20` | So sánh khối lượng & độ lệch giá liên sàn (O5) |
| GET | `/evaluation/report` | Báo cáo đánh giá Rule vs ML (O6) |
| GET | `/dq/reports?source=&date=` | Báo cáo data quality (O7) |
| GET | `/ui` | Dashboard web |
