# Exchange & On-Chain Stream Sources (ING-01 / ING-09)

Reference specification for live WebSocket collectors (`ingest/src/collectors/`), pure adapters (`streaming/normalizer/src/normalizer/`), replay (`ingest/src/replay/`), and Bronze archiving (`ingest/src/archiver/`).

---

## 1. Centralized Exchanges (CEX)

| Exchange | Collector | WS Endpoint (`config/base.yaml`) | Channel / Stream | Timestamp Format | `taker_side` Semantics | Gap / Sequence Rule | Connection Lifecycle |
|---|---|---|---|---|---|---|---|
| **Binance** | `BinanceCollector` | `wss://stream.binance.com:9443/stream` | `<symbol>@trade` | Epoch ms (`data.T`) -> `epoch_to_us` | `data.m == true` (buyer is market maker) -> `"sell"`, `false` -> `"buy"` | `data.t` monotonic `+1` per `s` | Server drops after 24h; `BaseCollector` rotates at `max_connection_hours: 23`. WS pings answered automatically by `websockets`. |
| **Binance Depth** | `BinanceDepthCollector` | `wss://stream.binance.com:9443/stream` | `<symbol>@depth20@1000ms` | Envelope `ingest_ts_us` | N/A (order book snapshot) | Snapshots (`lastUpdateId`) do **not** increment by `+1` -> skip contiguous `+1` check; diff-depth (`U`..`u`) uses span `u - U + 1`. | Same 24h rotation as Binance trade stream. |
| **OKX** | `OkxCollector` | `wss://ws.okx.com:8443/ws/v5/public` | `{"channel": "trades", "instId": ...}` | String epoch ms (`d.ts`) -> `epoch_to_us` | `d.side` directly (`buy`/`sell` = taker order direction) | `d.tradeId` with step `max(1, int(d.count))` per `instId`; plain-text `"pong"` filtered before JSON parsing. | Client sends plain-text `"ping"` every 20s (< 30s idle timeout); server replies `"pong"`. |
| **Coinbase** | `CoinbaseCollector` | `wss://ws-feed.exchange.coinbase.com` | `channels: ["matches"]` | ISO-8601 (`time`) -> `iso_to_us` | `side` is **maker** resting side -> inverted (`"buy"` -> `"sell"`, `"sell"` -> `"buy"`) | `trade_id` per `product_id` (not L3 `sequence`) | Subscribe JSON sent on connect; exponential backoff + jitter reconnect. |
| **Kraken v2** | `KrakenCollector` | `wss://ws.kraken.com/v2` | `channel: "trade"`, `snapshot: false` | ISO-8601 (`timestamp`) -> `iso_to_us` | `side` directly (`buy`/`sell` = taker order direction) | `trade_id` across all items in `data[]` | Subscribe JSON sent on connect; v2 requires ISO symbols (`BTC/USD`, not `XBT/USD`). |

### Official Documentation References
- **Binance Spot WebSocket Streams (Trade Streams):** <https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams#trade-streams> (`m`: *"Is the buyer the market maker?"* -> `true` means buyer rested on book, so aggressor/taker sold).
- **OKX API v5 WebSocket Public Channels (`trades` & heartbeat):** <https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-trades-channel> (`side`: taker direction `"buy"`/`"sell"`; `count`: aggregated trades in bucket; client `"ping"` -> server `"pong"`).
- **Coinbase Exchange WebSocket (`matches` channel):** <https://docs.cdp.coinbase.com/exchange/docs/websocket-channels#match> (`side` indicates maker side: `"sell"` maker = up-tick taker buy, `"buy"` maker = down-tick taker sell).
- **Kraken WebSocket v2 (`trade` channel):** <https://docs.kraken.com/api/docs/websocket-v2/trade> (`side`: taker side `"buy"`/`"sell"`; ISO symbol format `BTC/USD`, `ETH/USD`).

---

## 2. Live Captured Samples (`contracts/samples/captured/`)

All samples were captured live from public WebSocket endpoints and kept under 200 KB:

- **Binance (`contracts/samples/captured/binance.jsonl`):**
  ```json
  {"stream":"btcusdt@trade","data":{"e":"trade","E":1797349527172,"s":"BTCUSDT","t":7034802348,"p":"45018.80000000","q":"0.02200000","T":1797349527172,"m":false,"M":true}}
  ```
- **OKX (`contracts/samples/captured/okx.jsonl`):**
  Notice/subscribe acks, plain-text `pong`, and aggregated `trades` frames (`count` explains `tradeId` step):
  ```json
  {"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"},"connId":"68b5d4de"}
  ```
  ```json
  {"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"1107237316","px":"45025.3","sz":"0.0268","side":"sell","ts":"1797349528359","count":"2","source":"0","seqId":87291456991}]}
  ```
- **Coinbase (`contracts/samples/captured/coinbase.jsonl`):**
  ```json
  {"type":"match","trade_id":1187466137,"maker_order_id":"a668d84a-cd27-4c7d-b379-2c9a8be47107","taker_order_id":"7e4ed8be-6c0c-4f71-b447-168f5a49f585","side":"sell","size":"0.00011415","price":"44957.02","product_id":"BTC-USD","sequence":141970167931,"time":"2026-12-15T15:45:27.796647Z"}
  ```
- **Kraken v2 (`contracts/samples/captured/kraken.jsonl`):**
  ```json
  {"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"sell","price":44972.1,"qty":0.0001,"ord_type":"limit","trade_id":121800001,"timestamp":"2026-12-15T15:45:36.810051Z"},{"symbol":"BTC/USD","side":"sell","price":44971.5,"qty":0.00037788,"ord_type":"limit","trade_id":121800002,"timestamp":"2026-12-15T15:45:36.810051Z"}]}
  ```

---

## 3. Dirty Data, Dedup & DLQ Policy

- Native symbols not present in `contracts/reference/symbol_map.csv` are never guessed: adapters raise `AdapterError("UNKNOWN_SYMBOL", ...)` and records route to `dlq.normalizer.v1`.
- Non-JSON payloads, invalid `raw_envelope.v1` shapes, missing required fields, boolean `price`/`qty`, or non-positive/non-finite numbers route to `dlq.normalizer.v1` with Kafka coordinates (`source_topic`, `source_partition`, `source_offset`, `source_key`).
- Trade deduplication uses a 10-minute TTL (`StateTtlConfig` in PyFlink, `TtlDedupSet` in Python) keyed on `event_id = "<exchange>:<native_symbol>:<trade_id>"`.
- Envelope `seq` gaps are tracked per `(source, conn_id)` to distinguish collector-to-Kafka drops from exchange reconnects.

---

## 4. Ethereum On-Chain (`EthRpcCollector` + `normalizer/onchain.py`)

- **Endpoint:** `wss://ethereum-rpc.publicnode.com` (`config/base.yaml` -> `ethereum.ws_url`)
- **Subscriptions:**
  1. `eth_subscribe("logs", {"address": [tracked_tokens], "topics": [TRANSFER_TOPIC]})` where `TRANSFER_TOPIC = 0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef` (`Transfer(address,address,uint256)`).
  2. `eth_subscribe("newHeads")` published with Kafka key `"new_head"` (preserving block order in one partition).
- **Normalizer state & lifecycle (`normalizer/onchain.py` + `normalizer/job.py`):**
  - `newHeads` updates checkpointed `eth_head_block` and `eth_block_timestamps[block_number]` (cached from header `timestamp`).
  - `transfer_log` resolves `block_ts_us` from `blockTimestamp`, then `eth_block_timestamps[block_number]`, falling back to `ingest_ts_us` only if neither exists.
  - Transfers with fewer than `ethereum.confirmations` (12) confirmations emit `status = "pending"` and stay in checkpointed `eth_pending_transfers` state until `newHeads` advances `head_block_number - block_number + 1 >= confirmations`, promoting them to `status = "confirmed"`.
  - Chain reorgs (`removed: true`) clear pending state and emit `status = "retracted"`.
  - On-chain dedup keys on `f"{event_id}:{status}"` so `pending` -> `confirmed` -> `retracted` transitions emit cleanly while duplicate deliveries of the same `(event_id, status)` are dropped.

---

## 5. R2 Prometheus Metrics Inventory (ING-09, for R1 Grafana & R4 O7)

| Metric Name | Labels | Type | Component | Meaning |
|---|---|---|---|---|
| `cg_collector_messages_total` | `source` | Counter | `collectors` | Data messages published to `raw.*` |
| `cg_collector_control_messages_total` | `source` | Counter | `collectors` | Control/ack/heartbeat (`pong`) frames ignored |
| `cg_collector_reconnects_total` | `source`, `reason` | Counter | `collectors` | WebSocket reconnects (`rotation` or exception type) |
| `cg_collector_gaps_total` | `source` | Counter | `collectors` | Sequence gaps observed at collector ingress |
| `cg_collector_connected` | `source` | Gauge | `collectors` | WebSocket connection state (`1` = up, `0` = down) |
| `cg_collector_last_message_ts_seconds` | `source` | Gauge | `collectors` | Unix timestamp (s) of last received data message |
| `cg_normalizer_records_total` | `exchange` | Counter | `normalizer` | Canonical records emitted (`binance`, `okx`, ..., `eth_rpc`) |
| `cg_normalizer_dlq_total` | `error_type` | Counter | `normalizer` | Records routed to `dlq.normalizer.v1` |
| `cg_normalizer_duplicates_total` | `exchange` | Counter | `normalizer` | Duplicate records dropped by TTL dedup |
| `cg_normalizer_gaps_total` | `exchange` | Counter | `normalizer` | Sequence gaps observed in normalizer |
| `cg_normalizer_ingest_lag_ms` | `le` (histogram) | Histogram | `normalizer` | `ingest_ts_us - event_ts_us` in ms (p50/p95) |
| `cg_archiver_objects_written_total` | `topic` | Counter | `archiver` | `.jsonl.gz` Bronze objects written to S3/MinIO |
| `cg_archiver_records_written_total` | `topic` | Counter | `archiver` | Total records archived to Bronze |
| `cg_archiver_flush_errors_total` | `topic` | Counter | `archiver` | Bronze object write failures before offset commit |
