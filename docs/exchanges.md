# Exchange & On-Chain Stream Sources (ING-01 / ING-09)

Reference specification for live WebSocket collectors (`ingest/src/collectors/`), pure adapters (`streaming/normalizer/src/normalizer/`), replay (`ingest/src/replay/`), and Bronze archiving (`ingest/src/archiver/`).

---

## 1. Centralized Exchanges (CEX)

| Exchange | Collector | WS Endpoint (`config/base.yaml`) | Channel / Stream | Timestamp Format | `taker_side` Semantics | Gap / Sequence Rule | Connection & Rate Limits |
|---|---|---|---|---|---|---|---|
| **Binance** | `BinanceCollector` | `wss://stream.binance.com:9443/stream` | `<symbol>@trade` | Epoch ms (`data.T`) -> `epoch_to_us` | `data.m == true` (buyer is market maker) -> `"sell"`, `false` -> `"buy"` | `data.t` monotonic `+1` per `s` | Max 24h connection (`BaseCollector` rotates at 23h); max 5 incoming msg/s (ping/sub), max 1024 streams/conn; 300 conn attempts / 5 min / IP. |
| **OKX** | `OkxCollector` | `wss://ws.okx.com:8443/ws/v5/public` (port `443` recommended; see note below) | `{"channel": "trades", "instId": ...}` (`trades-all` supported on `/ws/v5/business`) | String epoch ms (`d.ts`) -> `epoch_to_us` | `d.side` directly (`buy`/`sell` = taker order direction) | `d.tradeId` with step `max(1, int(d.count))` per `instId`; plain-text `"pong"` filtered before JSON parsing | Client sends plain-text `"ping"` every 20s (< 30s idle timeout); max 3 conn/s, 480 subscribe/msg per hour per connection; 100 channels/conn. |
| **Coinbase** | `CoinbaseCollector` | `wss://ws-feed.exchange.coinbase.com` | `channels: ["matches"]` | ISO-8601 (`time`) -> `iso_to_us` | `side` is **maker** resting side -> inverted (`"buy"` -> `"sell"`, `"sell"` -> `"buy"`) | `trade_id` per `product_id` (not L3 `sequence`) | Unauthenticated feed: max 8 msg/s subscribe rate, max 750 subscriptions/conn; exponential backoff + jitter on errors/disconnects. |
| **Kraken v2** | `KrakenCollector` | `wss://ws.kraken.com/v2` | `channel: "trade"`, `snapshot: false` | ISO-8601 (`timestamp`) -> `iso_to_us` | `side` directly (`buy`/`sell` = taker order direction) | `trade_id` across all items in `data[]` | ISO symbols (`BTC/USD`, not `XBT/USD`); max 150 active connections per IP; subscribe frames throttled gently on connect. |

> [!NOTE]
> **OKX `trades` vs `trades-all` & Port 443:**
> - **MVP decision (`trades`):** MVP keeps `channel: "trades"` on `/ws/v5/public` so all public feeds share one unauthenticated public endpoint. Because `trades` aggregates simultaneous fills into buckets (`count` ≥ 1, observed ~19% fewer records than raw fills on BTC-USDT/ETH-USDT), R3/R4 should treat `quote_qty_usd` / volume as exact while noting that OKX trade *counts* represent aggregated trade buckets rather than individual fills. `OkxCollector` also supports `trades-all` automatically when configured with `/ws/v5/business` (`channel: "trades-all"`), if unaggregated tick-by-tick fills are needed in P4.
> - **Port 8443 notice:** Live OKX capture emits `{"event":"notice","code":"64010","msg":"WebSocket port 8443 will be retired soon. Please migrate to port 443."}`. R1 owns `config/base.yaml` and should update `exchanges.okx.ws_url` to `wss://ws.okx.com/ws/v5/public`.
> - **Order-book depth (ING-13 / P4):** Implemented in R2 (`BinanceDepthCollector`, `futures_bronze.py`, `normalizer/depth.py`, `replay/book_depth.py`). Awaits an additive `contracts/kafka-topics.yaml` PR to register `raw.depth.binance.v1` and `replay.raw.depth.binance.v1` (with R3/R4 review).

### Official Documentation References
- **Binance Spot WebSocket Streams (Trade Streams & Limits):** <https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams#trade-streams> (`m`: *"Is the buyer the market maker?"* -> `true` means buyer rested on book, so aggressor/taker sold).
- **OKX API v5 WebSocket Public Channels (`trades` & heartbeat):** <https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-trades-channel> (`side`: taker direction `"buy"`/`"sell"`; `count`: aggregated trades in bucket; client `"ping"` -> server `"pong"`).
- **Coinbase Exchange WebSocket (`matches` channel):** <https://docs.cdp.coinbase.com/exchange/docs/websocket-channels#match> (`side` indicates maker side: `"sell"` maker = up-tick taker buy, `"buy"` maker = down-tick taker sell).
- **Kraken WebSocket v2 (`trade` channel):** <https://docs.kraken.com/api/docs/websocket-v2/trade> (`side`: taker side `"buy"`/`"sell"`; ISO symbol format `BTC/USD`, `ETH/USD`).

---

## 2. Live Captured Samples (`contracts/samples/captured/`)

All samples were captured live from public WebSocket endpoints and kept under 200 KB:

- **Binance (`contracts/samples/captured/binance.jsonl`):** Live `BTCUSDT` + `ETHUSDT` `@trade` frames covering both `m=false` (taker buy) and `m=true` (taker sell).
- **OKX (`contracts/samples/captured/okx.jsonl`):** ≥ 100 frames including notice/subscribe acks, plain-text `pong`, and aggregated `trades` for `BTC-USDT` and `ETH-USDT` (`count` explains `tradeId` step).
- **Coinbase (`contracts/samples/captured/coinbase.jsonl`):** Subscribe ack + live `BTC-USD` `match` frames verifying maker-to-taker `side` inversion.
- **Kraken v2 (`contracts/samples/captured/kraken.jsonl`):** Status, subscribe acks, heartbeats, and `BTC/USD` `trade` frames.
- **Ethereum RPC (`contracts/samples/captured/eth_rpc.jsonl`):** Subscribe acks, live `newHeads`, and live ERC-20 `Transfer` logs for tracked tokens (`USDT`, `USDC`, `WETH`).

---

## 3. Dirty Data, Dedup & DLQ Policy

- Native symbols not present in `contracts/reference/symbol_map.csv` are never guessed: adapters raise `AdapterError("UNKNOWN_SYMBOL", ...)` and records route to `dlq.normalizer.v1`.
- Multi-trade frames (OKX, Kraken) isolate errors **per trade item** (`adapt_payload_items`): one invalid trade routes to `dlq.normalizer.v1` while valid trades in the same frame still emit to `canonical.trades.v1`.
- Non-JSON payloads, invalid `raw_envelope.v1` shapes, missing required fields, boolean `price`/`qty`, non-positive/non-finite numbers, and invalid `side` values route to `dlq.normalizer.v1` with Kafka coordinates (`source_topic`, `source_partition`, `source_offset`, `source_key`).
- Trade deduplication uses a 10-minute TTL (`StateTtlConfig` in PyFlink, `TtlDedupSet` in Python) keyed on `event_id = "<exchange>:<native_symbol>:<trade_id>"`, partitioned by `(exchange, native_symbol)` so per-symbol ordering is preserved even when parallelism > 1.
- Events falling behind `watermark - allowed_lateness` (`5s + 30s` by default) are routed to `dlq.normalizer.v1` with `error_type = "LATE_EVENT"`.
- Envelope `seq` is assigned and verified per `(source, conn_id, stream_key)` (native symbol / token address / channel) so multi-symbol connections partitioned by symbol in Kafka never produce cross-partition false `seq` gaps.

---

## 4. Ethereum On-Chain (`EthRpcCollector` + `normalizer/onchain.py`)

- **Endpoint & Limits:** `wss://ethereum-rpc.publicnode.com` (`config/base.yaml` -> `ethereum.ws_url`); public RPC nodes enforce per-IP connection/subscription limits and drop idle sockets, so `BaseCollector` reconnects with exponential backoff + jitter and treats JSON-RPC `error` responses as `SubscriptionError`.
- **Subscriptions:**
  1. `eth_subscribe("logs", {"address": [tracked_tokens], "topics": [TRANSFER_TOPIC]})` where `TRANSFER_TOPIC = 0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef` (`Transfer(address,address,uint256)`).
  2. `eth_subscribe("newHeads")` published with synthetic sentinel Kafka key `"new_head"`. Because `transfer_log` messages are keyed by `token_address`, `"new_head"` only preserves order among head notifications on its own partition—not cross-partition ordering with transfer logs.
- **Normalizer state & lifecycle (`normalizer/onchain.py` + `normalizer/job.py`):**
  - `newHeads` updates checkpointed `eth_head_block` and `eth_block_timestamps[block_number]` (cached from header `timestamp`, 60-minute TTL in Flink).
  - `transfer_log` resolves `block_ts_us` from `blockTimestamp`, then `eth_block_timestamps[block_number]`, falling back to `ingest_ts_us` only if neither exists.
  - Transfers with fewer than `ethereum.confirmations` (12) confirmations emit `status = "pending"` and stay in checkpointed `eth_pending_transfers` state (60-minute TTL) until `newHeads` advances `head_block_number - block_number + 1 >= confirmations`, promoting them to `status = "confirmed"`.
  - Chain reorgs (`removed: true`) clear pending state, remove the prior `pending` dedup key for that `(event_id, block_number)`, and emit `status = "retracted"`.
  - On-chain dedup keys on `f"{event_id}:{block_number}:{status}"` so `pending` -> `confirmed` -> `retracted` -> re-included `pending` -> `confirmed` transitions all emit cleanly.
  - **Downstream R3/R4 contract note:** `canonical.onchain_transfers.v1` emits multiple lifecycle events per `event_id` (`pending`, then `confirmed` or `retracted`); consumers must upsert by `event_id` or filter `status == "confirmed"`.

---

## 5. R2 Prometheus Metrics Inventory (ING-09, for R1 Grafana & R4 O7)

| Metric Name | Labels | Type | Component | Meaning |
|---|---|---|---|---|
| `cg_collector_messages_total` | `source` | Counter | `collectors` | Data messages published to `raw.*` |
| `cg_collector_control_messages_total` | `source` | Counter | `collectors` | Control/ack/heartbeat (`pong`) frames ignored |
| `cg_collector_reconnects_total` | `source`, `reason` | Counter | `collectors` | WebSocket reconnects (`rotation`, `closed`, or exception type) |
| `cg_collector_gaps_total` | `source` | Counter | `collectors` | Sequence gaps observed at collector ingress |
| `cg_collector_delivery_errors_total` | `source` | Counter | `collectors` | Kafka producer delivery failures (`on_delivery`) |
| `cg_collector_connected` | `source` | Gauge | `collectors` | WebSocket connection state (`1` = up, `0` = down) |
| `cg_collector_last_message_ts_seconds` | `source` | Gauge | `collectors` | Unix timestamp (s) of last received data message |
| `cg_normalizer_records_total` | `exchange` | Counter | `normalizer` | Canonical records emitted (`binance`, `okx`, ..., `eth_rpc`) |
| `cg_normalizer_dlq_total` | `error_type` | Counter | `normalizer` | Records routed to `dlq.normalizer.v1` (incl. `LATE_EVENT`) |
| `cg_normalizer_duplicates_total` | `exchange` | Counter | `normalizer` | Duplicate records dropped by TTL dedup |
| `cg_normalizer_gaps_total` | `exchange`, `kind` | Counter | `normalizer` | Sequence gaps observed (`kind="seq"` or `"trade_id"`) |
| `cg_normalizer_ingest_lag_ms` | `le` (histogram) | Histogram | `normalizer` | `ingest_ts_us - event_ts_us` in ms (p50/p95) |
| `cg_archiver_objects_written_total` | `topic` | Counter | `archiver` | `.jsonl.gz` Bronze objects written to S3/MinIO |
| `cg_archiver_records_written_total` | `topic` | Counter | `archiver` | Total records archived to Bronze |
| `cg_archiver_flush_errors_total` | `topic` | Counter | `archiver` | Bronze object write failures before offset commit |

---

## 6. P4 Order Book Depth, Futures Derivatives & P2 Synthetic Replay

### Binance Live Depth (`BinanceDepthCollector`, ING-13)
- **Endpoint:** `wss://stream.binance.com:9443/stream?streams=<symbol>@<depth_stream>` (configurable via `--depth-stream` / `cfg["depth_stream"]`; default `depth20@1000ms`).
- **Stream modes:**
  - `depth20@1000ms` / `depth20@100ms` (partial book snapshot): payload contains `lastUpdateId`, `bids`, `asks` (no event timestamp `E`; stamped with `ingest_ts_us`). Matches R4 `cg_batch.orderbook`. `sequence_steps_of()` returns `[]` so jumping snapshot IDs never produce false gap alerts.
  - `depth@100ms` (diff depth): payload contains `e="depthUpdate"`, `E`, `s`, `U`, `u`, `b`, `a`. `sequence_steps_of()` tracks `(u, u - U + 1)` so `GapTracker` detects only true missing updates (`next_U > prev_u + 1`).
- **Topic note:** Targets `raw.depth.binance.v1` (`RawEnvelope v1`, `channel="depth"`). Must be registered in `contracts/kafka-topics.yaml` via PR before production cluster deployment; local `--stdout` or `--allow-unregistered-topic` works immediately.
- **Normalizer (`streaming/normalizer/src/normalizer/depth.py`):** `adapt_binance_depth_ws` and `normalize_depth_envelope` emit summary metrics (`best_bid`, `best_ask`, `mid_price`, `spread_bps`, `bid_qty_5/20`, `ask_qty_5/20`, `bid_notional_5/20`, `ask_notional_5/20`, `imbalance_5/20`) plus `bids`/`asks` levels; invalid messages route to `dlq.normalizer.v1` (`DlqRecord v1`). `NormalizerPipeline.process_depth_raw()` adds TTL dedup on `event_id` and Prometheus counters.

### Historical Depth & Derivatives Bronze Paths (`collectors/futures_bronze.py`)
| Dataset | Public Source URL | Bronze Path | Normalizer |
|---|---|---|---|
| Binance UM `bookDepth` | `data.binance.vision/data/futures/um/daily/bookDepth/<SYM>/<SYM>-bookDepth-YYYY-MM-DD.zip` | `bronze/binance_vision/futures_um/bookDepth/<SYM>/<DATE>.zip` | `normalize_book_depth_rows` |
| Binance UM `metrics` | `data.binance.vision/data/futures/um/daily/metrics/<SYM>/<SYM>-metrics-YYYY-MM-DD.zip` | `bronze/binance_vision/futures_um/metrics/<SYM>/<DATE>.zip` | `normalize_futures_metrics_row` |
| Tardis `book_snapshot_25` | `datasets.tardis.dev/v1/<exchange>/book_snapshot_25/YYYY/MM/DD/<SYM>.csv.gz` | `bronze/tardis/book_snapshot_25/<exchange>/<SYM>/<DATE>.csv.gz` | `normalize_tardis_book25_row` |

- `futures_bronze.py` enforces `cfg["data_budget"]["max_symbols"]` and `cfg["data_budget"]["max_days_history"]` unless `--override-budget` is passed, verifies `.CHECKSUM` SHA-256 digests for Binance Vision datasets, and skips already-downloaded files unless `--overwrite` is passed.
- `# VERIFY:` confirm exact CSV headers and Tardis free 1st-of-month exchange slugs against live downloads before batch ingestion.
- `replay/book_depth.py` streams `bookDepth` zips in ascending `(event_ts_us, event_id)` order strictly to a `replay.*` topic (`replay.raw.depth.binance.v1`), `--stdout`, or `--output-jsonl` (with optional `--wrap-envelope` producing `RawEnvelope v1`).

### P2 Synthetic Event Injection (`replay/synthetic.py` + `replay/binance_vision.py`)
- Generates deterministic, contract-validated `CanonicalTrade v1` events for `pump_and_dump` (price ramp, volume spike, taker-buy dominance, optional dump phase) and `wash_trading` (flat ±0.15% price, alternating sides, round lot sizes), plus calm `background` trades.
- Integrated into `replay.binance_vision` via `--inject-spec`, `--inject-pumps`, `--inject-wash`, `--inject-intensities`, `--inject-only`, `--inject-background-minutes`, and `--ground-truth-out` (`.json` or `.jsonl`).
- When mixed with real Bronze zips, synthetic streams auto-anchor to the first replayed trade's timestamp (+60s) and price unless `--from` / `--inject-base-price` are supplied, interleaving strictly by `(event_ts_us, event_id)` onto `replay.canonical.trades.v1` and recording `synthetic_events` in the replay manifest.
