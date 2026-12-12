# Exchange & On-Chain Stream Sources (ING-01)

Reference notes for live WebSocket collectors in `ingest/src/collectors/` and pure adapters in `streaming/normalizer/src/normalizer/`.

## 1. Centralized Exchanges (CEX)

| Exchange | Collector | WS Endpoint (`config/base.yaml`) | Channel / Stream | Timestamp Format | `taker_side` Semantics | Sequence / Gap Field | Connection Lifecycle |
|---|---|---|---|---|---|---|---|
| **Binance** | `BinanceCollector` | `wss://stream.binance.com:9443/stream` | `<symbol>@trade` | Epoch ms (`data.T`) → `epoch_to_us` | `data.m == true` (buyer is maker) → `"sell"`, `false` → `"buy"` | `data.t` (trade ID) | Server closes after 24h; `BaseCollector` rotates at `max_connection_hours: 23`. Library answers server pings. |
| **Binance Depth** | `BinanceDepthCollector` | `wss://stream.binance.com:9443/stream` | `<symbol>@depth20@1000ms` | Envelope `ingest_ts_us` | N/A (order book snapshot) | `lastUpdateId` / `u` | Same 24h rotation as Binance trade stream. |
| **OKX** | `OkxCollector` | `wss://ws.okx.com:8443/ws/v5/public` | `{"channel": "trades", "instId": ...}` | String epoch ms (`d.ts`) → `epoch_to_us` | `d.side` directly (`buy`/`sell`) — `# VERIFY (ING-01)` against live captured ack/trade frames | `d.tradeId` | Client sends text `"ping"` every 20s (< 30s server timeout). |
| **Coinbase** | `CoinbaseCollector` | `wss://ws-feed.exchange.coinbase.com` | `channels: ["matches"]` | ISO-8601 (`time`) → `iso_to_us` | `side` is **MAKER** side → inverted (`"buy"` → `"sell"`, `"sell"` → `"buy"`) — `# VERIFY` | `trade_id` (not L3 `sequence`) | Subscribe message sent on connect; reconnect with exponential backoff + jitter. |
| **Kraken v2** | `KrakenCollector` | `wss://ws.kraken.com/v2` | `channel: "trade"`, `snapshot: false` | ISO-8601 (`timestamp`) → `iso_to_us` | `side` directly (`buy`/`sell`) — `# VERIFY` | `trade_id` | Subscribe message sent on connect; `XBT/USD` mapped to `BTC-USD` via `symbol_map.csv`. |

### Unknown Symbol & Dirty Data Policy
- Native symbols not listed in `contracts/reference/symbol_map.csv` are **never guessed**; adapters raise `AdapterError("UNKNOWN_SYMBOL", ...)` and `NormalizerPipeline` routes them to `dlq.normalizer.v1`.
- Non-finite or non-positive `price` / `qty`, boolean values, or malformed JSON are routed to `dlq.normalizer.v1` with Kafka coordinates (`source_topic`, `source_partition`, `source_offset`, `source_key`).
- Deduplication uses a 10-minute TTL (`TtlDedupSet` in Python runner, `StateTtlConfig` in PyFlink) keyed on `event_id = "<exchange>:<native_symbol>:<trade_id>"`.

## 2. Ethereum On-Chain (`EthRpcCollector`)

- **Endpoint:** `wss://ethereum-rpc.publicnode.com` (`config/base.yaml` → `ethereum.ws_url`)
- **Subscriptions:**
  1. `eth_subscribe("logs", {"address": [tracked_tokens], "topics": [TRANSFER_TOPIC]})` where `TRANSFER_TOPIC = 0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef` (`Transfer(address,address,uint256)`).
  2. `eth_subscribe("newHeads")` to advance `head_block_number` for confirmation tracking (`ethereum.confirmations: 12`).
- **Normalizer rules (`normalizer/onchain.py`):**
  - `topics[1]` / `topics[2]` decoded to lowercase 20-byte `0x...` addresses (`from_address`, `to_address`).
  - `data` hex decoded to arbitrary-precision decimal string `amount_raw` (avoids `2^64` overflow).
  - Token contract checked against `contracts/reference/token_registry.csv`; unlisted tokens get `amount = null` (never assume `10^18`).
  - Chain reorgs (`removed: true`) emit `status = "retracted"` with dedicated dedup key `<event_id>:retract`.
