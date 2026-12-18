# Hướng dẫn đọc các luồng dữ liệu live

Tài liệu này trả lời hai câu hỏi cho ba luồng live (trade 4 sàn, on-chain Ethereum, order book Binance):

1. **Luồng có đang chạy bình thường không?** Dữ liệu còn đến không, đến đủ không, có bị trễ hay lỗi không.
2. **Chương trình có đọc đúng không?** Số dòng trong lakehouse có khớp với những gì sàn và blockchain gửi tới không.

Muốn hiểu vì sao phải kiểm những điều này (thế nào là luồng cho kết quả đúng, một luồng cần những bộ phận gì), đọc
[`LIVE_FLOWS_EXPLAINED.md`](LIVE_FLOWS_EXPLAINED.md) trước.

Mọi con số "mẫu" bên dưới lấy từ lần chạy thật 10 phút ngày 2026-12-15 (12:33–12:43 UTC, `STREAMING.md` §8c). Các
ngưỡng "bất thường" là **gợi ý ban đầu** rút từ lần chạy đó, nên chỉnh lại khi có thêm dữ liệu.

> Lệnh viết theo cú pháp bash như phần còn lại của repo. Trên PowerShell: `$env:PYTHONPATH="batch/src"; .venv\Scripts\python -m ...`
> thay cho `PYTHONPATH=batch/src python -m ...`, dùng `curl.exe` thay cho `curl`, và `Select-String` thay cho `grep`.

## 1. Bản đồ: mỗi chặng nhìn ở đâu

Mỗi luồng đi qua bốn chặng. Lỗi ở chặng nào thì chỉ thấy rõ ở chặng đó và các chặng sau, nên khi có vấn đề hãy dò **từ
trái sang phải**.

```
 ① Collector (R2, host)   ② Kafka                    ③ Normalizer (R2)             ④ Job streaming R4 → Iceberg
 sàn / Ethereum WS  ──▶  raw.trades.<sàn>.v1   ──▶  canonical.trades.v1      ──▶  query trades    ─▶ silver.trades, gold.*
                         raw.eth.transfers.v1  ──▶  canonical.onchain_…v1    ──▶  query onchain   ─▶ silver.onchain_transfers
                         raw.depth.binance.v1  ─────────────────────────────────▶  query orderbook ─▶ silver.orderbook_snapshots
                                                    └▶ dlq.normalizer.v1          (tin hỏng ─▶ silver.trades_quarantine)
```

| Chặng | Nhìn ở đâu | Trả lời câu hỏi |
|---|---|---|
| ① Collector | log của tiến trình, `curl localhost:<port>/metrics` | Có kết nối được sàn không, có nhận tin không |
| ② Kafka | `kafka-get-offsets.sh`, `kafka-consumer-groups.sh` | Tin có vào topic không, có ai đọc chậm không |
| ③ Normalizer | `curl localhost:9109/metrics`, topic `dlq.normalizer.v1` | Bao nhiêu tin chuẩn hóa được, bao nhiêu hỏng và vì sao |
| ④ Job R4 | log driver (`micro-batch merged`, `stream progress`), Spark UI, Grafana | Job có theo kịp không, có loại tin nào không |
| ④ Lakehouse | `python -m cg_batch.tools.flow_checks` | Dữ liệu cuối cùng có đủ, đúng, khớp nhau không |

## 2. Kiểm nhanh trong 5 phút

```bash
PYTHONPATH=batch/src python -m cg_batch.tools.flow_checks --minutes 15        # 8 bảng, mục 3 giải thích từng bảng
kubectl -n cg-batch get sparkapplication cg-stream-trades                     # STATE phải là RUNNING
kubectl -n cg-batch logs cg-stream-trades-driver --tail=400 | grep '"micro-batch merged"' | tail -6
kubectl -n cg-kafka exec cg-kafka-dual-0 -c kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic-partitions 'raw\..*,canonical\..*,dlq\..*'   # chạy 2 lần, cách 1 phút
```

Luồng **bình thường** khi đồng thời:

- `freshness`: mọi dòng có `lag_s` nhỏ (trade, order book < 120 s; on-chain < 180 s);
- `reconcile` và `quarantine` **rỗng**;
- log `micro-batch merged` có `"rejected": {}` và `duration_s` nhỏ hơn chu kỳ trigger (60 s);
- offset các topic `raw.*` và `canonical.*` **tăng** giữa hai lần chạy, còn `dlq.normalizer.v1` **không tăng**.

Bất kỳ điều nào sai thì xem mục 6 (bảng tra triệu chứng).

## 3. Đọc kết quả `flow_checks`

```bash
PYTHONPATH=batch/src python -m cg_batch.tools.flow_checks --minutes 30                 # 30 phút gần nhất
PYTHONPATH=batch/src python -m cg_batch.tools.flow_checks --since "2026-12-15 12:33:00" # từ một mốc (UTC)
PYTHONPATH=batch/src python -m cg_batch.tools.flow_checks --check reconcile --check orderbook
```

Công cụ chạy Spark local trên máy (cần `.env` trỏ tới MinIO và Postgres của cụm như các job host khác) và chỉ đọc,
không ghi gì.

### 3.1 `freshness`: luồng còn đến không?

| flow | part | rows | newest | lag_s |
|---|---|---|---|---|
| trades | binance | 137.972 | 12:43:12 | … |
| trades | coinbase / okx / kraken | 34.956 / 17.063 / 2.737 | 12:43:11 | … |
| onchain | USDT / USDC / WETH | 5.295 / 4.919 / 2.577 | 12:42:59 | … |
| orderbook | BTC-USDT / ETH-USDT | 599 / 599 | 12:43:12 | … |

- `lag_s` = số giây từ dòng mới nhất tới bây giờ. Khi luồng đang chạy, trade và order book thường dưới 90 s (trigger
  60 s + thời gian xử lý), on-chain thêm khoảng 12 s/block.
- **Bất thường:** một `part` có `lag_s` tăng mãi trong khi phần khác vẫn mới, ví dụ chỉ Kraken đứng. Khi đó collector của
  phần đó đã chết hoặc mất kết nối (chặng ①). Nếu **mọi** dòng cùng đứng thì là job Spark (chặng ④) hoặc Kafka (②).
- Một `part` **biến mất** khỏi bảng nghĩa là trong cửa sổ thời gian đó không có dòng nào của nó.

### 3.2 `quality`: đến đủ, không trùng, không trễ?

Đọc từ `gold.stream_quality_1m`: mỗi dòng gốc là một (sàn, cặp, phút).

| exchange | symbol_minutes | msgs | min_msgs_per_minute | duplicates | missing_ids | p95_lag_ms_median | max_lag_ms |
|---|---|---|---|---|---|---|---|
| binance | 18 | 127.655 | 1.480 | 0 | 0 | 532 | 1.111 |
| coinbase | 18 | 33.290 | 94 | 0 | 0 | 720 | 2.142 |
| kraken | 18 | 2.626 | 26 | 0 | 0 | 739 | 2.147 |
| okx | 18 | 16.661 | 103 | 0 | 0 | 536 | 2.450 |

- `min_msgs_per_minute`: phút ít trade nhất. **Bất thường:** về 0 hoặc giảm đột ngột hàng chục lần so với thường lệ
  trong khi thị trường không nghỉ. Lúc đó collector có thể đã mất kênh của một cặp.
- `duplicates`: tin trùng `event_id` trong cùng phút. Bình thường là 0. Khác 0 nghĩa là phía trước gửi lại (collector
  kết nối lại, normalizer chạy lại). Silver đã tự loại trùng nhờ MERGE, nhưng con số này cho biết phía trước có trục trặc.
- `missing_ids`: chỉ Binance có mã trade liên tục, nên đây là số mã bị hụt bên trong một phút. **Phải bằng 0**; khác 0
  là **mất dữ liệu thật**.
- `p95_lag_ms_median` / `max_lag_ms`: độ trễ từ lúc sàn khớp lệnh tới lúc tin vào Kafka. Mẫu: p95 0,5–0,7 s, tối đa
  khoảng 2,5 s. **Bất thường:** p95 lên vài chục giây thì collector hoặc mạng đang nghẽn.
- Một hai phút cuối **chưa có** trong bảng này là bình thường: phút chỉ được chốt khi watermark (thời gian chờ tin trễ)
  đã qua.

### 3.3 `reconcile`: ba cách đếm có khớp nhau không? (rỗng = tốt)

Cùng một phút được đếm ba lần bằng ba đường khác nhau: số dòng trong `silver.trades`, số tin hợp lệ trừ trùng trong
`gold.stream_quality_1m` (query có trạng thái riêng, đọc Kafka độc lập), và `trade_count` trong `gold.symbol_features_1m`.
Bảng chỉ in những phút **không khớp** và chỉ xét các phút đã chốt. Mẫu: **rỗng**, tức là cả 8 cặp × 9 phút đều khớp.

**Bất thường:** có dòng. `quality` lớn hơn `silver` nghĩa là MERGE vào Silver bị hụt (xem log lỗi của query `trades`).
`gold` khác `silver` nghĩa là bước tính lại cửa sổ Gold bị lỗi giữa chừng. Đây là kiểm tra quan trọng nhất cho câu hỏi
"chương trình có đọc đúng không".

### 3.4 `cross_exchange`: giá giữa các sàn có hợp lý không?

VWAP 1 phút của từng sàn so với trung vị của cả 4 sàn cùng đồng coin, tính bằng bps (1 bps = 0,01 %).

| base | exchange | avg_dev_bps | max_abs_dev_bps |
|---|---|---|---|
| BTC | binance / okx | +8,5 / +8,7 | 12,0 / 11,6 |
| BTC | coinbase / kraken | −1,1 / −1,7 | 6,8 / 7,2 |
| ETH | binance / okx | +9,8 / +9,6 | 16,7 / 13,4 |
| ETH | coinbase / kraken | −0,8 / −2,3 | 3,3 / 20,9 |

- Binance và OKX niêm yết theo USDT, Coinbase và Kraken theo USD. Chênh **có hệ thống** khoảng +9 bps của nhóm USDT là giá
  USDT so với USD, **không phải lỗi**.
- **Bất thường (lỗi dữ liệu):** một sàn lệch hàng trăm bps. Thường do map sai cặp trong `symbol_map.csv` (ví dụ đọc
  nhầm cặp BTC/EUR) hoặc đọc nhầm cột giá và khối lượng.
- **Bất thường (thị trường):** một sàn lệch xa các sàn còn lại trong vài phút rồi quay về. Đây là tín hiệu mà R3 dùng
  để tìm pump hoặc volume ảo trên một sàn.

### 3.5 `orderbook`: snapshot có đủ và hợp lệ không?

| symbol | snapshots | minutes | min_snaps_full_minute | crossed | min_levels | max_spread_bps |
|---|---|---|---|---|---|---|
| BTC-USDT | 599 | 11 | 60 | 0 | 20 | 2,164 |
| ETH-USDT | 599 | 11 | 60 | 0 | 20 | 1,277 |

- `min_snaps_full_minute`: stream gửi 1 snapshot/giây, nên mỗi phút đầy đủ phải có khoảng 60. Phút đầu và phút cuối bị
  bỏ qua vì chỉ chạy một phần. **Bất thường:** dưới 55 thì collector depth bị ngắt quãng.
- `crossed`: số snapshot có giá mua tốt nhất ≥ giá bán tốt nhất. Sổ lệnh thật không bao giờ như vậy, nên **phải bằng
  0**. Khác 0 tức là parser đảo bids/asks hoặc đọc sai thứ tự mức giá.
- `min_levels`: phải là 20, vì collector đăng ký `depth20`. Nhỏ hơn thì payload bị cắt hoặc stream sai.
- `max_spread_bps`: BTC thường khoảng 0,002 bps; vài phút đầu có thể lên 1–2 bps. Spread lớn và kéo dài là dấu hiệu thị
  trường mỏng, đáng để R3 chú ý.

### 3.6 `book_vs_trades`: hai luồng độc lập có khớp nhau không?

Giá giữa (mid) của order book và VWAP trade Binance cùng phút đến từ **hai WebSocket khác nhau**. Mẫu: lệch trung bình
1,2–1,7 bps, tối đa 6,4 bps. **Bất thường:** lệch hàng chục bps trở lên, nghĩa là một trong hai luồng đang đọc sai giá
hoặc sai mốc thời gian.

### 3.7 `onchain`: đủ block không, có giá USD không?

| transfers | blocks | blocks_without_rows | usd_missing | pending | confirmed | retracted |
|---|---|---|---|---|---|---|
| 12.791 | 50 | 0 | 597 | 12.791 | 0 | 0 |

- `blocks_without_rows`: số block trong khoảng từ block đầu tới block cuối mà không có dòng nào. USDT và USDC chuyển
  trong hầu hết mọi block, nên giá trị này phải gần 0. **Bất thường:** vài block liên tiếp trống thì collector ETH đã mất
  kết nối trong lúc đó.
- `usd_missing`: dòng WETH chưa quy đổi được USD. Mẫu có 597 dòng, đều ở 2 micro-batch đầu tiên khi job mới khởi động
  (chưa có giá ETH phút đó). **Bất thường:** tiếp tục tăng sau vài phút, tức là query `trades` không ghi giá ETH-USDT
  hoặc đã dừng.
- `pending` / `confirmed` / `retracted`: luồng live ghi `pending`. Job AWS ngày hôm sau ghi `confirmed`. `retracted` là
  giao dịch bị reorg (chuỗi khối đổi nhánh), hiếm nhưng hợp lệ.

### 3.8 `quarantine`: tin nào bị loại? (rỗng = tốt)

Mọi tin mà job R4 không dùng được, kèm topic và lý do:

| Lý do | Ý nghĩa |
|---|---|
| `PARSE_ERROR` | Không phải JSON (hoặc chứa NaN/Infinity) |
| `SCHEMA_ERROR` | Sai contract (thiếu trường, giá âm, sai trạng thái…) |
| `FUTURE_EVENT` | Giờ sự kiện ở tương lai so với giờ broker, quá `stream_lakehouse.max_future_seconds` |
| `UNTRACKED_TOKEN` | Token ERC-20 không bật `tracked` trong `token_registry.csv` |
| `UNKNOWN_SYMBOL` | Snapshot order book của cặp không có trong `symbol_map.csv` |

Tin gốc nằm ở cột `raw_value` để soi lại. Một vài tin lẻ tẻ có thể chấp nhận; lý do lặp lại đều đặn thì có nghĩa là có
một lỗi hệ thống ở phía trước.

## 4. Chương trình có đọc đúng không? Năm cách đối chiếu

### 4.1 Đếm khớp giữa các chặng

So số tin ở Kafka với số dòng trong Silver cho cùng khoảng thời gian. Lần chạy mẫu khớp **chính xác**:

| Luồng | Kafka | Silver | Vì sao khớp |
|---|---|---|---|
| Order book | `raw.depth.binance.v1`: 1.198 tin | 1.198 snapshot | 1 tin = 1 snapshot |
| Coinbase | `raw.trades.coinbase.v1`: 4.028 + 30.928 = 34.956 tin | 34.956 trade | Coinbase gửi 1 trade mỗi tin |
| On-chain | `raw.eth.transfers.v1`: 12.841 tin | 12.791 transfer | 12.841 − 50 tin `new_head` (1 tin/block) = 12.791 |
| On-chain | `canonical.onchain_transfers.v1`: 7.872 + 4.919 = 12.791 | 12.791 | Normalizer không loại tin nào |

Với Binance, OKX và Kraken, một tin có thể chứa nhiều trade, nên số dòng Silver ≥ số tin raw. Khi đó hãy so
`canonical.trades.v1` (mỗi tin = 1 trade) với Silver. Offset chỉ cho tổng từ đầu topic, nên ghi lại offset **trước và sau**
khi chạy rồi lấy hiệu số.

### 4.2 Ba cách đếm độc lập bên trong job

Đó là `reconcile` (mục 3.3). Ba đường tính độc lập mà cho cùng một con số thì gần như chắc chắn chương trình đọc đúng.

### 4.3 Kiểm các điều luôn phải đúng (bất biến)

- order book: `crossed = 0`, `min_levels = 20`;
- Binance: `missing_ids = 0` (mã trade liên tục);
- on-chain: block liên tục (`blocks_without_rows ≈ 0`), `event_id` không trùng (bảo đảm bởi MERGE);
- trade: `price > 0`, `qty > 0` (contract kiểm, sai thì vào quarantine).

### 4.4 Đối chiếu với một nguồn độc lập

- `book_vs_trades` và `cross_exchange` (mục 3.4, 3.6): hai luồng khác nhau phải cho giá gần nhau.
- On-chain so với dữ liệu đã chốt: sau khi DAG `aws_eth_transfers_daily` chạy cho ngày đó, mọi giao dịch luồng live đã
  thấy phải chuyển sang `confirmed`. Dòng **còn `pending`** là giao dịch mà dữ liệu chốt không có, chỉ nên là giao dịch
  bị reorg:

  ```sql
  SELECT status, count(*) FROM cg.silver.onchain_transfers
  WHERE block_ts >= TIMESTAMP '2026-12-15 12:33:00' AND block_ts < TIMESTAMP '2026-12-15 12:44:00' GROUP BY status
  ```

- Tra tay vài giao dịch: lấy `tx_hash` trong Silver, dán vào một trình xem blockchain công khai, so `from`, `to` và số
  tiền. Lấy cặp và giờ trong `silver.trades`, so với biểu đồ nến 1 phút trên trang của sàn.

### 4.5 Bơm dữ liệu biết trước đáp án

`cg_batch.tools.stream_demo` đẩy trade giả của cặp không có thật `CGDEMO-USDT`, có cố ý cài 3 tin hỏng, khoảng 1 % tin trùng, khoảng 1 %
mã trade bị hụt và 10 tin trễ, rồi **in ra con số mà job phải báo**. Nếu log và `flow_checks` cho đúng các con số đó thì logic đọc là đúng
(`STREAMING.md` §7):

```bash
PYTHONPATH=batch/src python -m cg_batch.tools.stream_demo --late-after 150
```

## 5. Đọc log và số đo theo từng chặng

### 5.1 Collector (chặng ①, tiến trình trên host của R2)

| Dòng log | Ý nghĩa |
|---|---|
| `connected conn_id=… symbols=2` | Đã kết nối; mỗi lần kết nối lại sẽ có `conn_id` mới |
| `connection error …; retry in Ns` | Mất kết nối, đang thử lại. Vài lần là bình thường; lặp liên tục = sàn chặn hoặc mạng lỗi |
| `detected N missing sequence(s)` | Bộ dò lỗ hổng của R2. Hiện **báo nhầm** với depth, OKX, Kraken (đã báo R2); đừng dựa vào nó |
| `Connect to ipv6#[::1]:32100 failed` | Thư viện Kafka thử IPv6 trước rồi lùi về IPv4; vô hại nếu offset vẫn tăng |

Số đo (mỗi collector một cổng, theo `--metrics-port`; lần chạy mẫu dùng 9110–9115):

```bash
curl -s localhost:9110/metrics | grep -E '^cg_collector_(connected|messages_total|last_message_ts_seconds|reconnects_total)'
```

`cg_collector_connected` phải là 1. `messages_total` phải tăng. `last_message_ts_seconds` phải gần giờ hiện tại.
`reconnects_total` tăng nhanh nghĩa là kết nối chập chờn.

### 5.2 Normalizer (chặng ③, `normalizer.local_runner` của R2)

```bash
curl -s localhost:9109/metrics | grep -E '^cg_normalizer_(records|dlq|duplicates)_total'
kubectl -n cg-kafka exec cg-kafka-dual-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group cg-r4-live-test            # cột LAG: tin chưa xử lý
kubectl -n cg-kafka exec cg-kafka-dual-0 -c kafka -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dlq.normalizer.v1 --from-beginning --max-messages 5 --timeout-ms 10000
```

- `LAG` phải nhỏ và không tăng dần; tăng dần nghĩa là normalizer không theo kịp hoặc đã dừng.
- Mỗi bản ghi DLQ có `error_type`, `source_topic`, `source_offset` và `raw_value` (tin gốc).

**Ví dụ thật:** lần chạy mẫu có 29 tin DLQ, tất cả `PARSE_ERROR` từ `raw.trades.okx.v1` với `raw_value` chứa
`"payload": "pong"`. Collector OKX gửi `ping` mỗi 20 s, sàn trả `pong`, và collector lỡ đẩy tin `pong` vào Kafka như dữ
liệu (10 phút ≈ 30 tin). Trade không mất gì, nhưng đây là lỗi của collector cần R2 sửa. Cách tìm ra: DLQ tăng đều theo
thời gian → đọc `raw_value` → thấy cùng một nội dung.

### 5.3 Kafka (chặng ②)

```bash
kubectl -n cg-kafka exec cg-kafka-dual-0 -c kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic-partitions 'raw\..*,canonical\..*,dlq\..*'
```

Mỗi dòng có dạng `topic:partition:offset_cuối`. Chạy hai lần cách nhau 1 phút: hiệu số là số tin đã vào trong phút đó.
Topic `raw.*` tăng mà `canonical.*` đứng yên thì normalizer (③) đã dừng. Topic `raw.*` đứng yên thì collector (①) đã dừng.

### 5.4 Job streaming R4 (chặng ④)

```bash
kubectl -n cg-batch get sparkapplication cg-stream-trades          # RUNNING; FAILED/SUBMISSION_FAILED = lỗi
kubectl -n cg-batch get pods | grep stream                          # cột RESTARTS tăng = driver bị khởi động lại
kubectl -n cg-batch logs -f cg-stream-trades-driver | grep -E '"micro-batch merged"|"stream progress"|Traceback'
kubectl -n cg-batch port-forward pod/cg-stream-trades-driver 4040:4040   # Spark UI: http://localhost:4040/StreamingQuery/
```

Mỗi micro-batch của từng query ghi một dòng `micro-batch merged`:

| Trường | Query | Bình thường | Bất thường |
|---|---|---|---|
| `rows_in` | cả ba | Tăng giảm theo thị trường | 0 nhiều batch liền trong khi Kafka vẫn tăng |
| `rejected` | cả ba | `{}` | Có lý do → xem `quarantine` |
| `inserted` / `changed` | trades, orderbook / onchain | ≈ `rows_in` | Nhỏ hơn nhiều: tin đã có sẵn (chạy lại) hoặc trùng |
| `duplicates_in_batch` | trades | 0 | > 0: phía trước gửi trùng |
| `late` | trades | 0 | > 0: trade đến trễ hơn `allowed_lateness_seconds`; vẫn được ghi, chỉ được đếm |
| `windows` | trades | Vài cửa sổ (số cặp × số phút) | — |
| `usd_missing` | onchain | 0 (trừ lúc khởi động) | Tăng mãi: thiếu giá ETH |
| `eth_minutes` | onchain | Tăng dần theo thời gian | Đứng yên: query trades không ghi Gold |
| `duration_s` | cả ba | Nhỏ hơn trigger (60 s); mẫu 3–48 s | Luôn > 60 s: job không theo kịp, backlog tăng |

Dòng `stream progress` cho thêm `rows_per_s` (tốc độ xử lý), `watermark` và `late_groups_dropped` (số nhóm phút bị bỏ vì
đến sau watermark, chỉ ảnh hưởng `gold.stream_quality_1m`). Trên Spark UI, tab *Structured Streaming*: đường **Input
Rate** cao hơn **Process Rate** trong thời gian dài nghĩa là job đang tụt lại.

### 5.5 Grafana (khi bật giám sát)

Xem cách bật ở `STREAMING.md` §7. Dashboard "CryptoGuard · Luồng dữ liệu (R4)" có:

- dải "Luồng nào đang chạy": xanh khi topic, job hoặc bảng có hoạt động trong vài phút gần nhất;
- tốc độ tin/s theo topic, số dòng/phút vào lakehouse;
- input rate so với processing rate và độ trễ micro-batch của Spark.

Riêng topic `raw.depth.binance.v1` chưa hiện ở biểu đồ Kafka vì chưa có trong registry của `main`. Luồng order book vẫn
thấy qua bảng `silver.orderbook_snapshots`.

## 6. Bảng tra: triệu chứng → nguyên nhân → làm gì

| Triệu chứng | Nguyên nhân thường gặp | Làm gì |
|---|---|---|
| Một sàn có `lag_s` tăng mãi, sàn khác bình thường | Collector sàn đó chết hoặc mất kết nối | Xem log collector (5.1); khởi động lại collector đó |
| Mọi luồng đứng cùng lúc | Job Spark dừng, hoặc Kafka / MinIO / Postgres có sự cố | `get sparkapplication`; xem `Traceback` trong log driver; `kubectl get pods -A` |
| `raw.*` tăng, `canonical.*` đứng | Normalizer dừng | Khởi động lại `local_runner`; xem `LAG` |
| DLQ tăng đều | Collector gửi tin không phải dữ liệu, hoặc sàn đổi định dạng | Đọc `raw_value` trong DLQ (5.2); báo R2 |
| `quarantine` có `SCHEMA_ERROR` lặp lại | Contract và dữ liệu lệch nhau | Lấy `raw_value`, đối chiếu `contracts/schemas/` |
| `quarantine` có `UNKNOWN_SYMBOL` / `UNTRACKED_TOKEN` | Thêm cặp hoặc token mà chưa thêm vào file tham chiếu | Thêm dòng vào `contracts/reference/*.csv` |
| `reconcile` có dòng | Một micro-batch ghi dở rồi lỗi | Xem log quanh batch đó; chạy lại từ checkpoint là đủ vì MERGE không ghi trùng |
| `missing_ids > 0` (Binance) | Mất tin giữa sàn và Kafka | Kiểm tra reconnect của collector; bù bằng dữ liệu `binance_vision_daily` của ngày đó |
| `duration_s` luôn > 60 s | Thiếu RAM hoặc CPU, quá nhiều dữ liệu | Giảm số symbol; tăng executor; tắt bớt dịch vụ khác |
| `usd_missing` on-chain tăng mãi | Không có giá ETH (query trades không chạy, hoặc thiếu ETH-USDT trong watchlist) | Kiểm tra query trades và `symbols.watchlist` |
| `crossed > 0` hoặc `min_levels < 20` | Parser order book sai, hoặc stream không phải `depth20` | Kiểm tra `cg_batch/orderbook.py` và tham số collector |
| `blocks_without_rows` lớn | Collector ETH mất kết nối với RPC công khai | Xem log `eth_rpc`; RPC công khai có giới hạn, có thể cần endpoint khác |

## 7. Bất thường của **thị trường** khác với lỗi của **hệ thống**

Các kiểm tra ở trên tìm lỗi đường ống. Có những biến động trông "lạ" nhưng là dữ liệu thật, và đó chính là thứ dự án muốn
phát hiện (phần của R3):

- volume một cặp tăng vọt so với baseline (`volume_z` trong `gold.symbol_features_1m`): dấu hiệu pump;
- một sàn lệch giá xa các sàn khác vượt quá chênh lệch USDT/USD (mục 3.4): volume ảo hoặc pump cục bộ;
- spread order book bất ngờ rộng, hoặc `imbalance_5` lệch hẳn về một phía rồi đảo nhanh: dấu hiệu spoofing;
- một giao dịch stablecoin rất lớn đi vào ví sàn (`gold.wallet_risk`, `exchange_wallets.csv`).

Cách phân biệt: lỗi hệ thống thường đi kèm dấu hiệu ở chặng trước (DLQ, quarantine, reconnect, `reconcile` lệch, các bất
biến bị vi phạm). Biến động thị trường thì dữ liệu vẫn sạch, khớp và xuất hiện nhất quán ở các luồng độc lập.
