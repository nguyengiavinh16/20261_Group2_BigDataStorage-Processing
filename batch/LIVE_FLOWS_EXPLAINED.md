# Hiểu công việc "luồng dữ liệu live" của R4

Bản trình bày dạng trang web (cùng phong cách `ARCHITECTURE.html`): [`LIVE_FLOWS_EXPLAINED.html`](LIVE_FLOWS_EXPLAINED.html).

Bản này giải thích **cần hiểu gì** khi làm nhiệm vụ đưa các luồng live (trade 4 sàn, chuyển tiền on-chain Ethereum,
order book Binance) vào lakehouse. Nó trả lời ba câu hỏi:

1. Một luồng "cho ra kết quả đúng" nghĩa là gì?
2. Muốn có kết quả đúng thì phải xây những bộ phận nào trong luồng?
3. Khi làm một luồng mới thì đi theo các bước nào?

Phần thao tác hằng ngày (chạy lệnh gì, đọc số liệu ra sao) nằm ở [`FLOW_CHECKS.md`](FLOW_CHECKS.md). Kết quả chạy thật
nằm ở [`STREAMING.md`](STREAMING.md) §8b–8c.

---

## 1. Bài toán trong một câu

> Đưa những gì **đang xảy ra** trên các sàn và trên blockchain vào kho dữ liệu sao cho **đủ, đúng, kịp**, và
> **chứng minh được** là đủ, đúng, kịp.

Vế cuối quan trọng không kém ba vế đầu. Một luồng chạy "có vẻ ổn" mà không chứng minh được thì không ai dám dùng kết
quả của nó để kết luận "coin X đang bị pump". Ràng buộc C5 của dự án nói rõ: dữ liệu lớn, bẩn, nhiều nguồn và phải
**chứng minh** đã xử lý được.

## 2. Một luồng gồm những gì: hình dung như dây chuyền

```
 Nguồn             Người lấy hàng      Kho trung chuyển    Người phân loại        Xưởng R4                Kho thành phẩm
 (sàn, Ethereum) ─▶ collector (R2) ──▶ Kafka topic raw ──▶ normalizer (R2) ──▶ job streaming (R4) ──▶ Iceberg Silver/Gold
                                                         └▶ DLQ: hàng hỏng      └▶ quarantine: hàng R4 từ chối
```

| Bộ phận | Ví von | Việc chính | Ai làm |
|---|---|---|---|
| Collector | Người đi lấy hàng | Giữ kết nối WebSocket, nhận từng tin, gói nguyên văn vào "phong bì" (RawEnvelope) | R2 |
| Kafka | Kho trung chuyển | Giữ tin vài ngày, cho nhiều bên đọc độc lập, đọc lại được | R1 dựng, R2 ghi |
| Normalizer | Người phân loại | Đổi tin riêng của từng sàn sang **một định dạng chung** (canonical); tin hỏng ra DLQ | R2 |
| Job streaming | Xưởng chế biến | Kiểm tra, loại trùng, quy đổi USD, ghi Silver, tính Gold theo phút | **R4** |
| Iceberg Silver | Kho hàng đã kiểm | Mỗi sự kiện đúng một dòng, sạch, truy vấn được | **R4** |
| Iceberg Gold | Kho thành phẩm | Số liệu tổng hợp (theo phút, theo ví) cho R3 phát hiện, R5 huấn luyện | **R4** |

Vì sao không ghi thẳng từ sàn vào kho? Mỗi bộ phận làm một việc và **có thể hỏng độc lập**. Kafka ở giữa giúp collector
không phải chờ kho. Khi kho hỏng, tin vẫn nằm trong Kafka. Muốn tính lại, chỉ cần đọc lại.

## 3. Thế nào là luồng cho ra kết quả đúng

"Đúng" gồm tám tính chất. Mỗi tính chất có câu hỏi kiểm tra và cách chứng minh tương ứng.

### 3.1 Đủ: không mất tin

- **Mất ở đâu:** collector rớt kết nối, chương trình chết khi tin còn trong bộ đệm, sàn tự cắt kết nối (Binance cắt sau
  24 giờ), Kafka xóa tin cũ trước khi đọc kịp.
- **Chứng minh:** đếm ở mọi chặng rồi so (số tin Kafka = số dòng Silver). Dùng số thứ tự liền mạch nếu nguồn có: mã trade
  Binance tăng đều 1, nên hụt số là mất tin (`missing_ids`). Block Ethereum cũng liên tục.

### 3.2 Không trùng: mỗi sự kiện đúng một dòng

- **Vì sao có trùng:** mọi hệ thống phân tán đều phải chọn. Hoặc *có thể mất* (gửi một lần, không gửi lại), hoặc *có thể
  trùng* (gửi lại cho chắc). Dự án chọn **"ít nhất một lần" (at-least-once)**: thà nhận hai lần còn hơn mất. Job chết giữa
  chừng thì khởi động lại sẽ đọc lại một đoạn.
- **Cách làm cho kết quả không trùng:** cho mỗi sự kiện một **khóa duy nhất** (`event_id`) và ghi bằng **MERGE** ("chưa
  có thì thêm, có rồi thì thôi"). Ghi như vậy gọi là **idempotent**: làm một lần hay mười lần thì kết quả như nhau.
  Kết hợp hai điều trên được "giao ít nhất một lần, kết quả đúng một lần".
- **Chứng minh:** chạy lại cùng một micro-batch → 0 dòng mới (có test). Số `event_id` khác nhau bằng số dòng.

### 3.3 Đúng nghĩa: đọc đúng từng trường

Đây là chỗ dễ sai nhất và **không công cụ nào tự phát hiện được**, vì dữ liệu sai nghĩa vẫn "trông hợp lệ".

| Bẫy | Ví dụ thật trong dự án |
|---|---|
| Chiều mua/bán | Binance ghi `m = true` nghĩa là người mua là bên đặt lệnh chờ, tức người khớp lệnh (taker) **bán**. Coinbase ghi chiều của bên **đặt lệnh chờ** (maker), phải đảo lại |
| Đơn vị | Thời gian là micro giây (µs) trong mọi bảng. Token ERC-20 có số chữ số thập phân khác nhau: USDT và USDC là 6, WETH là 18. Quên chia thì số tiền sai 10¹² lần |
| Tên cặp | `BTCUSDT` (Binance), `BTC-USDT` (OKX), `BTC/USD` (Kraken), `XBT/USD` (tên cũ của Kraken) đều phải về đúng một tên chuẩn qua `symbol_map.csv` |
| Đồng tiền định giá | USDT ≠ USD. Hai cặp `BTC-USDT` và `BTC-USD` là hai thị trường khác nhau, lệch nhau khoảng 0,1 % |
| Thứ tự trong mảng | Order book: `bids` xếp giá cao xuống thấp, `asks` xếp giá thấp lên cao. Đọc nhầm thì "giá tốt nhất" sai |

- **Chứng minh:** test với **tin thật đã bắt được** (không tự bịa). Ghi `# VERIFY:` ở chỗ chưa chắc theo tài liệu sàn.
  Kiểm tra các điều luôn phải đúng (giá mua tốt nhất < giá bán tốt nhất). So với nguồn độc lập (giá order book ≈ giá
  trade cùng phút).

### 3.4 Đúng thời gian: biết sự kiện xảy ra lúc nào

Mỗi tin có **ba mốc thời gian** khác nhau. Lẫn chúng là lỗi phổ biến:

| Mốc | Nghĩa | Cột |
|---|---|---|
| Thời điểm sự kiện (event time) | Lúc sàn khớp lệnh, lúc block được đào | `event_ts_us`, `block_ts_us` |
| Thời điểm nhận (ingest time) | Lúc collector nhận được | `ingest_ts_us` |
| Thời điểm xử lý (processing time) | Lúc job Spark chạy tới tin đó | `computed_at_ts_us` |

Mọi phép tính "theo phút" phải dùng **thời điểm sự kiện**: một trade lúc 12:00:59 thuộc phút 12:00 dù 12:01:05 mới tới.
Tin tới muộn gọi là **dữ liệu trễ**. Job phải quyết định chờ bao lâu: cấu hình `allowed_lateness_seconds = 30`, và mốc
"đã chờ đủ" gọi là **watermark**. Trong job của R4:

- Silver và Gold **không bao giờ bỏ** trade trễ: trade trễ được ghi rồi tính lại đúng phút của nó.
- Chỉ bảng đếm chất lượng `gold.stream_quality_1m` mới bỏ tin đến sau watermark, và có đếm số bị bỏ.
- Tin có thời gian **ở tương lai** (hơn giờ broker quá 60 s) bị cách ly ngay (`FUTURE_EVENT`). Nếu không, nó đẩy
  watermark lên tương lai và làm mọi tin thật sau đó bị coi là trễ.

Order book là ngoại lệ: payload của Binance không có thời điểm sự kiện, nên dùng thời điểm nhận và ghi rõ điều đó.

### 3.5 Kịp: độ trễ chấp nhận được

Pump-and-dump chỉ kéo dài vài phút, nên dữ liệu phải vào kho trong khoảng **một phút**. Job chạy theo từng **micro-batch**,
mỗi `trigger_seconds = 60` giây một lần. Mỗi lần có 60 s để xử lý, nếu lâu hơn sẽ dồn việc. Mẫu đo được: sàn → Kafka
p95 khoảng 0,5–0,7 s; sàn → Silver/Gold khoảng 70 s.

Có một sự đánh đổi ở đây: trigger ngắn hơn thì kịp hơn nhưng sinh nhiều file nhỏ trong Iceberg, đọc chậm. Vì vậy cần
bước bảo trì gộp file.

### 3.6 Nhất quán: các bảng không mâu thuẫn nhau

Tổng `trade_count` của Gold trong một phút phải bằng số dòng Silver phút đó, và bằng số mà query chất lượng đếm độc lập.
Hai bảng lệch nhau thì chắc chắn có một bảng sai. Kiểm tra `reconcile` trong `flow_checks` làm đúng việc này.

### 3.7 Truy vết được: không vứt bỏ âm thầm

Tin hỏng **không được biến mất**. Nó phải nằm ở một chỗ có lý do và nguyên văn:

- **DLQ** (dead letter queue, `dlq.normalizer.v1`): tin normalizer của R2 không đọc được;
- **Quarantine** (`silver.trades_quarantine`): tin job R4 từ chối. Bảng giữ `reject_reason`, `raw_value` và vị trí Kafka
  (topic, partition, offset) để tìm lại đúng tin gốc.

Nhờ vậy mới trả lời được câu "đã xử lý dữ liệu bẩn thế nào". Ví dụ thật: 29 tin DLQ đều là chữ `pong` của OKX, nhìn vào
là thấy ngay lỗi của collector.

### 3.8 Chịu lỗi: chết rồi chạy lại không mất, không trùng

Job ghi lại "đã đọc tới đâu" (**checkpoint**: vị trí offset Kafka của từng topic) vào MinIO. Khi chết và khởi động lại, job
đọc tiếp từ đó. Đoạn đang làm dở sẽ được làm lại, và nhờ MERGE (mục 3.2) làm lại không sinh trùng. Không bao giờ chạy hai
bản job trên cùng một checkpoint.

### Tóm lại: "định nghĩa xong" của một luồng

- [ ] Đếm khớp giữa Kafka và Silver; nguồn có số thứ tự thì không hụt số.
- [ ] Chạy lại cùng dữ liệu → 0 dòng mới.
- [ ] Hàm đọc dữ liệu có test bằng tin thật; chỗ chưa chắc có `# VERIFY:`.
- [ ] Phép tính theo thời gian dùng thời điểm sự kiện; có quy tắc rõ cho tin trễ và tin tương lai.
- [ ] Từ sự kiện tới bảng trong khoảng 1–2 phút.
- [ ] Các bảng đếm cùng một thứ cho cùng một số.
- [ ] Mọi tin bị loại có chỗ nằm, lý do và nguyên văn.
- [ ] Tắt job giữa chừng rồi bật lại: không mất, không trùng.
- [ ] Có số đo để người khác tự kiểm tra (`flow_checks`, Grafana, log).

## 4. Cần xây những gì trong một luồng

Mười ba bộ phận, theo thứ tự dữ liệu đi qua. Mỗi mục có: nó là gì, vì sao cần, và R4 đã làm ở đâu.

| # | Bộ phận | Vì sao cần | Trong dự án |
|---|---|---|---|
| 1 | **Hợp đồng dữ liệu** (schema) | Hai đội thống nhất "một tin trông thế nào" mà không phải đọc code của nhau; tin sai hợp đồng bị chặn sớm | `contracts/schemas/*.json`, `contracts/kafka-topics.yaml` |
| 2 | **Khóa duy nhất** `event_id` | Nền tảng để loại trùng (3.2) | `binance:BTCUSDT:<trade_id>`, `eth:<tx_hash>:<log_index>`, `binance:BTCUSDT:<lastUpdateId>` |
| 3 | **Collector** | Giữ kết nối, gửi heartbeat, tự nối lại, giữ nguyên văn tin gốc để chuẩn hóa lại được | `ingest/src/collectors/` (R2) |
| 4 | **Topic Kafka** có khóa phân vùng | Cùng khóa thì vào cùng partition và giữ đúng thứ tự (ví dụ mọi tin của một token on-chain) | `raw.*`, `canonical.*`, `dlq.*` |
| 5 | **Chuẩn hóa** | Bốn sàn, bốn định dạng → một định dạng; phía sau chỉ cần hiểu một | `streaming/normalizer` (R2) |
| 6 | **Kiểm tra + cách ly** | Tin hỏng không được làm hỏng bảng, cũng không được biến mất | `cg_batch/stream.py` → `silver.trades_quarantine` |
| 7 | **Ghi idempotent + quy tắc cập nhật** | Ghi lại không trùng; biết khi nào được sửa một dòng đã có | `merge_into`; on-chain: `pending` → `retracted` / `confirmed`, `confirmed` thì không bị hạ (`onchain.STREAM_WHEN_MATCHED`) |
| 8 | **Làm giàu** (enrichment) | Thêm thông tin nguồn không có, như giá trị USD | Quy đổi USD theo giá của phút gần nhất ≤ thời điểm sự kiện (*as-of join*) |
| 9 | **Tổng hợp theo cửa sổ thời gian** | R3 và R5 cần số liệu theo phút (volume, VWAP, z-score), không cần từng trade | `gold.symbol_features_1m`; trade trễ thì tính lại đúng phút của nó |
| 10 | **Checkpoint** | Chịu lỗi (3.8) | `s3a://cg-lake/warehouse/_checkpoints/stream_lakehouse/<query>` |
| 11 | **Đo lường** | Không đo thì không chứng minh được (mục 1) | log `micro-batch merged`, `gold.stream_quality_1m`, exporter + Grafana, `flow_checks` |
| 12 | **Bảo trì bảng** | Mỗi phút một lần ghi → nhiều file nhỏ, nhiều snapshot | DAG `lakehouse_maintenance` |
| 13 | **Kiểm thử bốn tầng** | Mỗi tầng bắt một loại lỗi khác nhau | Xem bên dưới |

**Bốn tầng kiểm thử** (từ rẻ đến đắt):

1. **Hàm thuần + tin thật:** bắt lỗi đọc sai nghĩa (3.3). Chạy trong vài giây. Vì vậy quy tắc của dự án là "logic nằm
   trong hàm Python thuần, Spark chỉ nối dây".
2. **Micro-batch trên Iceberg trong bộ nhớ:** bắt lỗi ghi trùng, sai quy tắc cập nhật, sai cửa sổ.
3. **Dữ liệu giả biết trước đáp án** (`stream_demo`): bắt lỗi khi chạy đủ đường ống trên cụm.
4. **Chạy thật + đối chiếu:** bắt lỗi chỉ dữ liệu thật mới có, ví dụ tin `pong` của OKX.

## 5. Ba luồng cụ thể: mỗi luồng có cái khó riêng

### 5.1 Trade đa sàn

- **Dữ liệu nói gì:** ai mua, ai bán, bao nhiêu, giá nào, lúc nào, trên sàn nào.
- **Vì sao cần:** pump và volume ảo thường chỉ xuất hiện trên một sàn. So chéo các sàn mới thấy.
- **Cái khó:**
  - mỗi sàn ghi chiều mua/bán khác nhau;
  - một tin có thể chứa nhiều trade (OKX, Kraken);
  - Coinbase và Kraken định giá bằng USD, Binance và OKX bằng USDT. So giá phải tính tới chênh USDT/USD (khoảng 9 bps
    lúc chạy thử).
- **Kết quả đúng là:** số trade bằng số tin canonical; Binance không hụt mã trade; Gold khớp Silver; giá các sàn chỉ lệch
  trong khoảng chênh USDT/USD.

### 5.2 On-chain Ethereum

- **Dữ liệu nói gì:** ví A chuyển bao nhiêu token cho ví B, ở block nào.
- **Vì sao cần:** tiền từ ví đáng ngờ chảy vào sàn **trước** một vụ pump là điểm sáng tạo chính của đề tài. Luồng live cho
  biết điều đó trong vài phút thay vì ngày hôm sau.
- **Cái khó:**
  - Số chữ số thập phân của từng token khác nhau.
  - **Reorg:** blockchain đôi khi bỏ vài block cuối và thay bằng nhánh khác, nên giao dịch "vừa thấy" có thể biến mất.
    Vì thế mỗi dòng có trạng thái: luồng live ghi `pending`, reorg thì thành `retracted`, dữ liệu AWS đã chốt ngày hôm sau
    ghi đè thành `confirmed`. Quy tắc cập nhật phải đúng chiều: `confirmed` không bao giờ bị hạ xuống.
  - Giá USD của WETH phải lấy từ giá ETH cùng phút.
  - Chỉ giữ token có `tracked = true`: có token rác ghi số tiền tới 10²⁰².
- **Kết quả đúng là:** số transfer = số tin raw − số tin "block mới"; block liên tục; sau khi job AWS chạy không còn dòng
  `pending` (trừ reorg).

### 5.3 Order book

- **Dữ liệu nói gì:** ở mỗi mức giá đang có bao nhiêu lệnh chờ mua, chờ bán.
- **Vì sao cần:** spoofing (đặt lệnh khổng lồ để tạo ảo giác rồi hủy trước khi khớp) **chỉ** thấy trên order book; trade
  không cho thấy. Sổ lệnh mỏng cũng giải thích vì sao giá dễ bị đẩy.
- **Cái khó:**
  - Phân biệt **snapshot** (ảnh chụp cả sổ, loại đang dùng: 20 mức, mỗi giây) với **diff** (chỉ phần thay đổi; phải ghép
    tuần tự, sai một tin là sai cả sổ).
  - Không có thời điểm sự kiện (dùng thời điểm nhận).
  - Rất nặng, nên chỉ giữ 20 mức và tính sẵn các chỉ số: giá tốt nhất, spread, khối lượng 5/20 mức, độ lệch mua/bán
    (imbalance).
- **Kết quả đúng là:** khoảng 60 snapshot mỗi phút mỗi cặp; không bao giờ có giá mua ≥ giá bán; đủ 20 mức; giá giữa sổ
  lệnh gần giá trade cùng phút.

## 6. Quy trình làm một luồng mới

1. **Hiểu nguồn:** đọc tài liệu chính thức; **bắt vài tin thật** (collector có chế độ `--stdout`); ghi lại nghĩa từng
   trường; chỗ chưa chắc thì ghi `# VERIFY:`.
2. **Thống nhất hợp đồng:** schema của tin, tên topic, khóa partition, `event_id`. Đổi `contracts/` phải được đội liên
   quan đồng ý.
3. **Viết hàm thuần** đổi một tin thành một dòng (hoặc một lý do loại), test bằng tin thật đã bắt.
4. **Thiết kế bảng đích:** cột, cách chia partition (theo ngày, theo cặp), khóa MERGE, quy tắc cập nhật.
5. **Nối vào engine:** Spark đọc Kafka, gọi hàm thuần, cách ly tin hỏng, MERGE, ghi log số đếm.
6. **Thử bốn tầng** (mục 4): hàm thuần → micro-batch → dữ liệu biết đáp án → chạy thật.
7. **Đối chiếu kết quả chạy thật** theo tám tính chất ở mục 3 (`flow_checks`).
8. **Ghi lại và báo nhóm:** kết quả kèm số liệu, hạn chế, và những gì đội khác cần biết hoặc cần sửa.

## 7. Ranh giới trách nhiệm

| Câu hỏi | Ai trả lời |
|---|---|
| Kết nối sàn có ổn không, tin có bị mất trước Kafka không | R2 (collector) |
| Tin có được đổi đúng sang định dạng chung không | R2 (normalizer); R4 kiểm lại bằng contract |
| Kafka, MinIO, Postgres, cụm có chạy không | R1 |
| Dữ liệu trong kho có đủ, đúng, không trùng, kịp không | **R4** |
| Số liệu theo phút, theo ví có sẵn cho người dùng không | **R4** |
| Dữ liệu này có phải pump hay spoofing không | R3 (luật phát hiện), R5 (mô hình và đánh giá) |

Khi thấy lỗi ở phần của đội khác, R4 **ghi bằng chứng và báo**, không tự sửa code của họ.

## 8. Từ điển ngắn

| Thuật ngữ | Nghĩa |
|---|---|
| Bronze / Silver / Gold | Ba tầng của lakehouse: nguyên văn / đã làm sạch, mỗi sự kiện một dòng / đã tổng hợp để dùng |
| Iceberg | Định dạng bảng trên kho file (MinIO), cho phép MERGE, xem lại phiên bản cũ (snapshot) |
| Topic / partition / offset | Tên luồng trong Kafka / một ngăn của luồng / số thứ tự tin trong ngăn |
| Micro-batch / trigger | Spark gom tin theo từng đợt / chu kỳ mỗi đợt (60 s) |
| Checkpoint | Nơi job ghi "đã đọc tới đâu" để chạy tiếp sau khi chết |
| At-least-once / exactly-once | Có thể nhận trùng / mỗi sự kiện được tính đúng một lần |
| Idempotent | Làm lại bao nhiêu lần kết quả cũng như làm một lần |
| Watermark | Mốc thời gian mà job coi là "đã chờ đủ tin trễ" |
| DLQ / quarantine | Nơi giữ tin hỏng của normalizer (R2) / của job R4 |
| Reorg | Blockchain thay vài block cuối bằng nhánh khác |
| VWAP | Giá trung bình có trọng số theo khối lượng |
| Spread | Khoảng cách giữa giá bán tốt nhất và giá mua tốt nhất |
| Imbalance | (khối lượng mua − khối lượng bán) / tổng, từ −1 đến +1 |
| bps | 0,01 %; 10 bps = 0,1 % |

## 9. Tự kiểm tra

<details><summary>Job chết giữa micro-batch rồi chạy lại. Vì sao Silver không bị trùng?</summary>

Checkpoint chưa ghi nhận micro-batch đó nên nó được chạy lại từ đầu. Ghi bằng MERGE theo `event_id` thì các dòng đã ghi
lần trước được bỏ qua.
</details>

<details><summary>Một trade lúc 12:00:50 tới lúc 12:01:40. Nó thuộc phút nào và có bị bỏ không?</summary>

Thuộc phút 12:00 (theo thời điểm sự kiện). Silver và Gold vẫn ghi và tính lại phút 12:00. Chỉ bảng đếm chất lượng có thể
bỏ nó nếu watermark đã qua, và có đếm số bị bỏ.
</details>

<details><summary>Giá BTC trên Binance cao hơn Coinbase 9 bps suốt 10 phút. Lỗi hay không?</summary>

Không. Binance tính theo USDT, Coinbase theo USD; đó là chênh USDT/USD. Lỗi là khi lệch hàng trăm bps (map nhầm cặp)
hoặc khi một sàn lệch đột ngột so với chính các sàn cùng loại đồng tiền.
</details>

<details><summary>Một transfer đã `confirmed`, sau đó luồng live gửi lại cùng `event_id` với `pending`. Bảng phải ghi gì?</summary>

Giữ `confirmed`. Dữ liệu đã chốt từ AWS đáng tin hơn quan sát live; quy tắc `STREAM_WHEN_MATCHED` không cho hạ trạng thái
`confirmed`.
</details>

<details><summary>DLQ tăng đều 3 tin mỗi phút, mọi bảng khác bình thường. Làm gì?</summary>

Đọc `raw_value` của vài tin DLQ để tìm điểm chung (lần chạy thử: đều là `pong` của OKX). Đó là lỗi ở chặng trước, nên
ghi bằng chứng và báo đội sở hữu (R2), không sửa code của họ.
</details>

<details><summary>Snapshot order book có `best_bid` = 101, `best_ask` = 100. Nói lên điều gì?</summary>

Sổ lệnh thật không bao giờ "chéo". Gần như chắc chắn parser đọc đảo `bids` và `asks`, hoặc sai thứ tự mức giá. Đây là lỗi
đọc sai nghĩa (3.3); kiểm tra `crossed` trong `flow_checks` sẽ bắt được.
</details>
