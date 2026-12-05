# Hướng dẫn Stress Test & Đo khả năng mở rộng (`stress_test.md`)

- **FILE:** `infra/k8s/60-chaos/stress_test.md`
- **THUỘC PHẦN:** Người 1 – Đánh giá hệ thống (Phối hợp với Người 2, 3, 4 ở Giai đoạn P4)
- **NÓ LÀM GÌ:** Quy trình từng bước để "ép tải" hệ thống (bắn replay tốc độ gấp 10x – 100x bình thường), đo ngưỡng chịu đựng tối đa (Throughput & Latency p50/p95/p99), và đo tốc độ tăng tốc khi mở rộng số công nhân (Flink parallelism & Spark executors).
- **VÌ SAO CẦN:** Mục 7 của project brief khẳng định: *"Điều thuyết phục giảng viên nhất: bảng kết quả trên các vụ pump có thật đặt cạnh biểu đồ Grafana chứng minh hệ thống chịu tải và tự phục hồi"*.
- **ĐẦU VÀO / ĐẦU RA:**
  - Đầu vào: Công cụ replay của Người 2 đẩy dữ liệu lịch sử B1/D4 vào `raw.trades.binance` ở tốc độ nhân bản (`x10`, `x50`, `x100`).
  - Đầu ra: Bảng số liệu điền thẳng vào báo cáo đánh giá cuối kỳ (O6 & O8).
- **THUẬT NGỮ:**
  - `Throughput`: Số bản tin xử lý thành công mỗi giây (`msg/s`).
  - `Backpressure / Consumer Lag`: Hiện tượng đầu vào bơm nhanh hơn sức đọc của Flink làm hàng đợi Kafka dồn ứ.
  - `Horizontal Scaling`: Mở rộng ngang bằng cách tăng số luồng/Pod song song.

---

## 1. Kịch bản A: Stress Test Streaming & Mở rộng Flink (`parallelism` 1 → 2 → 4)

### Bước chuẩn bị
1. Tắt các job Spark Batch để dành trọn RAM cho Kafka + Flink + Monitoring.
2. Mở sẵn Grafana Dashboard **`CryptoGuard – System (O8)`** ở chế độ `Last 15 minutes`, tự làm mới `5s`.

### Các lượt chạy thực nghiệm

| Lượt | Tốc độ Replay | Flink Parallelism | Lệnh điều chỉnh trên K8s | Chỉ số cần ghi lại từ Grafana O8 |
|---:|---|---:|---|---|
| **1 (Baseline)** | `x1` (thời gian thực) | `2` | Mặc định | `Out msg/s`, `p50/p95/p99 Event→Alert ms`, `Lag` |
| **2 (Tải vừa)** | `x10` | `2` | Chạy replay `--speed 10` trong 5 phút | `Out msg/s`, `p95 ms` (kiểm tra còn `< 10.000 ms` không) |
| **3 (Ép nghẽn)** | `x100` | `1` | Hạ `parallelism: 1` để cố tình tạo nghẽn | Quan sát `Consumer Lag` tăng dốc đứng trên Panel 11 |
| **4 (Mở rộng x2)** | `x100` | `2` | Nâng `parallelism: 2` | So sánh tốc độ tiêu thụ `Out msg/s` tăng gấp ~1.8–2 lần |
| **5 (Mở rộng x4)** | `x100` | `4` (hoặc `6`) | Nâng `parallelism: 4` (tối đa = 6 theo số partition `raw.trades.*`) | Đo mức `Throughput` cực đại và tốc độ xả hết `Lag` |

Lệnh đổi nhanh `parallelism` của Flink không cần sửa file:

```bash
# Ví dụ nâng cả Normalizer và Detector lên parallelism = 4 (cần đủ taskSlots = 2 -> tự đẻ 2 pod TaskManager):
kubectl -n cryptoguard patch flinkdeployment flink-normalizer --type merge -p '{"spec":{"job":{"parallelism":4}}}'
kubectl -n cryptoguard patch flinkdeployment flink-detector   --type merge -p '{"spec":{"job":{"parallelism":4}}}'
```

> **Lưu ý quan trọng:** Các topic `raw.trades.*` và `canonical.trades` được thiết kế `6 partitions`. Nếu muốn thử `parallelism > 6`, phải tăng số `partitions` tương ứng trong `10-kafka/topics.yaml`, nếu không các luồng thừa sẽ ngồi chơi không có dữ liệu đọc!

---

## 2. Kịch bản B: Đo khả năng mở rộng Batch & Graph trên Spark (`executors` 2 → 4 → 6)

Theo đúng mục 7 của brief (*"thời gian Spark xử lý 1 tháng dữ liệu on-chain với 2, 4 và 6 executor"*):

```bash
# Chạy lần lượt với instances = 2, 4, 6 và bấm giờ hoàn thành:
for N in 2 4 6; do
  echo "=== Thử nghiệm Spark với ${N} Executors ==="
  kubectl -n cryptoguard delete sparkapplication spark-silver-trades --ignore-not-found
  sed "s/instances: 2/instances: ${N}/" infra/k8s/30-processing/spark-silver-trades-example.yaml | kubectl apply -f -
  kubectl -n cryptoguard wait --for=jsonpath='{.status.applicationState.state}'=COMPLETED \
    sparkapplication/spark-silver-trades --timeout=1800s
  kubectl -n cryptoguard get sparkapplication spark-silver-trades -o yaml | grep -E "submissionTime|terminationTime"
done
```

*(Nếu cụm chỉ có 3 VM × 8 GB RAM, ở mốc `6 executors` hãy giảm `executor.memory` xuống `768m` để cả 6 Pod được cấp phát cùng lúc mà không phải xếp hàng `Pending`.)*

---

## 3. Kịch bản C: Bộ 3 bài kiểm thử Chịu lỗi (Chaos Engineering)

Chạy lần lượt 3 script có sẵn trong thư mục này trong khi luồng replay `x5` đang chảy và chụp màn hình Grafana O8 + O7:

1. **Pod Collector chết & tự phục hồi:**
   ```bash
   ./infra/k8s/60-chaos/kill_collector.sh collector-binance
   ```
   *Kỳ vọng:* Pod mới lên trong `< 10s`, Grafana O8 tiếp tục vẽ dữ liệu, O7 ghi nhận gap trung thực.
2. **Sập 1 Kafka Broker (1/3 cụm):**
   ```bash
   ./infra/k8s/60-chaos/kill_kafka_broker.sh cryptoguard-dual-role-2
   ```
   *Kỳ vọng:* Không mất bản tin nào nhờ `replicas=3, min.insync.replicas=2`; không dừng luồng xử lý.
3. **Sập Flink TaskManager giữa cửa sổ tính toán:**
   ```bash
   ./infra/k8s/60-chaos/kill_flink_taskmanager.sh flink-detector
   ```
   *Kỳ vọng:* Flink Operator tự đẻ TaskManager mới, nạp state từ `s3://warehouse/flink-checkpoints/detector`, đọc bù các tin chờ sẵn trong Kafka và phát đủ cảnh báo pump-and-dump!
