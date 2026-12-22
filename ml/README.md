# ML · Huấn luyện và đánh giá (R5)

`ml/` phụ trách dữ liệu huấn luyện, model, registry và đánh giá. `serving/` phụ trách Kafka → Mongo, API và giao diện. API không huấn luyện lại model.

| Cần làm | Điểm bắt đầu |
|---|---|
| Retrain theo tài liệu Spark MLlib | [Quy trình retrain](docs/MLLIB_RETRAIN.md) |
| Chạy MLS-01 → MLS-10 | [Sổ lệnh R5](docs/R5_COMMANDS.md) |
| Protocol và metric O6 | [Protocol đánh giá](docs/EVALUATION_PROTOCOL.md) |
| IsolationForest/XGBoost và demo một ngày | [Sklearn training](docs/SKLEARN_TRAINING.md) |
| Bàn giao model cho R3 | [Model interface](docs/MODEL_INTERFACE.md) |
| Theo dõi việc đã làm/còn thiếu | [Task board](docs/TASK_STATUS.md) |
| Chạy API/dashboard | [Serving](../serving/README.md) |

```text
ml/
├── src/cg_ml/
│   ├── evaluation/   # O6, sự kiện, báo cáo và smoke
│   ├── training/     # IsolationForest/XGBoost, readiness và export
│   ├── mllib/        # features, labels, holdout, scoring, gate và comparison
│   └── jobs/         # Spark job nối I/O
├── tests/            # test logic, contract, Spark và registry
├── config/           # tham số riêng R5, ghi đè bằng CG_*
├── scripts/          # lệnh chạy collector và retrain local
├── docs/             # hướng dẫn, protocol và trạng thái
├── evaluation/       # CSV ứng viên sự kiện, giữ đường dẫn cho consumer
├── reports/          # báo cáo/slide và bằng chứng đã lưu
├── k8s/              # SparkApplication
└── .artifacts/       # kết quả chạy mới, SQLite, model và ZIP nhập vào; git-ignore
```

## Retrain với snapshot đang có

Từ gốc repo, dùng Python 3.11, JDK 17 và các requirements trong [sổ lệnh](docs/R5_COMMANDS.md):

```bash
bash ml/scripts/retrain-local.sh data/r5
```

Script tự lấy ngày cuối của snapshot, train GBT/KMeans và so sánh IsolationForest/XGBoost trên cùng holdout. Kết quả, registry và model nằm trong một thư mục `ml/.artifacts/retrain-*` riêng; script in đường dẫn ở đầu log.
Mỗi lần chạy dùng registry local riêng để giữ nguyên bằng chứng trước đó. Chế độ `--dry-run` vẫn tạo challenger GBT; snapshot local không đổi champion.

Chạy collector live chưa gắn nhãn, không cần registry:

```bash
bash ml/scripts/run-collector.sh data/r5 forest
# Có Java 17: đổi forest thành spark hoặc both.
```

Các entry point cũ `ml/run-collector.sh` và `serving/run-local.sh` vẫn chuyển tiếp sang `scripts/`.
Dockerfile và đường dẫn package giữ nguyên để tích hợp build của R1 hoạt động.

## Đánh giá replay (MLS-06)

Mặc định vẫn lọc strict USD. [Thử nghiệm BTC](docs/R5_COMMANDS.md#replay-btc)
đòi hỏi manifest R2 và feature đã đối chiếu đúng run, xuất báo cáo riêng
trong khi chờ duyệt [ADR-0010](../docs/decisions/ADR-0010-btc-replay.md).

## Kiểm tra

```bash
PYTHONPATH=libs/common/src .venv/bin/python -m pytest -q ml/tests
.venv/bin/python -m ruff check ml serving
.venv/bin/python -m ruff format --check ml serving
```

Spark tests cần Java 17. `make lint test` là kiểm tra bắt buộc toàn repo; các lỗi ngoài R5 cần chủ sở hữu xử lý.
Protocol vẫn cần R3/R4 đồng ý; model đủ chất lượng và chạy trên kind là tiêu chí riêng, không suy ra từ việc code/test chạy được.
