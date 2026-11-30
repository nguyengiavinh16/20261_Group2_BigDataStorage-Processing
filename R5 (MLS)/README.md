# R5 · ML, Serving & Evaluation: code riêng

Thư mục này chỉ chứa phần R5 sở hữu theo `CODEOWNERS` và `team/00 §4`: `ml/` và `serving/`.

```
R5-code/
├── ml/        evaluation (protocol, events, metrics, report, run CLI), tests, template CSV
└── serving/   API (FastAPI), sink (Kafka → Mongo), dashboard (HTML/JS), Mongo schema, tests
```

## Phụ thuộc bên ngoài (không nằm trong thư mục này)

Code R5 import `cryptoguard_common` (`libs/common`), đọc `config/*.yaml` và `contracts/`. Ba thứ này do cả nhóm quản lý, nên không được sao chép vào đây. Có hai cách dùng:

1. **Đặt vào repo nhóm (khuyến nghị):** copy `ml/` và `serving/` vào thư mục gốc repo, ghi đè các phần tương ứng. Mọi lệnh trong `make` và `serving/README.md` chạy được.
2. **Chạy độc lập:** trỏ `CG_ROOT` tới một bản repo có `config/`, `contracts/`, `libs/common/`, và thêm vào `PYTHONPATH`:

```bash
export CG_ROOT=/path/to/repo
export PYTHONPATH=/path/to/repo/libs/common/src:$PWD/ml/src:$PWD/serving/src
pip install -e /path/to/repo/libs/common -r ml/requirements.txt -r serving/requirements.txt pytest
pytest ml/tests serving/tests            # test thuần, không cần cụm
pytest -m integration serving/tests      # cần make up-serving
```

## Chạy

```bash
# API + dashboard (cần Mongo)
PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000

# Sink (cần Kafka và Mongo)
PYTHONPATH=serving/src python -m cg_serving.sink --mode live

# Báo cáo đánh giá từ file JSONL (không cần Mongo, có thể tắt MLflow)
PYTHONPATH=ml/src python -m cg_ml.evaluation.run \
  --events ml/evaluation/pump_events_candidates.csv \
  --alerts-file data/tmp/replay_alerts.jsonl --days-covered 14 --no-mlflow
```

## Trạng thái

Chi tiết từng task (MLS-01 đến MLS-06), protocol và checklist: xem `ml/README.md`, `serving/README.md`, `serving/API.md`, `serving/dashboard/DECISIONS.md`.

Chưa xong: MLS-07 (ví), MLS-08 đến MLS-10 (model, báo cáo cuối). Chưa chạy trên cụm thật; xem phần "Chưa kiểm tra" trong `R5-mo-ta-cong-nghe.md`.
