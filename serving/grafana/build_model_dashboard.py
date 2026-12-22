"""Build the local R5 model dashboard. URLs come from the shared config, not panel constants."""

import json
from pathlib import Path

from cryptoguard_common.config import load_config


def build_dashboard(cfg: dict) -> dict:
    source = {"type": "prometheus", "uid": "${DS_PROMETHEUS}"}
    selector = 'replay_run_id=~"${run:regex}"'

    def query(metric, extra=""):
        return f"{metric}{{{selector}{',' + extra if extra else ''}}}"

    panels = []

    def panel(title, kind, expr, x, y, w, h, *, unit="short", note="", legend="", mappings=None):
        item = {
            "id": len(panels) + 1,
            "title": title,
            "type": kind,
            "description": note,
            "datasource": source,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [
                {
                    "refId": "A",
                    "expr": expr,
                    "instant": True,
                    "range": False,
                    "format": "table" if kind == "table" else "time_series",
                    "legendFormat": legend,
                }
            ],
            "fieldConfig": {
                "defaults": {"unit": unit, "noValue": "Chưa có dữ liệu"},
                "overrides": [],
            },
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}},
        }
        if kind == "bargauge":
            item["options"].update(
                orientation="horizontal", displayMode="gradient", showUnfilled=True
            )
        if unit == "percentunit":
            item["fieldConfig"]["defaults"].update(min=0, max=1, decimals=3)
        if mappings:
            item["fieldConfig"]["defaults"]["mappings"] = [{"type": "value", "options": mappings}]
        panels.append(item)
        return item

    panel(
        "Kết quả model đã lưu",
        "stat",
        query("cg_model_ready"),
        0,
        0,
        6,
        4,
        mappings={
            "0": {"text": "Chưa sẵn sàng", "color": "orange"},
            "1": {"text": "Sẵn sàng", "color": "green"},
        },
    )
    panel(
        "Đủ sự kiện test để kết luận",
        "stat",
        query("cg_model_evaluation_conclusive"),
        6,
        0,
        6,
        4,
        note="Giữ nguyên conclusive của báo cáo. Demo in-sample không chứng minh khả năng tổng quát hóa.",
        mappings={
            "0": {"text": "Chưa đủ", "color": "orange"},
            "1": {"text": "Đủ theo protocol", "color": "green"},
        },
    )
    panel("Cửa sổ replay đã chấm điểm", "stat", query("cg_model_scored_windows"), 12, 0, 6, 4)
    panel("Cảnh báo trong báo cáo train", "stat", query("cg_model_warning_count"), 18, 0, 6, 4)
    info = panel(
        "Phiên bản / training run / phạm vi đánh giá",
        "table",
        query("cg_model_run_info"),
        0,
        4,
        24,
        5,
        note="Snapshot model của replay đang chọn; không khẳng định đây là champion đang phục vụ live.",
    )
    info["transformations"] = [
        {
            "id": "organize",
            "options": {
                "excludeByName": {
                    "Time": True,
                    "Value": True,
                    "__name__": True,
                    "job": True,
                    "instance": True,
                    "pod": True,
                    "namespace": True,
                    "service": True,
                    "endpoint": True,
                    "container": True,
                },
                "renameByName": {
                    "replay_run_id": "Replay",
                    "model_version": "Model version",
                    "training_run_id": "MLflow run",
                    "evaluation_mode": "Evaluation scope",
                    "training_source_run_id": "Training data run",
                },
            },
        }
    ]
    panel(
        "Chất lượng rule và model",
        "bargauge",
        query("cg_model_training_metric", 'metric=~"recall|precision|precision_at_10|pr_auc"'),
        0,
        9,
        12,
        9,
        unit="percentunit",
        legend="{{model}} · {{metric}} · {{scope}}",
        note="Metric gốc từ training report. PR-AUC theo cửa sổ; recall/precision theo sự kiện. So sánh cùng scope; thiếu dữ liệu giữ trống.",
    )
    panel(
        "Feature importance · mean |SHAP|",
        "bargauge",
        query("cg_model_feature_importance"),
        12,
        9,
        12,
        9,
        legend="{{feature}}",
        note="Độ lớn đóng góp, không phải chiều tác động. Giới hạn số feature theo config.",
    )
    panel(
        "Cảnh báo sai / symbol-ngày",
        "bargauge",
        query("cg_model_training_metric", 'metric="false_alerts_per_day"'),
        0,
        18,
        8,
        6,
        legend="{{model}} · {{scope}}",
    )
    panel(
        "Lead / delay trung vị · giây",
        "table",
        query("cg_model_training_metric", 'metric=~"median_lead_s|median_delay_s"'),
        8,
        18,
        8,
        6,
        unit="s",
        note="median_lead_s có dấu: âm là báo trước; median_delay_s cũ cắt về 0. Không cộng hoặc thay thế hai metric.",
    )
    panel(
        "Số sự kiện đánh giá",
        "bargauge",
        query("cg_model_training_metric", 'metric="n_events"'),
        16,
        18,
        8,
        6,
        legend="{{model}} · {{scope}}",
    )
    panel(
        "Ngưỡng model đã lưu",
        "table",
        query("cg_model_threshold"),
        0,
        24,
        8,
        6,
        note="XGBoost: xác suất chưa hiệu chỉnh [0,1]. IsolationForest: anomaly score thô, có thể âm; không cùng đơn vị.",
    )
    panel(
        "Cửa sổ theo phần dữ liệu",
        "bargauge",
        query("cg_model_split_windows"),
        8,
        24,
        8,
        6,
        legend="{{split}}",
        note="Diagnostic/supervised_fit có thể chồng lấn; không cộng các phần thành tổng.",
    )
    panel(
        "Cửa sổ match · phút",
        "bargauge",
        query("cg_model_match_window_minutes"),
        16,
        24,
        8,
        6,
        legend="{{side}}",
        note="Tham số đã lưu trong báo cáo; không tự suy diễn khi thiếu.",
    )
    panel(
        "Catalog vượt giới hạn snapshot",
        "stat",
        "cg_model_catalog_truncated",
        0,
        30,
        24,
        3,
        note="0: đang thấy toàn bộ catalog; 1: chỉ export số run được cấu hình. Tăng giới hạn có chủ đích.",
        mappings={
            "0": {"text": "Toàn bộ trong giới hạn", "color": "green"},
            "1": {"text": "Catalog bị giới hạn", "color": "orange"},
        },
    )
    panel(
        "Retraining · trạng thái và lý do",
        "table",
        "cg_retraining_run_info",
        0,
        33,
        24,
        7,
        note="Trạng thái worker đã lưu. AWAITING_REVIEW chưa phải model đang phục vụ live; SKIPPED giữ nguyên model cũ.",
    )
    panel(
        "Retraining · thời lượng từng lần",
        "bargauge",
        "cg_retraining_duration_seconds",
        0,
        40,
        12,
        6,
        unit="s",
        legend="{{run_key}} · {{status}}",
    )
    panel(
        "Retraining · thời điểm hoàn thành",
        "table",
        "cg_retraining_finished_timestamp_seconds * 1000",
        12,
        40,
        12,
        6,
        unit="dateTimeAsIso",
        note="Thời gian hoàn thành job; tách khỏi event time thị trường.",
    )
    links = []
    uri = cfg["mlflow"]["tracking_uri"]
    if uri.startswith(("http://", "https://")):
        links.append(
            {
                "title": "MLflow · xem run và registry",
                "url": uri,
                "targetBlank": True,
                "type": "link",
            }
        )
    return {
        "uid": "cryptoguard-r5-model",
        "title": "CryptoGuard · Models",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "30s",
        "timezone": "utc",
        "tags": ["cryptoguard", "R5", "MLS-08"],
        "description": "Saved MLS-08 snapshots, isolated by replay. Instant values are not a live score timeline. Missing metrics remain absent. Promotion is done through the reviewed MLflow workflow.",
        "time": {"from": "now-1h", "to": "now"},
        "links": links,
        "templating": {
            "list": [
                {
                    "name": "DS_PROMETHEUS",
                    "label": "Prometheus",
                    "type": "datasource",
                    "query": "prometheus",
                    "refresh": 1,
                },
                {
                    "name": "run",
                    "label": "Replay run",
                    "type": "query",
                    "datasource": source,
                    "query": "label_values(cg_model_ready, replay_run_id)",
                    "refresh": 1,
                    "sort": 1,
                    "multi": False,
                    "includeAll": False,
                },
            ]
        },
        "panels": panels,
    }


if __name__ == "__main__":
    destination = Path(__file__).with_name("cryptoguard-models.json")
    destination.write_text(
        json.dumps(build_dashboard(load_config()), indent=2, ensure_ascii=False) + "\n"
    )
    print(destination)
