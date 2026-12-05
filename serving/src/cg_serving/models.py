"""Pydantic models for CryptoGuard Serving REST API (O1-O7)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ServiceCheck(BaseModel):
    ok: bool
    detail: str = ""


class HealthResponse(BaseModel):
    status: str = "ok"
    profile: str = "local"
    services: dict[str, ServiceCheck] = Field(default_factory=dict)
    ws_mode: str = "idle"
    current_model: str | None = None


class ReasonModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    code: str
    value: float | str | bool | None = None
    threshold: float | None = None
    description: str | None = None


class AlertModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    alert_id: str
    case_id: str
    alert_type: str
    symbol: str
    exchange: str
    window_start_ts_us: int
    window_end_ts_us: int
    detected_at_ts_us: int
    risk_score: float
    severity: str
    reasons: list[ReasonModel] = Field(default_factory=list)
    evidence: dict[str, Any] = Field(default_factory=dict)
    rule_version: str = "pump-v1"
    model_version: str | None = None
    replay_run_id: str | None = None


class AlertListResponse(BaseModel):
    count: int
    items: list[AlertModel]
    next_cursor: str | None = None


class CaseModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    case_id: str
    symbol: str
    exchange: str
    status: str = "open"
    first_alert_ts_us: int
    last_alert_ts_us: int
    max_risk: float
    alert_types: list[str] = Field(default_factory=list)
    alert_count: int = 0


class CaseListResponse(BaseModel):
    count: int
    items: list[CaseModel]


class CaseStatusUpdateRequest(BaseModel):
    status: str = Field(pattern="^(open|investigating|closed)$")


class FeatureWindowModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    symbol: str
    exchange: str
    window_seconds: int = 60
    window_start_ts_us: int
    window_end_ts_us: int | None = None
    trade_count: int | None = None
    volume_base: float | None = None
    volume_usd: float | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    vwap: float | None = None
    price_change_pct: float | None = None
    taker_buy_ratio: float | None = None
    volume_z: float | None = None
    baseline_volume_usd: float | None = None
    is_complete: bool = True


class CaseDetailResponse(BaseModel):
    case: CaseModel
    alerts: list[AlertModel]
    features: list[FeatureWindowModel]


class WalletRiskResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    address: str
    risk_score: float = Field(ge=0.0, le=1.0)
    status: str = "scored"
    severity: str = "low"
    hops_to_nearest_bad: int | None = None
    nearest_bad_address: str | None = None
    label_sources: list[str] = Field(default_factory=list)
    updated_at_ts_us: int | None = None


class SubgraphNodeModel(BaseModel):
    address: str
    risk_score: float = 0.0
    role: str = "neighbor"
    hop_from_center: int = 0
    is_exchange: bool = False
    hops_to_bad: int | None = None


class SubgraphEdgeModel(BaseModel):
    src: str
    dst: str
    total_usd: float = 0.0
    tx_count: int = 1


class WalletSubgraphResponse(BaseModel):
    center: str
    nodes: list[SubgraphNodeModel] = Field(default_factory=list)
    edges: list[SubgraphEdgeModel] = Field(default_factory=list)
    related_wallets: list[str] = Field(default_factory=list)


class SymbolFeaturesResponse(BaseModel):
    symbol: str
    exchange: str | None = None
    latest: FeatureWindowModel | None = None
    count: int
    items: list[FeatureWindowModel]


class DqReportModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    source: str
    date: str
    records: int = 0
    dup_pct: float = 0.0
    schema_error_pct: float = 0.0
    gaps: int = 0
    p95_lag_ms: float | None = None
    dlq_count: int = 0


class DqReportListResponse(BaseModel):
    count: int
    items: list[DqReportModel]


class MarketOverviewResponse(BaseModel):
    active_pairs: int = 0
    top_anomalies: list[dict[str, Any]] = Field(default_factory=list)
    heatmap: list[dict[str, Any]] = Field(default_factory=list)


class CrossVenueComparisonResponse(BaseModel):
    count: int
    items: list[dict[str, Any]] = Field(default_factory=list)


class EvaluationReportResponse(BaseModel):
    model_config = ConfigDict(extra="allow")
    generated_at: str = ""
    detectors: list[dict[str, Any]] = Field(default_factory=list)
