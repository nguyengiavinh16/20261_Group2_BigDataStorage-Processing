from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import AlertListResponse, AlertModel

router = APIRouter(tags=["alerts"])


@router.get("/alerts", response_model=AlertListResponse)
def list_alerts(
    symbol: str | None = None,
    exchange: str | None = None,
    alert_type: str | None = None,
    min_risk: float = Query(0.0, ge=0, le=1),
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(50, le=500),
    repo: MongoRedisRepository = Depends(get_repo),
) -> AlertListResponse:
    items = repo.list_alerts(
        symbol=symbol,
        exchange=exchange,
        alert_type=alert_type,
        min_risk=min_risk,
        from_ts_us=from_ts_us,
        to_ts_us=to_ts_us,
        limit=limit,
    )
    return AlertListResponse(count=len(items), items=items)


@router.get("/alerts/{alert_id}", response_model=AlertModel)
def get_alert(alert_id: str, repo: MongoRedisRepository = Depends(get_repo)) -> AlertModel:
    doc = repo.get_alert(alert_id)
    if doc is None:
        raise HTTPException(404, f"alert_id {alert_id!r} not found")
    return AlertModel.model_validate(doc)
