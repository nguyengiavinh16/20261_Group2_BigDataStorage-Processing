from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import SymbolFeaturesResponse

router = APIRouter(tags=["symbols"])


@router.get("/symbols/{symbol}/features", response_model=SymbolFeaturesResponse)
def symbol_features(
    symbol: str,
    exchange: str = "ALL",
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(60, ge=1, le=500),
    repo: MongoRedisRepository = Depends(get_repo),
) -> SymbolFeaturesResponse:
    return SymbolFeaturesResponse.model_validate(
        repo.get_symbol_features(
            symbol, exchange=exchange, from_ts_us=from_ts_us, to_ts_us=to_ts_us, limit=limit
        )
    )
