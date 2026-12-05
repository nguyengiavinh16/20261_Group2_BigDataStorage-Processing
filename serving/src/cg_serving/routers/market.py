from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import CrossVenueComparisonResponse, MarketOverviewResponse

router = APIRouter(tags=["market"])


@router.get("/market/overview", response_model=MarketOverviewResponse)
def market_overview(
    limit: int = Query(20, ge=1, le=100),
    repo: MongoRedisRepository = Depends(get_repo),
) -> MarketOverviewResponse:
    return MarketOverviewResponse.model_validate(repo.get_market_overview(limit=limit))


@router.get("/market/cross-venue", response_model=CrossVenueComparisonResponse)
def cross_venue_comparison(
    limit: int = Query(20, ge=1, le=100),
    repo: MongoRedisRepository = Depends(get_repo),
) -> CrossVenueComparisonResponse:
    items = repo.get_cross_venue_comparison(limit=limit)
    return CrossVenueComparisonResponse(count=len(items), items=items)
