from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import DqReportListResponse

router = APIRouter(tags=["data-quality"])


@router.get("/dq/reports", response_model=DqReportListResponse)
def get_dq_reports(
    source: str | None = None,
    date: str | None = None,
    limit: int = Query(100, ge=1, le=500),
    repo: MongoRedisRepository = Depends(get_repo),
) -> DqReportListResponse:
    items = repo.list_dq_reports(source=source, date=date, limit=limit)
    return DqReportListResponse(count=len(items), items=items)
