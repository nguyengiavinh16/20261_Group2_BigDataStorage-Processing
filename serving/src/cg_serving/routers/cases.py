from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import CaseDetailResponse, CaseListResponse, CaseModel, CaseStatusUpdateRequest

router = APIRouter(tags=["cases"])


@router.get("/cases", response_model=CaseListResponse)
def list_cases(
    status: str | None = None,
    symbol: str | None = None,
    limit: int = Query(50, le=200),
    repo: MongoRedisRepository = Depends(get_repo),
) -> CaseListResponse:
    items = repo.list_cases(status=status, symbol=symbol, limit=limit)
    return CaseListResponse(count=len(items), items=items)


@router.get("/cases/{case_id:path}", response_model=CaseDetailResponse)
def get_case(case_id: str, repo: MongoRedisRepository = Depends(get_repo)) -> CaseDetailResponse:
    detail = repo.get_case_detail(case_id)
    if detail is None:
        raise HTTPException(404, f"case_id {case_id!r} not found")
    return CaseDetailResponse.model_validate(detail)


@router.patch("/cases/{case_id:path}", response_model=CaseModel)
def update_case_status(
    case_id: str,
    body: CaseStatusUpdateRequest,
    repo: MongoRedisRepository = Depends(get_repo),
) -> CaseModel:
    updated = repo.update_case_status(case_id, body.status)
    if updated is None:
        raise HTTPException(404, f"case_id {case_id!r} not found")
    return CaseModel.model_validate(updated)
