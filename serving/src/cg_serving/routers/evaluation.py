from __future__ import annotations

from fastapi import APIRouter, Depends

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import EvaluationReportResponse

router = APIRouter(tags=["evaluation"])


@router.get("/evaluation/report", response_model=EvaluationReportResponse)
def get_evaluation_report(
    repo: MongoRedisRepository = Depends(get_repo),
) -> EvaluationReportResponse:
    return EvaluationReportResponse.model_validate(repo.get_latest_evaluation_report())
