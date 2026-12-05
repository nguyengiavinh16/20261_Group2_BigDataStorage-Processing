from __future__ import annotations

import re

from fastapi import APIRouter, Depends, HTTPException, Query

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import WalletRiskResponse, WalletSubgraphResponse

router = APIRouter(tags=["wallets"])
_ETH_RE = re.compile(r"^0x[0-9a-f]{40}$")


def _validate_eth(address: str) -> str:
    clean = (address or "").strip().lower()
    if not _ETH_RE.match(clean):
        raise HTTPException(422, "Invalid Ethereum address: expected 0x + 40 hex chars")
    return clean


@router.get("/wallets/{address}/risk", response_model=WalletRiskResponse)
def wallet_risk(address: str, repo: MongoRedisRepository = Depends(get_repo)) -> WalletRiskResponse:
    clean = _validate_eth(address)
    data = repo.get_wallet_risk(clean)
    if data is None:
        raise HTTPException(404, f"Wallet {clean} not found")
    return WalletRiskResponse.model_validate(data)


@router.get("/wallets/{address}/subgraph", response_model=WalletSubgraphResponse)
def wallet_subgraph(
    address: str,
    max_hops: int = Query(2, ge=1, le=4),
    repo: MongoRedisRepository = Depends(get_repo),
) -> WalletSubgraphResponse:
    clean = _validate_eth(address)
    return WalletSubgraphResponse.model_validate(repo.get_wallet_subgraph(clean, max_hops=max_hops))


@router.get("/wallets/{address}/graph", response_model=WalletSubgraphResponse)
def wallet_graph(
    address: str,
    hops: int = Query(2, ge=1, le=3),
    repo: MongoRedisRepository = Depends(get_repo),
) -> WalletSubgraphResponse:
    clean = _validate_eth(address)
    return WalletSubgraphResponse.model_validate(repo.get_wallet_subgraph(clean, max_hops=hops))
