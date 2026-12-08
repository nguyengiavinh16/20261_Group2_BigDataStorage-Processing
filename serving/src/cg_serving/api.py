"""CryptoGuard API (MLS-03 alerts; MLS-05 cases, features, live feed and dashboard; MLS-07 wallets).

Run locally: PYTHONPATH=serving/src uvicorn cg_serving.api:app --reload --port 8000
Then open http://localhost:8000/ (dashboard) or http://localhost:8000/docs (OpenAPI).
Every response returns contract-shaped documents minus Mongo's _id. Timestamps stay *_ts_us
integers; the UI formats them. Routes and rules: serving/API.md.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool

from cg_serving import obs
from cg_serving.graph import upstream_graph
from cg_serving.queries import (
    QueryError,
    StreamCursor,
    alert_filter,
    case_feature_window,
    case_filter,
    case_payload,
    case_sort,
    check_address,
    check_limit,
    features_filter,
    paginate,
    to_api,
)
from cg_serving.repo import Repo
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import now_us

app = FastAPI(title="CryptoGuard API", version="0.1.0")
log = get_logger("cg.api")
FEED_POLL_SECONDS = 1.0
FEED_BATCH = 200
DASHBOARD_DIR = Path(__file__).resolve().parents[2] / "dashboard"


@functools.lru_cache(maxsize=1)
def _default_repo() -> Repo:
    from pymongo import MongoClient

    from cryptoguard_common.config import load_config

    cfg = load_config()
    return Repo(MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["db"]])


def get_repo() -> Repo:
    """FastAPI dependency. Tests replace it with `app.dependency_overrides[get_repo]`."""
    return _default_repo()


def _bad_request(exc: QueryError) -> HTTPException:
    return HTTPException(status_code=400, detail=str(exc))


@app.middleware("http")
async def _metrics(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    # VERIFY: request.scope["route"] is set by the Starlette router in the pinned version
    route = request.scope.get("route")
    label = getattr(route, "path", "unmatched")
    obs.API_REQUESTS.labels(route=label, status=str(response.status_code)).inc()
    obs.API_LATENCY_MS.labels(route=label).observe((time.perf_counter() - start) * 1000)
    return response


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


# ---------- alerts (MLS-03) ----------
@app.get("/alerts")
def list_alerts(
    symbol: str | None = None,
    exchange: str | None = None,
    alert_type: str | None = None,
    min_risk: float = Query(0.0, ge=0, le=1),
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(50, ge=1, le=500),
    cursor: str | None = None,
    repo: Repo = Depends(get_repo),
) -> dict:
    """Latest alerts, newest first. Returns {"items": [Alert v1...], "next_cursor": str|null}."""
    try:
        query = alert_filter(
            symbol=symbol,
            exchange=exchange,
            alert_type=alert_type,
            min_risk=min_risk,
            from_ts_us=from_ts_us,
            to_ts_us=to_ts_us,
            cursor=cursor,
        )
        check_limit(limit, 500)
    except QueryError as exc:
        raise _bad_request(exc) from exc
    docs = repo.alerts(query, limit + 1)
    items, next_cursor = paginate(docs, limit)
    return {"items": [to_api(d) for d in items], "next_cursor": next_cursor}


@app.get("/alerts/{alert_id}")
def get_alert(alert_id: str, repo: Repo = Depends(get_repo)) -> dict:
    doc = repo.alert(alert_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="alert not found")
    return to_api(doc)


# ---------- cases (MLS-05) ----------
@app.get("/cases")
def list_cases(
    status: str | None = None,
    symbol: str | None = None,
    limit: int = Query(50, ge=1, le=200),
    repo: Repo = Depends(get_repo),
) -> dict:
    """Open cases are sorted by max_risk, others by last alert time."""
    try:
        query = case_filter(status=status, symbol=symbol)
        check_limit(limit, 200)
    except QueryError as exc:
        raise _bad_request(exc) from exc
    docs = repo.cases(query, case_sort(status), limit)
    return {"items": [to_api(d) for d in docs]}


@app.get("/cases/{case_id}")
def get_case(case_id: str, repo: Repo = Depends(get_repo)) -> dict:
    """Case + its alerts + features from 30 min before the first alert to 30 min after the last."""
    case = repo.case(case_id)
    if case is None:
        raise HTTPException(status_code=404, detail="case not found")
    lo, hi = case_feature_window(case)
    feature_query = features_filter(
        symbol=case["symbol"], exchange=case["exchange"], from_ts_us=lo, to_ts_us=hi
    )
    features = repo.features(feature_query, limit=2000)
    return case_payload(case, repo.case_alerts(case_id), features)


# ---------- features (MLS-05) ----------
@app.get("/symbols/{symbol}/features")
def symbol_features(
    symbol: str,
    exchange: str = "ALL",
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(500, ge=1, le=2000),
    repo: Repo = Depends(get_repo),
) -> dict:
    """Without a time range the newest `limit` windows are returned, ascending."""
    try:
        query = features_filter(
            symbol=symbol, exchange=exchange, from_ts_us=from_ts_us, to_ts_us=to_ts_us
        )
        check_limit(limit, 2000)
    except QueryError as exc:
        raise _bad_request(exc) from exc
    newest = from_ts_us is None and to_ts_us is None
    docs = repo.features(query, limit, newest=newest)
    return {"items": [to_api(d) for d in docs]}


# ---------- live feed (MLS-05) ----------
@app.websocket("/ws/alerts")
async def ws_alerts(
    ws: WebSocket,
    symbol: str | None = None,
    alert_type: str | None = None,
    min_risk: float = 0.0,
    repo: Repo = Depends(get_repo),
) -> None:
    """Pushes alerts detected after the client connects (no backlog; use GET /alerts for history).

    Polls Mongo every FEED_POLL_SECONDS. Design: serving/dashboard/DECISIONS.md.
    """
    try:
        base = {"symbol": symbol, "alert_type": alert_type, "min_risk": min_risk}
        alert_filter(**base)  # validate before accepting
    except QueryError as exc:
        await ws.close(code=1008, reason=str(exc)[:120])
        return
    await ws.accept()
    obs.WS_CLIENTS.inc()
    stream = StreamCursor(now_us())
    try:
        while True:
            query = alert_filter(**base, from_ts_us=stream.last_ts)
            docs = await run_in_threadpool(repo.alerts_ascending, query, FEED_BATCH)
            for doc in stream.accept(docs):
                await ws.send_json(to_api(doc))
            await asyncio.sleep(FEED_POLL_SECONDS)
    except WebSocketDisconnect:
        return
    except Exception as exc:  # Mongo down, etc.: tell the client and stop
        log_kv(log, logging.ERROR, "ws_feed_failed", error=str(exc))
        await ws.close(code=1011, reason="feed unavailable")
    finally:
        obs.WS_CLIENTS.dec()


# ---------- dashboard (MLS-05) ----------
@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/ui/index.html")


if DASHBOARD_DIR.is_dir():
    app.mount("/ui", StaticFiles(directory=DASHBOARD_DIR, html=True), name="ui")


# ---------- wallets (MLS-07) ----------
WALLET_NOT_EXPORTED = (
    "no wallet risk record: never seen, or risk below graph.mongo_min_risk. "
    "This is not a clean verdict."
)


@app.get("/wallets/{address}/risk")
def wallet_risk(address: str, repo: Repo = Depends(get_repo)) -> dict:
    """WalletRisk v1 for a lowercase 0x address (API.md §2).

    404 means the address is missing from the R4 export, not that it is clean.
    """
    try:
        check_address(address)
    except QueryError as exc:
        raise _bad_request(exc) from exc
    doc = repo.wallet(address)
    if doc is None:
        raise HTTPException(status_code=404, detail=WALLET_NOT_EXPORTED)
    return to_api(doc)


@app.get("/wallets/{address}/graph")
def wallet_graph(
    address: str, hops: int = Query(3, ge=1, le=3), repo: Repo = Depends(get_repo)
) -> dict:
    """Upstream money flow of an address and the path from its nearest bad wallet (MLS-07).

    path is null when there is no bad wallet within `hops`, or its edges are not exported.
    """
    risk = wallet_risk(address, repo)  # same 400 / 404 rules
    as_of = risk["as_of_date"]
    graph = upstream_graph(
        address,
        hops=hops,
        edges_into=lambda nodes: repo.edges_into(nodes, as_of),
        exchanges_among=repo.exchanges_among,
        target=risk.get("nearest_bad_address"),
    )
    return {"address": address, "as_of_date": as_of, **graph}
