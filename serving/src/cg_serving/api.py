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
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool

from cg_serving import obs
from cg_serving.analytics import market_summary
from cg_serving.graph import upstream_graph
from cg_serving.metrics import collect_metrics
from cg_serving.model_registry import CachedPumpModel, pump_model
from cg_serving.queries import (
    QueryError,
    alert_filter,
    case_feature_window,
    case_filter,
    case_payload,
    case_sort,
    check_address,
    check_limit,
    check_range,
    features_filter,
    paginate,
    paginate_cases,
    to_api,
)
from cg_serving.repo import Repo
from cg_serving.settings import settings
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import now_us

app = FastAPI(title="CryptoGuard API", version="0.1.0")
log = get_logger("cg.api")
FEED_POLL_SECONDS = 1.0
FEED_BATCH = 200
# serving/terminal/build.py output (the serving image builds it): the web UI.
TERMINAL_DIR = Path(__file__).resolve().parents[2] / "terminal" / "dist"


@functools.lru_cache(maxsize=1)
def _default_repo() -> Repo:
    from pymongo import MongoClient

    from cryptoguard_common.config import load_config

    cfg = load_config()
    return Repo(
        MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=2000, socketTimeoutMS=2000)[
            cfg["mongo"]["db"]
        ]
    )


def get_repo(mode: str = "live", replay_run_id: str | None = None) -> Repo:
    """FastAPI dependency. Tests replace it with `app.dependency_overrides[get_repo]`."""
    try:
        return Repo(_default_repo().db, mode=mode, run_id=replay_run_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _bad_request(exc: QueryError) -> HTTPException:
    return HTTPException(status_code=400, detail=str(exc))


@app.middleware("http")
async def _metrics(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    label = getattr(route, "path", "unmatched")
    obs.API_REQUESTS.labels(route=label, status=str(response.status_code)).inc()
    obs.API_LATENCY_MS.labels(route=label).observe((time.perf_counter() - start) * 1000)
    return response


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics(repo: Annotated[Repo, Depends(get_repo)]) -> Response:
    from prometheus_client import CONTENT_TYPE_LATEST

    return Response(collect_metrics(repo, settings()), media_type=CONTENT_TYPE_LATEST)


@app.get("/settings")
def ui_settings() -> dict:
    options = settings()
    return {key: options[key] for key in ("grafana_url", "model_grafana_url")}


@app.get("/market/summary")
def market(
    repo: Annotated[Repo, Depends(get_repo)],
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(10000, ge=1, le=20000),
) -> dict:
    try:
        check_range(from_ts_us, to_ts_us)
    except QueryError as exc:
        raise _bad_request(exc) from exc
    bounds = {}
    if from_ts_us is not None:
        bounds["$gte"] = from_ts_us
    if to_ts_us is not None:
        bounds["$lte"] = to_ts_us
    query = {"window_seconds": 60}
    if bounds:
        query["window_start_ts_us"] = bounds
    rows = repo.market_rows(query, limit + 1)
    return {**market_summary(rows[:limit]), "truncated": len(rows) > limit}


@app.get("/data-quality")
def data_quality(
    repo: Annotated[Repo, Depends(get_repo)],
    source: str | None = None,
    from_date: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    to_date: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    limit: int = Query(1000, ge=1, le=5000),
) -> dict:
    query = {}
    if source:
        query["source"] = source
    if from_date and to_date and from_date > to_date:
        raise HTTPException(status_code=400, detail="from_date must be <= to_date")
    if from_date or to_date:
        query["dt"] = {}
        if from_date:
            query["dt"]["$gte"] = from_date
        if to_date:
            query["dt"]["$lte"] = to_date
    rows = repo.quality(query, limit + 1)
    return {"items": [to_api(r) for r in rows[:limit]], "truncated": len(rows) > limit}


# ---------- alerts (MLS-03) ----------
@app.get("/model/summary")
def model_summary(repo: Annotated[Repo, Depends(get_repo)]) -> dict:
    """Saved MLS-08 training provenance and metrics, scoped to the selected replay."""
    doc = repo.model_summary()
    if doc is None:
        return {
            "status": "unavailable",
            "message": "No model is available for the selected mode and replay run.",
        }
    return to_api(doc)


@functools.lru_cache(maxsize=1)
def _pump_models() -> CachedPumpModel:
    from cryptoguard_common.config import load_config

    uri = load_config()["mlflow"]["tracking_uri"]
    return CachedPumpModel(lambda name, alias: pump_model(uri, name, alias))


@functools.lru_cache(maxsize=1)
def _pump_model_name() -> str:
    from cryptoguard_common.config import load_config

    return load_config()["mlflow"].get("pump_model", "cg-pump-model-gold")


@app.get("/models/pump")
def pump_model_info(
    alias: str = Query("champion", pattern=r"^[a-z][a-z0-9_-]{0,31}$"),
) -> dict:
    """The registered pump model behind an alias: version, aliases, decision.json and comparison.json.

    `champion` is what the live detector loads (detector.model_version = <name>@champion). Read from MLflow,
    cached 60 s; {"status": "unavailable"} when the registry cannot be read.
    """
    return _pump_models().get(_pump_model_name(), alias)


@app.get("/retraining/runs")
def retraining_runs(
    repo: Annotated[Repo, Depends(get_repo)], limit: int = Query(20, ge=1, le=100)
) -> dict:
    rows = repo.retraining_runs(limit + 1)
    return {"items": [to_api(row) for row in rows[:limit]], "truncated": len(rows) > limit}


@app.get("/model/scores")
def model_scores(
    repo: Annotated[Repo, Depends(get_repo)],
    symbol: str,
    exchange: str = "binance",
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(2000, ge=1, le=10000),
) -> dict:
    """Read precomputed scores only; no model loading or inference in HTTP handlers."""
    try:
        query = features_filter(
            symbol=symbol, exchange=exchange, from_ts_us=from_ts_us, to_ts_us=to_ts_us
        )
    except QueryError as exc:
        raise _bad_request(exc) from exc
    query.pop("window_seconds", None)
    summary = repo.model_summary()
    if not summary or summary.get("status") != "ready":
        return {"items": [], "truncated": False}
    query["model_version"] = summary["model_version"]
    rows = repo.model_scores(query, limit + 1)
    return {"items": [to_api(r) for r in rows[-limit:]], "truncated": len(rows) > limit}


@app.get("/alerts")
def list_alerts(
    repo: Annotated[Repo, Depends(get_repo)],
    symbol: str | None = None,
    exchange: str | None = None,
    alert_type: str | None = None,
    severity: str | None = None,
    min_risk: float = Query(0.0, ge=0, le=1),
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(50, ge=1, le=500),
    cursor: str | None = None,
) -> dict:
    """Latest alerts, newest first. Returns {"items": [Alert v1...], "next_cursor": str|null}."""
    try:
        query = alert_filter(
            symbol=symbol,
            exchange=exchange,
            alert_type=alert_type,
            severity=severity,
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
def get_alert(alert_id: str, repo: Annotated[Repo, Depends(get_repo)]) -> dict:
    doc = repo.alert(alert_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="alert not found")
    return to_api(doc)


# ---------- cases (MLS-05) ----------
@app.get("/cases")
def list_cases(
    repo: Annotated[Repo, Depends(get_repo)],
    status: str | None = None,
    symbol: str | None = None,
    cursor: str | None = None,
    limit: int = Query(50, ge=1, le=200),
) -> dict:
    """Open cases are sorted by max_risk, others by last alert time."""
    try:
        query = case_filter(status=status, symbol=symbol, cursor=cursor)
        check_limit(limit, 200)
    except QueryError as exc:
        raise _bad_request(exc) from exc
    docs = repo.cases(query, case_sort(status), limit + 1)
    page, next_cursor = paginate_cases(docs, limit, status)
    return {"items": [to_api(d) for d in page], "next_cursor": next_cursor}


@app.get("/cases/{case_id}")
def get_case(case_id: str, repo: Annotated[Repo, Depends(get_repo)]) -> dict:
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
    repo: Annotated[Repo, Depends(get_repo)],
    symbol: str,
    exchange: str = "ALL",
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    limit: int = Query(500, ge=1, le=2000),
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
    repo: Annotated[Repo, Depends(get_repo)],
    ws: WebSocket,
    symbol: str | None = None,
    alert_type: str | None = None,
    severity: str | None = None,
    min_risk: float = 0.0,
) -> None:
    """Pushes alerts detected after the client connects (no backlog; use GET /alerts for history).

    Polls Mongo every FEED_POLL_SECONDS.
    """
    try:
        base = {
            "symbol": symbol,
            "alert_type": alert_type,
            "severity": severity,
            "min_risk": min_risk,
        }
        alert_filter(**base)  # validate before accepting
    except QueryError as exc:
        await ws.close(code=1008, reason=str(exc)[:120])
        return
    await ws.accept()
    obs.WS_CLIENTS.inc()
    cfg = settings()
    last_ts, last_id = now_us(), ""
    try:
        while True:
            # Mongo arrival time, not detector time: backlogged and replay alerts may be old.
            query = {
                "$and": [
                    alert_filter(**base),
                    {
                        "$or": [
                            {"_stored_at_ts_us": {"$gt": last_ts}},
                            {"_stored_at_ts_us": last_ts, "_id": {"$gt": last_id}},
                        ]
                    },
                ]
            }
            docs = await run_in_threadpool(repo.feed, query, cfg["feed_batch"])
            for doc in docs:
                await ws.send_json(to_api(doc))
                last_ts, last_id = doc["_stored_at_ts_us"], doc["_id"]
            if len(docs) < cfg["feed_batch"]:
                await asyncio.sleep(cfg["poll_seconds"])
    except WebSocketDisconnect:
        return
    except Exception as exc:  # Mongo down, etc.: tell the client and stop
        log_kv(log, logging.ERROR, "ws_feed_failed", error=str(exc))
        await ws.close(code=1011, reason="feed unavailable")
    finally:
        obs.WS_CLIENTS.dec()


# ---------- web pages (MLS-05) ----------
def home_page(terminal_dir: Path = TERMINAL_DIR) -> str:
    """Page the site root opens: the terminal, or the API docs when the terminal is not built."""
    return "/terminal/" if terminal_dir.is_dir() else "/docs"


@app.get("/", include_in_schema=False)
@app.get("/ui", include_in_schema=False)  # the former dashboard lived here: keep old links working
@app.get("/ui/{_path:path}", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url=home_page())


if TERMINAL_DIR.is_dir():
    app.mount("/terminal", StaticFiles(directory=TERMINAL_DIR, html=True), name="terminal")


# ---------- wallets (MLS-07) ----------
WALLET_NOT_EXPORTED = (
    "no wallet risk record: never seen, or risk below graph.mongo_min_risk. "
    "This is not a clean verdict."
)


@app.get("/wallets/{address}/risk")
def wallet_risk(address: str, repo: Annotated[Repo, Depends(get_repo)]) -> dict:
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
    address: str, repo: Annotated[Repo, Depends(get_repo)], hops: int = Query(3, ge=1, le=3)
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
