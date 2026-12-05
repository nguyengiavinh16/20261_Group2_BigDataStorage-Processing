"""CryptoGuard API (MLS-03/05/07). Full FastAPI + WebSocket + Dashboard serving app."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from cg_serving.deps import MongoRedisRepository, get_repo
from cg_serving.models import HealthResponse, ServiceCheck
from cg_serving.routers import alerts, cases, dq, evaluation, market, symbols, wallets
from cg_serving.ws import AlertBroadcaster, create_ws_router
from cryptoguard_common.config import load_config

DASHBOARD_DIR = Path(__file__).resolve().parents[2] / "dashboard"


def create_app(start_background_ws: bool | None = None) -> FastAPI:
    cfg = load_config()
    if start_background_ws is None:
        enable_bg = os.environ.get("CG_DISABLE_WS_BG", "0").strip().lower() not in {
            "1",
            "true",
            "yes",
            "on",
        }
    else:
        enable_bg = start_background_ws

    def _resolve_repo() -> MongoRedisRepository:
        override = app.dependency_overrides.get(get_repo)
        return override() if override is not None else get_repo()

    broadcaster = AlertBroadcaster(repo_provider=_resolve_repo)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if enable_bg:
            broadcaster.start(asyncio.get_running_loop())
        try:
            yield
        finally:
            broadcaster.stop()

    app = FastAPI(title="CryptoGuard API", version="0.2.0", lifespan=lifespan)
    app.state.broadcaster = broadcaster
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    def health(repo: MongoRedisRepository = Depends(get_repo)) -> dict:
        if not enable_bg:
            return {"status": "ok"}
        repo_health = repo.check_health()
        mongo_s = ServiceCheck(**repo_health["mongo"])
        redis_s = ServiceCheck(**repo_health["redis"])
        return HealthResponse(
            status="ok" if (mongo_s.ok and redis_s.ok) else "degraded",
            profile=cfg.get("profile", "local"),
            services={"mongo": mongo_s, "redis": redis_s},
            ws_mode=broadcaster.mode,
            current_model=repo_health.get("current_model"),
        ).model_dump()

    app.include_router(alerts.router)
    app.include_router(cases.router)
    app.include_router(wallets.router)
    app.include_router(symbols.router)
    app.include_router(market.router)
    app.include_router(evaluation.router)
    app.include_router(dq.router)
    app.include_router(create_ws_router(broadcaster))

    index_file = DASHBOARD_DIR / "index.html"

    @app.get("/ui", include_in_schema=True, tags=["dashboard"])
    def serve_dashboard() -> Response:
        if index_file.exists():
            return FileResponse(index_file, media_type="text/html")
        return Response("Dashboard not found", status_code=404)

    if DASHBOARD_DIR.exists():
        app.mount("/ui", StaticFiles(directory=str(DASHBOARD_DIR), html=True), name="ui")

    return app


app = create_app()
