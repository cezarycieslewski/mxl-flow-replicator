"""MXL orchestration simulator: web UI + REST API over the MXL Flow Replicator agents."""
from __future__ import annotations

import asyncio
import base64
import binascii
import secrets
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from . import config
from .activity import Activity
from .agents import AgentPool
from .service import Orchestrator, UserError

cfg = config.load()
activity = Activity()
pool = AgentPool(cfg, activity)
orch = Orchestrator(cfg, pool, activity)
STATIC = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(_: FastAPI):
    activity.info(f"Orchestrator started: {len(cfg.agents)} agents ({', '.join(a.name for a in cfg.agents)}), "
                  f"provider {cfg.provider}")
    task = asyncio.create_task(orch.run())
    yield
    task.cancel()
    await pool.close()


app = FastAPI(title="MXL orchestration simulator", version="0.1.0", lifespan=lifespan)


@app.middleware("http")
async def basic_auth(request: Request, call_next):
    if cfg.ui_user and cfg.ui_password and request.url.path != "/healthz":
        ok = False
        header = request.headers.get("authorization", "")
        if header.startswith("Basic "):
            try:
                user, _, password = base64.b64decode(header[6:]).decode().partition(":")
                ok = secrets.compare_digest(user, cfg.ui_user) and secrets.compare_digest(password, cfg.ui_password)
            except (binascii.Error, UnicodeDecodeError):
                ok = False
        if not ok:
            return JSONResponse({"detail": "Authentication required"}, status_code=401,
                                headers={"WWW-Authenticate": 'Basic realm="MXL orchestrator"'})
    return await call_next(request)


@app.exception_handler(UserError)
async def user_error(_: Request, e: UserError):
    return JSONResponse({"detail": str(e)}, status_code=e.status)


class ConnectRequest(BaseModel):
    sourceHost: str
    sourceDomainId: str
    flowId: str
    destHost: str
    destDomainId: str
    provider: str | None = None


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "replications": len(orch.reps)}


@app.get("/api/config")
async def get_config():
    return {"provider": cfg.provider, "pollIntervalS": cfg.poll_interval, "deliveryTimeoutS": cfg.delivery_timeout,
            "agents": [{"name": a.name, "url": a.url, "token": bool(a.token)} for a in cfg.agents]}


@app.get("/api/inventory")
async def inventory():
    return await orch.inventory()


@app.get("/api/replications")
async def replications():
    return {"replications": orch.list()}


@app.post("/api/replications", status_code=202)
async def connect(req: ConnectRequest):
    return await orch.connect(req.model_dump())


@app.post("/api/replications/{rid}/retry", status_code=202)
async def retry(rid: str):
    return await orch.retry(rid)


@app.delete("/api/replications/{rid}", status_code=202)
async def disconnect(rid: str):
    return await orch.disconnect(rid)


@app.get("/api/activity")
async def get_activity(since: int = 0, polling: bool = False):
    return {"entries": activity.since(since, polling)}


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
