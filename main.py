import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from worker import DEFAULT_FOLDERS, recent_logs, worker

log = logging.getLogger("render_worker")


class FoldersPayload(BaseModel):
    folders: list[str] = Field(default_factory=list)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await worker.start()
    yield
    await worker.stop()


app = FastAPI(title="Telegram Folder Sender API", lifespan=lifespan)

raw_origins = [
    o.strip()
    for o in os.getenv("ALLOWED_ORIGINS", "*").split(",")
    if o.strip()
]
allow_all = len(raw_origins) == 1 and raw_origins[0] == "*"

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if allow_all else raw_origins,
    allow_credentials=not allow_all,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"ok": True}


@app.get("/status")
async def get_status():
    return worker.status_dict()


@app.get("/logs")
async def get_logs(limit: int = 80):
    safe_limit = max(1, min(limit, 200))
    lines = list(recent_logs)[-safe_limit:]
    return {"logs": lines}


@app.post("/pause")
async def pause_worker():
    worker.paused = True
    log.info("Envío pausado desde la API.")
    return {"paused": worker.paused}


@app.post("/resume")
async def resume_worker():
    worker.paused = False
    log.info("Envío reanudado desde la API.")
    return {"paused": worker.paused}


@app.post("/folders")
async def set_folders(payload: FoldersPayload):
    cleaned = [f.strip() for f in payload.folders if f and f.strip()]
    worker.target_folders = cleaned if cleaned else list(DEFAULT_FOLDERS)
    counts = await worker.refresh_folders_count()
    log.info(f"Carpetas objetivo actualizadas: {worker.target_folders}")
    return {
        "target_folders": worker.target_folders,
        "folders_count": counts,
    }