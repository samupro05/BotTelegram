import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from worker import DEFAULT_FOLDERS, recent_logs, worker

log = logging.getLogger("render_worker")


class FoldersPayload(BaseModel):
    folders: list[str] = Field(default_factory=list)


class SettingsPayload(BaseModel):
    cycle_seconds: int = Field(ge=10, le=86400)
    min_delay_seconds: int = Field(ge=1, le=3600)
    max_delay_seconds: int = Field(ge=1, le=3600)


class TextPayload(BaseModel):
    text: str = ""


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


@app.get("/items")
async def get_items():
    return {"items": worker.list_items()}


@app.patch("/items/{msg_id}")
async def edit_item_text(msg_id: int, payload: TextPayload):
    updated = worker.update_item_text(msg_id, payload.text)
    if not updated:
        raise HTTPException(status_code=404, detail="Publicación no encontrada en la cola")
    return {"ok": True, "item": updated}


@app.delete("/items/{msg_id}")
async def remove_item(msg_id: int):
    deleted = worker.delete_item(msg_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Publicación no encontrada en la cola")
    return {"ok": True, "deleted_msg_id": msg_id, "total_items": len(worker.items)}


@app.get("/media/{msg_id}")
async def get_media(msg_id: int):
    media_path = worker.get_media_path(msg_id)
    if not media_path:
        raise HTTPException(status_code=404, detail="Imagen no encontrada")
    return FileResponse(media_path, media_type="image/jpeg")


@app.get("/logs")
async def get_logs(limit: int = 120):
    safe_limit = max(1, min(limit, 300))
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


@app.post("/settings")
async def update_settings(payload: SettingsPayload):
    min_d = max(1, payload.min_delay_seconds)
    max_d = max(min_d, payload.max_delay_seconds)
    worker.cycle_seconds = max(10, payload.cycle_seconds)
    worker.min_delay_seconds = min_d
    worker.max_delay_seconds = max_d
    log.info(
        f"Tiempos actualizados: min={min_d}s, max={max_d}s, ciclo={worker.cycle_seconds}s"
    )
    return {
        "cycle_seconds": worker.cycle_seconds,
        "min_delay_seconds": worker.min_delay_seconds,
        "max_delay_seconds": worker.max_delay_seconds,
    }


@app.post("/jump/{index}")
async def jump_to_tanda(index: int):
    if not worker.items:
        raise HTTPException(status_code=400, detail="No hay tandas sincronizadas todavía")
    worker.index = index % len(worker.items)
    log.info(f"Tanda cambiada manualmente a #{worker.index + 1}/{len(worker.items)}")
    return worker.status_dict()


@app.post("/sync")
async def force_sync():
    items = await worker.sync_items(prune_missing=True)
    counts = await worker.refresh_folders_count()
    return {
        "total_items": len(items),
        "folders_count": counts,
    }