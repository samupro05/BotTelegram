import logging
import os
import mimetypes
from welcome_manager import welcome_manager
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
    path = worker.get_media_path(msg_id)
    if not path or not path.exists():
        raise HTTPException(status_code=404, detail="Media no encontrada")
    guessed_type, _ = mimetypes.guess_type(path.name)
    if not guessed_type:
        guessed_type = "video/mp4" if path.suffix.lower() in (".mp4", ".mov", ".webm", ".mkv") else "image/jpeg"
    return FileResponse(path=str(path), media_type=guessed_type)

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

class WelcomeConfigPayload(BaseModel):
    channel: str | None = None
    enabled: bool | None = None
    min_interval: int | None = None
    max_interval: int | None = None
    batch_limit: int | None = None
    welcome_text: str | None = None
    followup_enabled: bool | None = None
    followup_hours: int | None = None
    followup_text: str | None = None


class WelcomeLinkTogglePayload(BaseModel):
    url: str
    enabled: bool | None = None


@app.get("/welcome/status")
async def get_welcome_status():
    return welcome_manager.status_dict()


@app.post("/welcome/config")
async def update_welcome_config(payload: WelcomeConfigPayload):
    return welcome_manager.update_config(
        channel=payload.channel,
        enabled=payload.enabled,
        min_interval=payload.min_interval,
        max_interval=payload.max_interval,
        batch_limit=payload.batch_limit,
        welcome_text=payload.welcome_text,
        followup_enabled=payload.followup_enabled,
        followup_hours=payload.followup_hours,
        followup_text=payload.followup_text,
    )

@app.post("/welcome/followup/scan")
async def scan_welcome_followups():
    added = welcome_manager.scan_due_followups()
    return {
        "ok": True,
        "added": added,
        "followup_queue_count": len(welcome_manager.followup_queue),
    }


@app.post("/welcome/links/sync")
async def sync_welcome_links(payload: WelcomeConfigPayload | None = None):
    try:
        links = await welcome_manager.fetch_channel_invites(
            channel_override=payload.channel if payload else None
        )
        return {"ok": True, "links": links}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/welcome/links/toggle")
async def toggle_welcome_link(payload: WelcomeLinkTogglePayload):
    updated = welcome_manager.toggle_link(payload.url, payload.enabled)
    if not updated:
        raise HTTPException(status_code=404, detail="Enlace no encontrado")
    return {"ok": True, "link": updated}


@app.post("/welcome/sync-joins")
async def sync_recent_welcome_joins():
    try:
        added = await welcome_manager.sync_recent_admin_joins()
        return {"ok": True, "added": added, "pending_count": len(welcome_manager.pending_queue)}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


class EnqueueImportersPayload(BaseModel):
    url: str
    user_ids: list[int] | None = None


class ApproveRequestsPayload(BaseModel):
    url: str
    user_ids: list[int] | None = None
    send_welcome: bool = True


@app.get("/welcome/links/importers")
async def get_link_importers(url: str, limit: int = 300, requested: bool = False):
    try:
        importers = await welcome_manager.fetch_invite_importers(
            url=url,
            limit=limit,
            requested=requested,
        )
        return {"ok": True, "importers": importers}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/welcome/links/approve-requests")
async def approve_link_requests(payload: ApproveRequestsPayload):
    try:
        result = await welcome_manager.approve_and_enqueue_requests(
            url=payload.url,
            user_ids=payload.user_ids,
            send_welcome=payload.send_welcome,
        )
        return {
            "ok": True,
            **result,
            "pending_count": len(welcome_manager.pending_queue),
        }
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/welcome/links/enqueue-importers")
async def enqueue_link_importers(payload: EnqueueImportersPayload):
    try:
        added = await welcome_manager.enqueue_existing_importers(
            url=payload.url,
            selected_user_ids=payload.user_ids,
        )
        return {
            "ok": True,
            "added": added,
            "pending_count": len(welcome_manager.pending_queue),
        }
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))