import asyncio
import html
import inspect
import logging
import os
import random
from collections import deque
from datetime import datetime, timezone
from itertools import zip_longest
from pathlib import Path
from typing import Any

from telethon import TelegramClient, functions, types
from telethon.errors import (
    ChatWriteForbiddenError,
    FloodWaitError,
    SlowModeWaitError,
    UserBannedInChannelError,
)
from telethon.extensions import html as telethon_html
from telethon.sessions import StringSession
from telethon.tl.types import DocumentAttributeVideo

from welcome_manager import welcome_manager


def load_dotenv_file(env_path: Path = Path(".env")) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


load_dotenv_file()


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name, str(default)).strip()
    try:
        return int(raw)
    except ValueError:
        return default


API_ID = env_int("TG_API_ID", 0)
API_HASH = os.getenv("TG_API_HASH", "").strip()
SESSION_STRING = os.getenv("TG_SESSION_STRING", "").strip()

SOURCE_GROUP = os.getenv("SOURCE_GROUP", "").strip()
SOURCE_TOPIC_NAME = os.getenv("SOURCE_TOPIC_NAME", "spam").strip()
SOURCE_TOPIC_ID = env_int("SOURCE_TOPIC_ID", 0)

DEFAULT_CYCLE_SECONDS = max(10, env_int("CYCLE_SECONDS", 2533))
DEFAULT_MIN_DELAY = max(1, env_int("MIN_DELAY_SECONDS", 47))
DEFAULT_MAX_DELAY = max(DEFAULT_MIN_DELAY, env_int("MAX_DELAY_SECONDS", 96))

MIN_VIDEO_SECONDS = max(1, env_int("MIN_VIDEO_SECONDS", 5))
MAX_VIDEO_SECONDS = max(MIN_VIDEO_SECONDS, env_int("MAX_VIDEO_SECONDS", 17))

DEFAULT_FOLDERS = [
    "musas",
    "traviesas",
    "mk",
    "harley",
    "tammy",
    "babies",
    "peris",
    "sugar",
    "mae",
    "amorpropio",
    "dai",
]
MEDIA_DIR = Path("/tmp/datos_envio/media")
MEDIA_DIR.mkdir(parents=True, exist_ok=True)

recent_logs: deque[str] = deque(maxlen=300)


class MemoryLogHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        recent_logs.append(self.format(record))


log = logging.getLogger("render_worker")
log.setLevel(logging.INFO)
if not any(isinstance(h, MemoryLogHandler) for h in log.handlers):
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    handler = MemoryLogHandler()
    handler.setFormatter(formatter)
    log.addHandler(handler)
if not logging.getLogger().handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def extract_video_duration_seconds(msg: Any) -> float | None:
    media_doc = getattr(msg, "video", None) or getattr(msg, "document", None)
    if not media_doc:
        return None

    mime = (getattr(media_doc, "mime_type", "") or "").lower()
    is_video_obj = getattr(msg, "video", None) is not None or mime.startswith("video/")

    duration = getattr(media_doc, "duration", None)
    for attr in getattr(media_doc, "attributes", []) or []:
        if isinstance(attr, DocumentAttributeVideo):
            is_video_obj = True
            if attr.duration is not None:
                duration = float(attr.duration)
            break

    if not is_video_obj or duration is None:
        return None
    return float(duration)


def is_valid_short_video(
    duration_seconds: float | None,
    min_sec: int = MIN_VIDEO_SECONDS,
    max_sec: int = MAX_VIDEO_SECONDS,
) -> bool:
    if duration_seconds is None:
        return False
    return min_sec <= round(duration_seconds) <= max_sec


class CampaignWorker:
    def __init__(self) -> None:
        self.client: TelegramClient | None = None
        self.task: asyncio.Task | None = None
        self.paused: bool = False
        self.index: int = 0
        self.items: list[dict[str, Any]] = []
        self.excluded_msg_ids: set[int] = set()
        self.skipped_duration_msg_ids: set[int] = set()
        self.target_folders: list[str] = list(DEFAULT_FOLDERS)
        self.folders_count: dict[str, int] = {name: 0 for name in DEFAULT_FOLDERS}
        self.cycle_seconds: int = DEFAULT_CYCLE_SECONDS
        self.min_delay_seconds: int = DEFAULT_MIN_DELAY
        self.max_delay_seconds: int = DEFAULT_MAX_DELAY
        self.last_run: str | None = None
        self.last_error: str | None = None

        self.sending_active: bool = False
        self.tanda_sent: int = 0
        self.tanda_errors: int = 0
        self.tanda_total: int = 0
        self.total_sent_session: int = 0
        self.current_group: str | None = None
        self.current_folder: str | None = None
        self.next_action_at: str | None = None
        self.phase: str = "Iniciando"

    def _normalize_index(self) -> int:
        if not self.items:
            self.index = 0
            return 0
        self.index = self.index % len(self.items)
        return self.index

    def status_dict(self) -> dict[str, Any]:
        total_items = len(self.items)
        current_idx = self._normalize_index() if total_items else 0
        current_item = self.items[current_idx] if total_items else None
        ordered_counts = {
            fname: int(self.folders_count.get(fname, 0))
            for fname in self.target_folders
        }
        return {
            "running": self.task is not None and not self.task.done(),
            "paused": self.paused,
            "phase": "Pausado" if self.paused else self.phase,
            "sending_active": self.sending_active,
            "index": current_idx,
            "total_items": total_items,
            "current_msg_id": current_item["msg_id"] if current_item else None,
            "current_item": self._serialize_item(current_item, current_idx) if current_item else None,
            "target_folders": self.target_folders,
            "folders_count": ordered_counts,
            "tanda_sent": self.tanda_sent,
            "tanda_errors": self.tanda_errors,
            "tanda_total": self.tanda_total,
            "total_sent_session": self.total_sent_session,
            "current_group": self.current_group,
            "current_folder": self.current_folder,
            "next_action_at": self.next_action_at,
            "cycle_seconds": self.cycle_seconds,
            "min_delay_seconds": self.min_delay_seconds,
            "max_delay_seconds": self.max_delay_seconds,
            "video_min_seconds": MIN_VIDEO_SECONDS,
            "video_max_seconds": MAX_VIDEO_SECONDS,
            "last_run": self.last_run,
            "last_error": self.last_error,
        }

    def _serialize_item(self, item: dict[str, Any], idx: int) -> dict[str, Any]:
        return {
            "index": idx,
            "tanda_num": idx + 1,
            "msg_id": item["msg_id"],
            "media_type": item.get("media_type") or "photo",
            "duration": item.get("duration"),
            "text": item.get("text") or "",
            "html_text": item.get("html_text") or html.escape(item.get("text") or "").replace("\n", "<br/>"),
            "has_media": Path(item["file"]).exists(),
            "media_url": f"/media/{item['msg_id']}",
        }

    def list_items(self) -> list[dict[str, Any]]:
        return [self._serialize_item(it, i) for i, it in enumerate(self.items)]

    def delete_item(self, msg_id: int) -> bool:
        current_msg_id = None
        if self.items:
            cur_idx = self._normalize_index()
            current_msg_id = self.items[cur_idx]["msg_id"]

        before_len = len(self.items)
        removed_items = [it for it in self.items if it["msg_id"] == msg_id]
        self.items = [it for it in self.items if it["msg_id"] != msg_id]
        self.excluded_msg_ids.add(msg_id)

        for it in removed_items:
            try:
                p = Path(it["file"])
                if p.exists():
                    p.unlink()
            except Exception:
                pass

        if self.items:
            if current_msg_id is not None and current_msg_id != msg_id:
                new_idx = next((i for i, it in enumerate(self.items) if it["msg_id"] == current_msg_id), 0)
                self.index = new_idx
            else:
                self._normalize_index()
        else:
            self.index = 0

        deleted = len(self.items) < before_len
        if deleted:
            log.info(f"Publicación eliminada desde el panel (msg_id={msg_id}). Restantes: {len(self.items)}")
        return deleted

    def update_item_text(self, msg_id: int, new_text: str) -> dict[str, Any] | None:
        cleaned_text = new_text or ""
        rendered_html = html.escape(cleaned_text).replace("\n", "<br/>")
        for idx, item in enumerate(self.items):
            if item["msg_id"] == msg_id:
                item["text"] = cleaned_text
                item["html_text"] = rendered_html
                item["entities"] = []
                log.info(f"Texto actualizado desde el panel para msg_id={msg_id}")
                return self._serialize_item(item, idx)
        return None

    def get_media_path(self, msg_id: int) -> Path | None:
        for it in self.items:
            if it["msg_id"] == msg_id:
                p = Path(it["file"])
                if p.exists():
                    return p
        for candidate in (
            MEDIA_DIR / f"foto_{msg_id}.jpg",
            MEDIA_DIR / f"video_{msg_id}.mp4",
            MEDIA_DIR / f"video_{msg_id}.mov",
        ):
            if candidate.exists():
                return candidate
        for match in MEDIA_DIR.glob(f"*_{msg_id}.*"):
            if match.is_file():
                return match
        return None

    async def ensure_connected(self, force_reconnect: bool = False) -> None:
        if not API_ID or not API_HASH or not SESSION_STRING:
            raise RuntimeError("Faltan TG_API_ID, TG_API_HASH o TG_SESSION_STRING")

        if self.client is None:
            self.client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)

        if force_reconnect or not self.client.is_connected():
            log.warning("Reconectando cliente de Telegram con StringSession...")
            try:
                if self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            self.client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
            await self.client.connect()

        if not await self.client.is_user_authorized():
            raise RuntimeError("La StringSession no está autorizada")
        welcome_manager.attach_client(self.client, self.ensure_connected)

    async def wait_if_paused(self) -> None:
        while self.paused:
            await asyncio.sleep(1.5)

    def build_entities(self, raw_entities: list[dict], msg_id: Any) -> list:
        entities = []
        for ent_dict in raw_entities:
            try:
                d = dict(ent_dict)
                cls_name = d.pop("_", None) or d.pop("class_name", None)
                if not cls_name:
                    continue
                cls = getattr(types, cls_name, None)
                if cls is None:
                    continue
                sig = inspect.signature(cls.__init__)
                valid_params = {
                    k: v for k, v in d.items()
                    if k in sig.parameters and k != "self"
                }
                entities.append(cls(**valid_params))
            except Exception as exc:
                log.warning(f"No se pudo reconstruir entidad en msg_id={msg_id}: {exc}")
        return entities

    def _render_telegram_html(self, text: str, entities: list) -> str:
        if not text:
            return ""
        try:
            rendered = telethon_html.unparse(text, entities or [])
            return rendered.replace("\n", "<br/>")
        except Exception:
            return html.escape(text).replace("\n", "<br/>")

    async def resolve_topic_id(self, source_entity) -> int | None:
        assert self.client is not None
        if SOURCE_TOPIC_ID > 0:
            return SOURCE_TOPIC_ID
        try:
            res = await self.client(
                functions.messages.GetForumTopicsRequest(
                    peer=source_entity,
                    offset_date=0,
                    offset_id=0,
                    offset_topic=0,
                    limit=100,
                )
            )
            for topic in getattr(res, "topics", []):
                if (getattr(topic, "title", "") or "").strip().lower() == SOURCE_TOPIC_NAME.lower():
                    return topic.id
        except Exception as exc:
            log.warning(f"No se pudo obtener topic '{SOURCE_TOPIC_NAME}': {exc}")
        return None

    def _classify_message_media(self, msg: Any) -> tuple[str | None, float | None]:
        if getattr(msg, "photo", None):
            return "photo", None
        duration = extract_video_duration_seconds(msg)
        if duration is not None:
            if is_valid_short_video(duration, MIN_VIDEO_SECONDS, MAX_VIDEO_SECONDS):
                return "video", duration
            if msg.id not in self.skipped_duration_msg_ids:
                self.skipped_duration_msg_ids.add(msg.id)
                log.warning(
                    f"Video omitido (msg_id={msg.id}, duracion={round(duration, 1)}s): "
                    f"solo se permiten videos entre {MIN_VIDEO_SECONDS}s y {MAX_VIDEO_SECONDS}s."
                )
            return None, None
        return None, None

    async def _download_message_media(self, msg: Any, media_type: str, target_path: Path) -> Path:
        assert self.client is not None
        source_media = msg.photo if media_type == "photo" else (msg.video or msg.document or msg.media)
        downloaded = await self.client.download_media(source_media, file=str(target_path))
        return Path(downloaded) if downloaded else target_path

    async def sync_items(self, prune_missing: bool = True) -> list[dict[str, Any]]:
        await self.ensure_connected()
        assert self.client is not None
        self.phase = "Sincronizando fotos y videos"
        peer_arg: int | str = int(SOURCE_GROUP) if SOURCE_GROUP.lstrip("-").isdigit() else SOURCE_GROUP
        source_entity = await self.client.get_entity(peer_arg)
        topic_id = await self.resolve_topic_id(source_entity)

        valid_topic_id = (
            topic_id
            if isinstance(topic_id, int) and 0 < topic_id <= 2147483647
            else None
        )
        if topic_id is not None and valid_topic_id is None:
            log.warning(f"topic_id={topic_id} fuera de rango int32; se leerán mensajes del grupo sin reply_to.")

        kwargs: dict[str, Any] = {"limit": 200, "reverse": True}
        if valid_topic_id:
            kwargs["reply_to"] = valid_topic_id

        current_msg_id = None
        if self.items:
            current_msg_id = self.items[self._normalize_index()]["msg_id"]

        existing_by_id: dict[int, dict[str, Any]] = {it["msg_id"]: it for it in self.items}
        fetched_entries: list[tuple[Any, str, float | None]] = []

        async def _collect_messages(iter_kwargs: dict[str, Any]) -> None:
            fetched_entries.clear()
            async for msg in self.client.iter_messages(source_entity, **iter_kwargs):
                if msg.id in self.excluded_msg_ids:
                    continue
                m_type, dur = self._classify_message_media(msg)
                if m_type is not None:
                    fetched_entries.append((msg, m_type, dur))

        try:
            await _collect_messages(kwargs)
        except Exception as exc:
            if "reply_to" in kwargs and ("2147483647" in str(exc) or "struct.error" in str(exc)):
                log.warning(f"Fallo con reply_to={valid_topic_id} ({exc}). Reintentando sin reply_to.")
                kwargs.pop("reply_to", None)
                await _collect_messages(kwargs)
            else:
                raise

        fetched_ids = {m.id for m, _, _ in fetched_entries}
        rebuilt_items: list[dict[str, Any]] = []
        added_count = 0
        updated_count = 0

        for msg, m_type, dur in fetched_entries:
            raw_ents = list(msg.entities or [])
            entities_raw = [ent.to_dict() for ent in raw_ents]
            text_val = msg.message or ""
            rendered_html = self._render_telegram_html(text_val, raw_ents)
            default_ext = ".jpg" if m_type == "photo" else ".mp4"
            prefix = "foto" if m_type == "photo" else "video"

            if msg.id in existing_by_id:
                prev = existing_by_id[msg.id]
                file_path = Path(prev["file"])
                if not file_path.exists():
                    file_path = await self._download_message_media(
                        msg, m_type, MEDIA_DIR / f"{prefix}_{msg.id}{default_ext}"
                    )
                if (
                    prev.get("text") != text_val
                    or prev.get("html_text") != rendered_html
                    or prev.get("media_type") != m_type
                ):
                    updated_count += 1
                rebuilt_items.append({
                    "msg_id": msg.id,
                    "media_type": m_type,
                    "duration": dur if dur is not None else prev.get("duration"),
                    "file": str(file_path),
                    "text": text_val,
                    "html_text": rendered_html,
                    "entities": entities_raw,
                })
            else:
                file_path = await self._download_message_media(
                    msg, m_type, MEDIA_DIR / f"{prefix}_{msg.id}{default_ext}"
                )
                rebuilt_items.append({
                    "msg_id": msg.id,
                    "media_type": m_type,
                    "duration": dur,
                    "file": str(file_path),
                    "text": text_val,
                    "html_text": rendered_html,
                    "entities": entities_raw,
                })
                added_count += 1

        removed_ids = [mid for mid in existing_by_id if mid not in fetched_ids]
        if prune_missing:
            for mid in removed_ids:
                try:
                    p = Path(existing_by_id[mid]["file"])
                    if p.exists():
                        p.unlink()
                except Exception:
                    pass
            self.items = rebuilt_items
        else:
            for it in rebuilt_items:
                if it["msg_id"] not in existing_by_id:
                    self.items.append(it)

        if self.items:
            if current_msg_id is not None:
                found_idx = next((i for i, it in enumerate(self.items) if it["msg_id"] == current_msg_id), None)
                self.index = found_idx if found_idx is not None else self._normalize_index()
            else:
                self._normalize_index()
        else:
            self.index = 0

        if added_count or updated_count or (prune_missing and removed_ids):
            log.info(
                f"Sincronización en '{SOURCE_TOPIC_NAME}': +{added_count} nuevas, "
                f"~{updated_count} actualizadas, -{len(removed_ids) if prune_missing else 0} eliminadas. "
                f"Total: {len(self.items)}"
            )

        return self.items

    async def get_folder_groups(self) -> dict[str, list[tuple[object, str]]]:
        await self.ensure_connected()
        assert self.client is not None
        filters_res = None
        dialogs = None

        for attempt in range(1, 4):
            try:
                await self.ensure_connected()
                filters_res = await self.client(functions.messages.GetDialogFiltersRequest())
                dialogs = await self.client.get_dialogs(limit=None)
                break
            except Exception as exc:
                if attempt < 3:
                    wait_s = attempt * 4
                    log.warning(f"Intento {attempt}/3 falló al leer carpetas/diálogos ({exc}). Reintentando en {wait_s}s...")
                    await self.ensure_connected(force_reconnect=True)
                    await asyncio.sleep(wait_s)
                else:
                    raise

        raw_filters = (
            getattr(filters_res, "filters", filters_res)
            if not isinstance(filters_res, list)
            else filters_res
        )
        by_raw_id: dict[int, tuple[object, str]] = {}
        for d in dialogs or []:
            if d.is_group or d.is_channel:
                eid = getattr(d.entity, "id", None)
                if eid is not None:
                    by_raw_id[abs(int(eid))] = (d.entity, d.name or str(eid))

        wanted = {f.strip().lower() for f in self.target_folders if f.strip()}
        result_map: dict[str, list[tuple[object, str]]] = {}
        found_counts_by_lower: dict[str, int] = {}

        for flt in raw_filters:
            title_obj = getattr(flt, "title", None)
            folder_name = (title_obj.text if hasattr(title_obj, "text") else str(title_obj or "")).strip()
            if not folder_name:
                continue
            if wanted and folder_name.lower() not in wanted:
                continue

            raw_peers = (
                list(getattr(flt, "include_peers", []) or [])
                + list(getattr(flt, "pinned_peers", []) or [])
            )
            group_list: list[tuple[object, str]] = []
            seen: set[int] = set()
            for peer in raw_peers:
                raw_pid = (
                    getattr(peer, "channel_id", None)
                    or getattr(peer, "chat_id", None)
                    or getattr(peer, "user_id", None)
                )
                if raw_pid is not None and abs(int(raw_pid)) in by_raw_id:
                    key = abs(int(raw_pid))
                    if key not in seen:
                        group_list.append(by_raw_id[key])
                        seen.add(key)
                    continue
                try:
                    ent = await self.client.get_entity(peer)
                    eid = getattr(ent, "id", None)
                    if eid is not None and abs(int(eid)) not in seen:
                        group_list.append((ent, getattr(ent, "title", None) or str(eid)))
                        seen.add(abs(int(eid)))
                except Exception as exc:
                    log.warning(f"No se pudo resolver chat en '{folder_name}': {exc}")

            result_map[folder_name] = group_list
            found_counts_by_lower[folder_name.lower()] = len(group_list)

        summary: dict[str, int] = {}
        for fname in self.target_folders:
            summary[fname] = found_counts_by_lower.get(fname.strip().lower(), 0)

        self.folders_count = summary
        return result_map

    async def refresh_folders_count(self) -> dict[str, int]:
        for fname in self.target_folders:
            self.folders_count.setdefault(fname, 0)

        if not self.client or not self.client.is_connected():
            return self.status_dict()["folders_count"]

        try:
            await self.get_folder_groups()
        except Exception as exc:
            log.warning(f"No se pudo refrescar conteo de carpetas: {exc}")

        return self.status_dict()["folders_count"]

    def _build_interleaved_queue(
        self, folders: dict[str, list[tuple[object, str]]]
    ) -> list[tuple[str, object, str]]:
        ordered_lists: list[list[tuple[str, object, str]]] = []
        used_keys: set[str] = set()

        for target in self.target_folders:
            matched_name = next((k for k in folders if k.lower() == target.strip().lower()), None)
            if matched_name and matched_name not in used_keys and folders[matched_name]:
                used_keys.add(matched_name)
                ordered_lists.append([(matched_name, peer, gname) for peer, gname in folders[matched_name]])

        for fname, grps in folders.items():
            if fname not in used_keys and grps:
                ordered_lists.append([(fname, peer, gname) for peer, gname in grps])

        queue: list[tuple[str, object, str]] = []
        for round_items in zip_longest(*ordered_lists, fillvalue=None):
            for entry in round_items:
                if entry is not None:
                    queue.append(entry)
        return queue

    async def _send_single(
        self,
        peer: object,
        file_path: Path,
        caption: str,
        entities: list,
        media_type: str = "photo",
    ) -> None:
        assert self.client is not None
        extra_kwargs: dict[str, Any] = {}
        if media_type == "video":
            extra_kwargs["supports_streaming"] = True
        await self.client.send_file(
            entity=peer,
            file=str(file_path),
            caption=caption or None,
            formatting_entities=entities or None,
            **extra_kwargs,
        )

    async def send_interleaved(self, folders: dict[str, list[tuple[object, str]]], item: dict[str, Any]) -> None:
        file_path = Path(item["file"])
        if not folders or not file_path.exists():
            return

        queue = self._build_interleaved_queue(folders)
        if not queue:
            return

        self.sending_active = True
        self.phase = "Enviando tanda"
        self.tanda_sent = 0
        self.tanda_errors = 0
        self.tanda_total = len(queue)

        caption = item.get("text") or ""
        entities = self.build_entities(item.get("entities") or [], item.get("msg_id"))
        media_type = item.get("media_type") or "photo"

        try:
            for idx, (folder_name, peer, gname) in enumerate(queue):
                await self.wait_if_paused()
                self.current_folder = folder_name
                self.current_group = gname
                self.next_action_at = None
                try:
                    await self.ensure_connected()
                    await self._send_single(peer, file_path, caption, entities, media_type=media_type)
                    self.tanda_sent += 1
                    self.total_sent_session += 1
                    log.info(f"Enviado ({media_type}) a '{gname}' [{folder_name}]")
                except (ChatWriteForbiddenError, UserBannedInChannelError, SlowModeWaitError) as exc:
                    self.tanda_errors += 1
                    log.error(f"Error en '{gname}' [{folder_name}]: {exc}")
                except FloodWaitError as exc:
                    self.tanda_errors += 1
                    log.error(f"FloodWait en '{gname}' [{folder_name}]: {exc.seconds}s")
                    await asyncio.sleep(min(exc.seconds + 2, 300))
                except Exception as exc:
                    if "disconnected" in str(exc).lower() or not (self.client and self.client.is_connected()):
                        log.warning(f"Desconexión detectada en '{gname}' [{folder_name}]. Reconectando y reintentando...")
                        try:
                            await self.ensure_connected(force_reconnect=True)
                            await self._send_single(peer, file_path, caption, entities, media_type=media_type)
                            self.tanda_sent += 1
                            self.total_sent_session += 1
                            log.info(f"Enviado tras reconexión a '{gname}' [{folder_name}]")
                        except Exception as retry_exc:
                            self.tanda_errors += 1
                            log.error(f"Error tras reconexión en '{gname}' [{folder_name}]: {retry_exc}")
                    else:
                        self.tanda_errors += 1
                        log.error(f"Error inesperado en '{gname}' [{folder_name}]: {exc}")

                if idx < len(queue) - 1:
                    delay_s = random.randint(self.min_delay_seconds, self.max_delay_seconds)
                    self.next_action_at = datetime.fromtimestamp(
                        datetime.now(timezone.utc).timestamp() + delay_s,
                        tz=timezone.utc,
                    ).isoformat()
                    await asyncio.sleep(delay_s)
        finally:
            self.sending_active = False
            self.current_group = None
            self.current_folder = None
            self.next_action_at = None

    async def loop(self) -> None:
        if not API_ID or not API_HASH or not SESSION_STRING or not SOURCE_GROUP:
            self.last_error = "Faltan TG_API_ID, TG_API_HASH, TG_SESSION_STRING o SOURCE_GROUP"
            log.error(self.last_error)
            return

        try:
            await self.ensure_connected()
        except Exception as exc:
            self.last_error = str(exc)
            log.error(self.last_error)
            return

        log.info("Worker conectado a Telegram con StringSession.")
        self.last_error = None
        await self.refresh_folders_count()

        while True:
            try:
                await self.wait_if_paused()

                items = await self.sync_items(prune_missing=True)
                folders = await self.get_folder_groups()
                if items and folders:
                    idx = self._normalize_index()
                    current = items[idx]
                    self.last_run = datetime.now(timezone.utc).isoformat()
                    log.info(
                        f"Iniciando tanda #{idx + 1}/{len(items)} "
                        f"(msg_id={current['msg_id']}, tipo={current.get('media_type', 'photo')}) en modo intercalado"
                    )
                    await self.send_interleaved(folders, current)
                    if self.items:
                        self.index = (idx + 1) % len(self.items)
                self.last_error = None
            except Exception as exc:
                self.last_error = str(exc)
                log.error(f"Error en ciclo: {exc}")
                try:
                    await self.ensure_connected(force_reconnect=True)
                except Exception as conn_exc:
                    log.error(f"Fallo al reconectar en ciclo: {conn_exc}")

            self.phase = "Esperando siguiente ciclo"
            self.next_action_at = datetime.fromtimestamp(
                datetime.now(timezone.utc).timestamp() + self.cycle_seconds,
                tz=timezone.utc,
            ).isoformat()
            await asyncio.sleep(self.cycle_seconds)

    async def start(self) -> None:
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self.loop())

    async def stop(self) -> None:
        if self.task and not self.task.done():
            self.task.cancel()
        if self.client and self.client.is_connected():
            await self.client.disconnect()


worker = CampaignWorker()