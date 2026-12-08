import asyncio
import json
import logging
import random
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from telethon import TelegramClient, events, functions, types
from telethon.errors import (
    FloodWaitError,
    PeerFloodError,
    UserIsBlockedError,
    UserPrivacyRestrictedError,
)

log = logging.getLogger("render_worker")

STATE_DIR = Path("/tmp/datos_envio")
STATE_DIR.mkdir(parents=True, exist_ok=True)
WELCOME_STATE_FILE = STATE_DIR / "welcome_state.json"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _invite_key(link_url: str) -> str:
    return (link_url or "").strip().rstrip("/")


class WelcomeLinkManager:
    def __init__(self) -> None:
        self.client: TelegramClient | None = None
        self.ensure_connected_cb = None
        self.worker_task: asyncio.Task | None = None
        self._handlers_registered: bool = False

        # Configuración persistente
        self.channel: str = ""
        self.enabled: bool = False
        self.min_interval: int = 55
        self.max_interval: int = 115
        self.batch_limit: int = 25
        self.welcome_text: str = (
            "Hola {nombre} 👋✨ Qué bueno verte por aquí desde {enlace}.\n\n"
            "Si quieres ver todo el contenido exclusivo y hablar directo conmigo, escríbeme aquí."
        )

        # Enlaces del canal: key = link_url
        self.links: dict[str, dict[str, Any]] = {}

        # Cola pendiente y registro de enviados
        self.pending_queue: deque[dict[str, Any]] = deque()
        self.recipients: list[dict[str, Any]] = []
        self.sent_user_ids: set[int] = set()
        self.processed_admin_event_ids: set[int] = set()
        self.logs: deque[str] = deque(maxlen=250)

        # Métricas en vivo
        self.sending_now: bool = False
        self.current_target: str | None = None
        self.next_send_at: str | None = None
        self.sent_in_round: int = 0
        self.last_error: str | None = None
        self._last_poll_ts: float = 0.0

        self._load_state()

    def _log(self, level: str, msg: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        line = f"{ts} | {level} | {msg}"
        self.logs.append(line)
        if level == "ERROR":
            log.error(f"[Welcome] {msg}")
        elif level == "WARNING":
            log.warning(f"[Welcome] {msg}")
        else:
            log.info(f"[Welcome] {msg}")

    def _load_state(self) -> None:
        if not WELCOME_STATE_FILE.exists():
            return
        try:
            data = json.loads(WELCOME_STATE_FILE.read_text(encoding="utf-8"))
            self.channel = data.get("channel", "")
            self.enabled = bool(data.get("enabled", False))
            self.min_interval = int(data.get("min_interval", 55))
            self.max_interval = int(data.get("max_interval", 115))
            self.batch_limit = int(data.get("batch_limit", 25))
            self.welcome_text = data.get("welcome_text", self.welcome_text)
            self.links = data.get("links", {})
            self.recipients = data.get("recipients", [])
            self.sent_user_ids = {
                int(r["user_id"])
                for r in self.recipients
                if r.get("status") in ("sent", "replied", "error") and r.get("user_id")
            }
        except Exception as exc:
            log.warning(f"No se pudo cargar welcome_state.json: {exc}")

    def _save_state(self) -> None:
        try:
            payload = {
                "channel": self.channel,
                "enabled": self.enabled,
                "min_interval": self.min_interval,
                "max_interval": self.max_interval,
                "batch_limit": self.batch_limit,
                "welcome_text": self.welcome_text,
                "links": self.links,
                "recipients": self.recipients[:500],
            }
            WELCOME_STATE_FILE.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception as exc:
            log.warning(f"No se pudo guardar welcome_state.json: {exc}")

    def attach_client(self, client: TelegramClient, ensure_connected_cb) -> None:
        self.client = client
        self.ensure_connected_cb = ensure_connected_cb

        if not self._handlers_registered:
            self._handlers_registered = True

            @client.on(events.ChatAction)
            async def _on_chat_action(event):
                await self._handle_chat_action(event)

            @client.on(events.NewMessage(incoming=True))
            async def _on_incoming_dm(event):
                await self._handle_incoming_dm(event)

        if self.worker_task is None or self.worker_task.done():
            self.worker_task = asyncio.create_task(self._queue_loop())

    def status_dict(self) -> dict[str, Any]:
        links_list = list(self.links.values())
        active_links = [l for l in links_list if l.get("enabled")]
        sent_count = sum(1 for r in self.recipients if r.get("status") in ("sent", "replied"))
        replied_count = sum(1 for r in self.recipients if r.get("status") == "replied")
        error_count = sum(1 for r in self.recipients if r.get("status") == "error")

        return {
            "channel": self.channel,
            "enabled": self.enabled,
            "min_interval": self.min_interval,
            "max_interval": self.max_interval,
            "batch_limit": self.batch_limit,
            "welcome_text": self.welcome_text,
            "links": links_list,
            "active_links_count": len(active_links),
            "pending_count": len(self.pending_queue),
            "sending_now": self.sending_now,
            "current_target": self.current_target,
            "next_send_at": self.next_send_at,
            "sent_total": sent_count,
            "replied_total": replied_count,
            "error_total": error_count,
            "recipients": self.recipients[:200],
            "logs": list(self.logs)[-150:],
            "last_error": self.last_error,
        }

    async def _resolve_channel_entity(self):
        if not self.channel.strip():
            raise ValueError("Debes indicar el @usuario o ID del canal primero")
        if self.ensure_connected_cb:
            await self.ensure_connected_cb()
        assert self.client is not None
        raw = self.channel.strip()
        peer: int | str = int(raw) if raw.lstrip("-").isdigit() else raw
        return await self.client.get_entity(peer)

    async def fetch_channel_invites(self, channel_override: str | None = None) -> list[dict[str, Any]]:
        if channel_override is not None:
            self.channel = channel_override.strip()

        entity = await self._resolve_channel_entity()
        assert self.client is not None
        me = await self.client.get_me()

        res = await self.client(
            functions.messages.GetExportedChatInvitesRequest(
                peer=entity,
                admin_id=me.id,
                limit=100,
            )
        )

        updated_links: dict[str, dict[str, Any]] = {}
        for inv in getattr(res, "invites", []):
            url = _invite_key(getattr(inv, "link", ""))
            if not url:
                continue
            prev = self.links.get(url, {})
            title = (getattr(inv, "title", None) or prev.get("label") or "Enlace sin nombre").strip()
            revoked = bool(getattr(inv, "revoked", False))
            updated_links[url] = {
                "id": url,
                "label": title,
                "url": url,
                "joined_count": int(getattr(inv, "usage", 0) or 0),
                "revoked": revoked,
                "request_needed": bool(getattr(inv, "request_needed", False)),
                "enabled": bool(prev.get("enabled", False)) and not revoked,
            }

        self.links = updated_links
        self._save_state()
        self._log("INFO", f"Enlaces sincronizados desde '{self.channel}': {len(updated_links)} encontrados.")
        return list(self.links.values())

    def toggle_link(self, url: str, enabled: bool | None = None) -> dict[str, Any] | None:
        key = _invite_key(url)
        if key not in self.links:
            return None
        next_val = (not self.links[key]["enabled"]) if enabled is None else bool(enabled)
        self.links[key]["enabled"] = next_val
        self._save_state()
        self._log(
            "INFO",
            f"Enlace [{self.links[key]['label']}] {'ACTIVADO' if next_val else 'DESACTIVADO'} para bienvenidas.",
        )
        return self.links[key]

    def update_config(
        self,
        channel: str | None = None,
        enabled: bool | None = None,
        min_interval: int | None = None,
        max_interval: int | None = None,
        batch_limit: int | None = None,
        welcome_text: str | None = None,
    ) -> dict[str, Any]:
        if channel is not None:
            self.channel = channel.strip()
        if enabled is not None:
            self.enabled = bool(enabled)
        if min_interval is not None:
            self.min_interval = max(5, int(min_interval))
        if max_interval is not None:
            self.max_interval = max(self.min_interval, int(max_interval))
        if batch_limit is not None:
            self.batch_limit = max(1, int(batch_limit))
        if welcome_text is not None:
            self.welcome_text = welcome_text

        self._save_state()
        self._log(
            "INFO",
            f"Configuración guardada: canal='{self.channel}', activo={self.enabled}, pausa={self.min_interval}s-{self.max_interval}s",
        )
        return self.status_dict()

    def _build_message(self, first_name: str, username: str | None, link_label: str) -> str:
        clean_name = (first_name or "hola").strip()
        user_tag = f"@{username}" if username else clean_name
        return (
            self.welcome_text.replace("{nombre}", clean_name)
            .replace("{usuario}", user_tag)
            .replace("{enlace}", link_label)
        )

    def _match_link_config(self, invite_url: str, invite_title: str | None = None) -> dict[str, Any] | None:
        key = _invite_key(invite_url)
        if key in self.links:
            return self.links[key]

        # Comparación flexible por sufijo del hash (+XXXX o joinchat/XXXX)
        slug = key.rsplit("/", 1)[-1]
        if slug:
            for stored_url, cfg in self.links.items():
                if stored_url.endswith(slug):
                    return cfg

        # Respaldo por título exacto del enlace
        if invite_title:
            clean_title = invite_title.strip().lower()
            for cfg in self.links.values():
                if (cfg.get("label") or "").strip().lower() == clean_title:
                    return cfg

        return None

    def _enqueue_member(
        self,
        user_obj: Any,
        invite_url: str,
        invite_title: str | None = None,
    ) -> bool:
        if not user_obj or getattr(user_obj, "bot", False):
            return False

        uid = int(user_obj.id)
        link_cfg = self._match_link_config(invite_url, invite_title)

        if not link_cfg:
            self._log("WARNING", f"Ingreso detectado por enlace no registrado ({invite_title or invite_url}). Pulsa 'Cargar enlaces'.")
            return False

        if not link_cfg.get("enabled"):
            return False

        if uid in self.sent_user_ids or any(q["user_id"] == uid for q in self.pending_queue):
            return False

        first_name = getattr(user_obj, "first_name", "") or ""
        last_name = getattr(user_obj, "last_name", "") or ""
        full_name = f"{first_name} {last_name}".strip() or f"Usuario {uid}"
        username = getattr(user_obj, "username", None)
        label = invite_title or link_cfg.get("label") or "Enlace"

        entry = {
            "user_id": uid,
            "full_name": full_name,
            "first_name": first_name or full_name,
            "username": username,
            "link_url": link_cfg["url"],
            "link_label": label,
            "joined_at": _now_iso(),
        }
        self.pending_queue.append(entry)
        self._log("INFO", f"En cola [{label}]: {full_name} ({'@' + username if username else f'id:{uid}'})")
        return True

    async def _handle_chat_action(self, event) -> None:
        if not self.enabled or not self.channel.strip():
            return
        if not (event.user_joined or event.user_added):
            return

        try:
            target_entity = await self._resolve_channel_entity()
            if abs(int(event.chat_id)) != abs(int(target_entity.id)):
                return
        except Exception:
            return

        action = getattr(event, "action_message", None)
        raw_action = getattr(action, "action", None)
        invite_obj = getattr(raw_action, "invite", None) or getattr(event, "invite", None)
        invite_url = _invite_key(getattr(invite_obj, "link", "") if invite_obj else "")
        invite_title = getattr(invite_obj, "title", None) if invite_obj else None

        if not invite_url and not invite_title:
            return

        users = await event.get_users()
        for u in users or []:
            self._enqueue_member(u, invite_url, invite_title)

    async def sync_recent_admin_joins(self, silent: bool = False) -> int:
        entity = await self._resolve_channel_entity()
        assert self.client is not None

        res = await self.client(
            functions.channels.GetAdminLogRequest(
                channel=entity,
                q="",
                max_id=0,
                min_id=0,
                limit=50,
                events_filter=types.ChannelAdminLogEventsFilter(join=True, invites=True),
            )
        )
        users_by_id = {u.id: u for u in getattr(res, "users", [])}
        added = 0

        for ev in reversed(getattr(res, "events", [])):
            if ev.id in self.processed_admin_event_ids:
                continue
            self.processed_admin_event_ids.add(ev.id)

            act = getattr(ev, "action", None)
            inv = getattr(act, "invite", None)
            if inv is not None:
                url = _invite_key(getattr(inv, "link", ""))
                title = getattr(inv, "title", None)
                user_obj = users_by_id.get(ev.user_id)
                if (url or title) and user_obj and self._enqueue_member(user_obj, url, title):
                    added += 1

        if not silent or added > 0:
            self._log("INFO", f"Revisión de canal: {added} miembros nuevos añadidos a la cola.")
        return added


    async def fetch_invite_importers(self, url: str, limit: int = 100) -> list[dict[str, Any]]:
        key = _invite_key(url)
        entity = await self._resolve_channel_entity()
        assert self.client is not None

        res = await self.client(
            functions.messages.GetChatInviteImportersRequest(
                peer=entity,
                link=key,
                offset_date=0,
                offset_user=types.InputUserEmpty(),
                limit=min(max(1, limit), 100),
            )
        )

        users_by_id = {u.id: u for u in getattr(res, "users", [])}
        queued_ids = {int(q["user_id"]) for q in self.pending_queue}
        link_cfg = self.links.get(key, {})
        link_label = link_cfg.get("label") or "Enlace"

        importers_list: list[dict[str, Any]] = []
        for imp in getattr(res, "importers", []):
            uid = int(imp.user_id)
            u = users_by_id.get(uid)
            if not u or getattr(u, "bot", False):
                continue

            first_name = getattr(u, "first_name", "") or ""
            last_name = getattr(u, "last_name", "") or ""
            full_name = f"{first_name} {last_name}".strip() or f"Usuario {uid}"
            username = getattr(u, "username", None)
            joined_dt = getattr(imp, "date", None)
            joined_iso = joined_dt.isoformat() if isinstance(joined_dt, datetime) else None

            already_sent = uid in self.sent_user_ids
            in_queue = uid in queued_ids

            importers_list.append({
                "user_id": uid,
                "full_name": full_name,
                "first_name": first_name or full_name,
                "username": username,
                "link_url": key,
                "link_label": link_label,
                "joined_at": joined_iso,
                "already_sent": already_sent,
                "in_queue": in_queue,
            })

        self._log("INFO", f"Historial leído para [{link_label}]: {len(importers_list)} miembros encontrados.")
        return importers_list

    async def enqueue_existing_importers(
        self,
        url: str,
        selected_user_ids: list[int] | None = None,
    ) -> int:
        key = _invite_key(url)
        link_cfg = self.links.get(key)
        if not link_cfg:
            raise ValueError("Enlace no encontrado. Pulsa primero 'Cargar enlaces'.")

        importers = await self.fetch_invite_importers(key, limit=100)
        allowed_set = {int(x) for x in selected_user_ids} if selected_user_ids else None
        queued_ids = {int(q["user_id"]) for q in self.pending_queue}
        added = 0

        # Encolar del más antiguo al más reciente
        for imp in reversed(importers):
            uid = int(imp["user_id"])
            if allowed_set is not None and uid not in allowed_set:
                continue
            if uid in self.sent_user_ids or uid in queued_ids:
                continue

            self.pending_queue.append({
                "user_id": uid,
                "full_name": imp["full_name"],
                "first_name": imp["first_name"],
                "username": imp.get("username"),
                "link_url": key,
                "link_label": imp["link_label"],
                "joined_at": imp.get("joined_at") or _now_iso(),
            })
            queued_ids.add(uid)
            added += 1

        self._log(
            "INFO",
            f"Encolados {added} miembros anteriores de [{link_cfg.get('label', 'Enlace')}] para envío con intervalos.",
        )
        return added

    async def fetch_invite_importers(
        self,
        url: str,
        limit: int = 300,
        requested: bool = False,
    ) -> list[dict[str, Any]]:
        key = _invite_key(url)
        entity = await self._resolve_channel_entity()
        assert self.client is not None

        users_by_id: dict[int, Any] = {}
        raw_importers: list[Any] = []
        offset_date: int | datetime = 0
        offset_user: Any = types.InputUserEmpty()
        page_size = 100
        max_pages = max(1, (min(max(1, limit), 500) + page_size - 1) // page_size)
        seen_uids: set[int] = set()

        for _ in range(max_pages):
            res = await self.client(
                functions.messages.GetChatInviteImportersRequest(
                    peer=entity,
                    link=key,
                    requested=requested or None,
                    offset_date=offset_date,
                    offset_user=offset_user,
                    limit=page_size,
                )
            )
            for u in getattr(res, "users", []):
                users_by_id[int(u.id)] = u

            page_imps = list(getattr(res, "importers", []) or [])
            if not page_imps:
                break

            added_in_page = 0
            for imp in page_imps:
                uid = int(imp.user_id)
                if uid not in seen_uids:
                    seen_uids.add(uid)
                    raw_importers.append(imp)
                    added_in_page += 1

            last_imp = page_imps[-1]
            last_user = users_by_id.get(int(last_imp.user_id))
            if added_in_page == 0 or len(page_imps) < page_size or not last_user:
                break

            offset_date = getattr(last_imp, "date", 0) or 0
            offset_user = await self.client.get_input_entity(last_user)

        queued_ids = {int(q["user_id"]) for q in self.pending_queue}
        link_cfg = self.links.get(key, {})
        link_label = link_cfg.get("label") or "Enlace"

        importers_list: list[dict[str, Any]] = []
        for imp in raw_importers:
            uid = int(imp.user_id)
            u = users_by_id.get(uid)
            if not u or getattr(u, "bot", False):
                continue

            first_name = getattr(u, "first_name", "") or ""
            last_name = getattr(u, "last_name", "") or ""
            full_name = f"{first_name} {last_name}".strip() or f"Usuario {uid}"
            username = getattr(u, "username", None)
            joined_dt = getattr(imp, "date", None)
            joined_iso = joined_dt.isoformat() if isinstance(joined_dt, datetime) else None

            importers_list.append({
                "user_id": uid,
                "full_name": full_name,
                "first_name": first_name or full_name,
                "username": username,
                "link_url": key,
                "link_label": link_label,
                "joined_at": joined_iso,
                "is_request": bool(requested),
                "already_sent": uid in self.sent_user_ids,
                "in_queue": uid in queued_ids,
            })

        kind_txt = "solicitudes pendientes" if requested else "miembros"
        self._log("INFO", f"Historial leído para [{link_label}]: {len(importers_list)} {kind_txt}.")
        return importers_list

    async def approve_and_enqueue_requests(
        self,
        url: str,
        user_ids: list[int] | None = None,
        send_welcome: bool = True,
    ) -> dict[str, int]:
        key = _invite_key(url)
        link_cfg = self.links.get(key)
        if not link_cfg:
            raise ValueError("Enlace no encontrado. Pulsa primero 'Cargar enlaces'.")

        entity = await self._resolve_channel_entity()
        assert self.client is not None

        pending_reqs = await self.fetch_invite_importers(key, limit=200, requested=True)
        allowed_set = {int(x) for x in user_ids} if user_ids else None
        queued_ids = {int(q["user_id"]) for q in self.pending_queue}

        approved_count = 0
        queued_count = 0

        for req in reversed(pending_reqs):
            uid = int(req["user_id"])
            if allowed_set is not None and uid not in allowed_set:
                continue

            try:
                input_user = await self.client.get_input_entity(uid)
                await self.client(
                    functions.messages.HideChatJoinRequestRequest(
                        peer=entity,
                        user_id=input_user,
                        approved=True,
                    )
                )
                approved_count += 1
            except Exception as exc:
                self._log("WARNING", f"No se pudo aprobar solicitud de {req['full_name']} (id:{uid}): {exc}")
                continue

            if send_welcome and uid not in self.sent_user_ids and uid not in queued_ids:
                self.pending_queue.append({
                    "user_id": uid,
                    "full_name": req["full_name"],
                    "first_name": req["first_name"],
                    "username": req.get("username"),
                    "link_url": key,
                    "link_label": req["link_label"],
                    "joined_at": req.get("joined_at") or _now_iso(),
                })
                queued_ids.add(uid)
                queued_count += 1

        self._log(
            "INFO",
            f"[{link_cfg.get('label', 'Enlace')}] Aprobadas {approved_count} solicitudes; {queued_count} encoladas para bienvenida.",
        )
        return {"approved": approved_count, "queued": queued_count}

    async def _handle_incoming_dm(self, event) -> None:
        if not event.is_private or event.out:
            return
        sender_id = int(event.sender_id or 0)
        if not sender_id:
            return

        reply_snippet = (event.raw_text or "[Archivo / Sticker]").strip()[:140]
        changed = False
        for rec in self.recipients:
            if int(rec.get("user_id", 0)) == sender_id and rec.get("status") in ("sent", "replied"):
                was_already_replied = rec.get("status") == "replied"
                rec["status"] = "replied"
                rec["replied_at"] = _now_iso()
                rec["reply_preview"] = reply_snippet
                changed = True
                if not was_already_replied:
                    self._log(
                        "INFO",
                        f"¡Respondió! {rec['full_name']} ({'@' + rec['username'] if rec.get('username') else sender_id}) [{rec['link_label']}]: \"{reply_snippet}\"",
                    )
                break

        if changed:
            self._save_state()

    def _upsert_recipient(self, record: dict[str, Any]) -> None:
        uid = int(record["user_id"])
        self.recipients = [r for r in self.recipients if int(r.get("user_id", 0)) != uid]
        self.recipients.insert(0, record)
        self._save_state()

    async def _poll_channel_if_due(self) -> None:
        now = asyncio.get_running_loop().time()
        if now - self._last_poll_ts < 15.0:
            return
        self._last_poll_ts = now
        if not self.enabled or not self.channel.strip():
            return
        if not any(l.get("enabled") for l in self.links.values()):
            return
        try:
            await self.sync_recent_admin_joins(silent=True)
            self.last_error = None
        except Exception as exc:
            self.last_error = f"No se pudo leer ingresos del canal: {exc}"
            self._log("ERROR", self.last_error)

    async def _queue_loop(self) -> None:
        while True:
            try:
                await self._poll_channel_if_due()

                if not self.enabled or not self.pending_queue:
                    self.sending_now = False
                    self.current_target = None
                    self.next_send_at = None
                    self.sent_in_round = 0
                    await asyncio.sleep(2)
                    continue

                if self.sent_in_round >= self.batch_limit:
                    self._log("INFO", f"Tope de {self.batch_limit} DMs alcanzado. Pausa de enfriamiento de 10 min...")
                    self.sent_in_round = 0
                    self.next_send_at = datetime.fromtimestamp(
                        datetime.now(timezone.utc).timestamp() + 600,
                        tz=timezone.utc,
                    ).isoformat()
                    await asyncio.sleep(600)
                    continue

                entry = self.pending_queue.popleft()
                uid = int(entry["user_id"])
                if uid in self.sent_user_ids:
                    continue

                self.sending_now = True
                self.current_target = entry["full_name"]
                self.next_send_at = None

                if self.ensure_connected_cb:
                    await self.ensure_connected_cb()
                assert self.client is not None

                msg_text = self._build_message(
                    entry["first_name"],
                    entry.get("username"),
                    entry["link_label"],
                )

                try:
                    await self.client.send_message(uid, msg_text)
                    self.sent_user_ids.add(uid)
                    self.sent_in_round += 1
                    self.last_error = None
                    self._upsert_recipient({
                        "user_id": uid,
                        "full_name": entry["full_name"],
                        "username": entry.get("username"),
                        "link_label": entry["link_label"],
                        "link_url": entry["link_url"],
                        "status": "sent",
                        "sent_at": _now_iso(),
                        "replied_at": None,
                        "reply_preview": None,
                        "error_msg": None,
                    })
                    self._log(
                        "INFO",
                        f"Bienvenida enviada a {entry['full_name']} ({'@' + entry['username'] if entry.get('username') else f'id:{uid}'}) [{entry['link_label']}]",
                    )
                except (UserPrivacyRestrictedError, UserIsBlockedError):
                    self.sent_user_ids.add(uid)
                    self._upsert_recipient({
                        "user_id": uid,
                        "full_name": entry["full_name"],
                        "username": entry.get("username"),
                        "link_label": entry["link_label"],
                        "link_url": entry["link_url"],
                        "status": "error",
                        "sent_at": _now_iso(),
                        "replied_at": None,
                        "reply_preview": None,
                        "error_msg": "Privacidad restringida / bloqueado",
                    })
                    self._log("WARNING", f"No se pudo escribir a {entry['full_name']} [{entry['link_label']}]: privacidad restringida.")
                except FloodWaitError as exc:
                    wait_s = min(int(exc.seconds) + 5, 600)
                    self.pending_queue.appendleft(entry)
                    self._log("ERROR", f"FloodWait en DMs: esperando {wait_s}s...")
                    await asyncio.sleep(wait_s)
                    continue
                except PeerFloodError:
                    self.enabled = False
                    self.last_error = "Telegram reportó PeerFlood en DMs. Auto-bienvenida pausada por seguridad."
                    self._save_state()
                    self._log("ERROR", self.last_error)
                    continue
                except Exception as exc:
                    self._upsert_recipient({
                        "user_id": uid,
                        "full_name": entry["full_name"],
                        "username": entry.get("username"),
                        "link_label": entry["link_label"],
                        "link_url": entry["link_url"],
                        "status": "error",
                        "sent_at": _now_iso(),
                        "replied_at": None,
                        "reply_preview": None,
                        "error_msg": str(exc)[:100],
                    })
                    self._log("ERROR", f"Error enviando bienvenida a {entry['full_name']}: {exc}")

                delay_s = random.randint(self.min_interval, self.max_interval)
                self.next_send_at = datetime.fromtimestamp(
                    datetime.now(timezone.utc).timestamp() + delay_s,
                    tz=timezone.utc,
                ).isoformat()
                await asyncio.sleep(delay_s)

            except Exception as loop_exc:
                self.last_error = str(loop_exc)
                self._log("ERROR", f"Error en cola de bienvenidas: {loop_exc}")
                await asyncio.sleep(5)


welcome_manager = WelcomeLinkManager()