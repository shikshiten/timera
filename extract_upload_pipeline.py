"""On-demand Telegram content extractor + multi-host uploader (no bot server needed).

Flow (runs on GitHub Actions / Kaggle / any temporary machine):
  1. Read post links or range specs (e.g. t.me/c/1234567890/100-110).
  2. Fetch each post/album with the fetcher user session (same account can read
     restricted channels it is a member of + owns Sanumo Base backup channel).
  3. Download to a temporary folder on the runner (never to your PC), then upload:
       - Video     -> Telegram backup (Sanumo Base) + Byse.sx + Vidara + Abyss
       - Non-video -> Telegram backup (Sanumo Base) + Internet Archive + Pone.rs
  4. Delete temp files immediately after upload.
  5. Save progress (per-post, per-destination URLs) BOTH:
       - encrypted state file in the repo (so GitHub keeps it safely)
       - a state JSON document in Telegram Saved Messages (survives ephemeral runners)
     On rerun only missing/failed destinations are uploaded; successful ones are skipped.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import mimetypes
import os
import re
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient, errors, utils
from telethon.sessions import StringSession
from telethon.tl import types
from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo, PeerChannel

from abyss_client import AbyssClient
from archive_catbox_client import ArchiveOrgClient
from byse_client import ByseClient
from pone_client import PoneClient, PONE_SAFE_MAX_BYTES
from sanumo_base_client import DEFAULT_BACKUP_CHANNEL_ID, SanumoBaseClient
from vidara_client import VidaraClient

ROOT = Path(__file__).resolve().parent
logger = logging.getLogger("extract_upload_pipeline")

STATE_VERSION = 1
STATE_MARKER = "KETTER_STATE_V1"
DEFAULT_STATE_FILE = "state/extract_state.enc.json"
DEFAULT_ARCHIVE_VIDEO_BUCKET = "stutosed-english-lectures"
DEFAULT_ARCHIVE_PDF_BUCKET = "stutosed-course-pdfs"


def human_size(n: int) -> str:
    n = float(n or 0)
    if n < 1024:
        return f"{int(n)} B"
    for unit in ("KB", "MB", "GB", "TB"):
        n /= 1024.0
        if n < 1024:
            return f"{n:.1f} {unit}"
    return f"{n:.1f} PB"


def sanitize_filename(raw_name: str, fallback: str = "file") -> str:
    name = (raw_name or "").replace("\\", "/").split("/")[-1].strip()
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name).strip(" .")
    if not name:
        name = fallback
    if len(name) > 180:
        stem, dot, ext = name.rpartition(".")
        if dot and len(ext) <= 12:
            name = stem[: 180 - len(ext) - 1] + "." + ext
        else:
            name = name[:180]
    return name or fallback

LINK_RE = re.compile(
    r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/([^\s<>\"']+)",
    re.IGNORECASE,
)
_CHAT_RANGE_RE = re.compile(r"^(.+?):([0-9][0-9,\-]*)$")
_USERNAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{3,31}$")
_TRAILING_PUNCT = ".,;:!?)]}>\"'"
_RESERVED_USERNAMES = {
    "c", "s", "joinchat", "addstickers", "addlist", "addemoji", "addtheme",
    "proxy", "socks", "share", "iv", "b", "web", "contact", "invoice",
}


class ConfigError(Exception):
    """Configuration / auth problem (exit code 2)."""


class SpecError(Exception):
    """Invalid link/range in --specs."""


@dataclass(frozen=True)
class PostTarget:
    chat: str | int  # username (str) or marked/raw numeric channel id (int)
    msg_id: int
    raw: str


# --------------------------------------------------------------------------- #
# Spec parsing
# --------------------------------------------------------------------------- #

def _expand_ids(expr: str, max_range: int = 5000) -> list[int]:
    ids: list[int] = []
    for part in expr.split(","):
        part = part.strip()
        if not part:
            continue
        m = re.fullmatch(r"(\d+)(?:\s*-\s*(\d+))?", part)
        if not m:
            raise SpecError(f"Invalid message id/range: {part!r}")
        start = int(m.group(1))
        end = int(m.group(2)) if m.group(2) else start
        if start <= 0 or end <= 0:
            raise SpecError(f"Message ids positive hone chahiye: {part!r}")
        if end < start:
            raise SpecError(f"Range ulta hai ({start}-{end}); start <= end likho.")
        if end - start + 1 > max_range:
            raise SpecError(f"Range {start}-{end} bahut badi hai (max {max_range} posts per range).")
        ids.extend(range(start, end + 1))
    return ids


def _parse_chat_part(chat_part: str) -> str | int:
    chat_part = chat_part.strip()
    if chat_part.startswith("@"):
        uname = chat_part[1:]
        if not _USERNAME_RE.match(uname) or uname.lower() in _RESERVED_USERNAMES:
            raise SpecError(f"Invalid channel username: {chat_part!r}")
        return uname
    if re.fullmatch(r"-100\d+", chat_part):
        return int(chat_part)
    if re.fullmatch(r"\d+", chat_part):
        return int(chat_part)
    if _USERNAME_RE.match(chat_part) and chat_part.lower() not in _RESERVED_USERNAMES:
        return chat_part
    raise SpecError(f"Invalid chat reference: {chat_part!r}")


def _targets_from_url(token: str, max_range: int) -> list[PostTarget]:
    raw = token.strip()
    m = LINK_RE.search(raw)
    if not m:
        raise SpecError(f"Invalid Telegram link: {raw!r}")
    body = m.group(1).split("?", 1)[0].split("#", 1)[0].strip("/")
    parts = [p for p in body.split("/") if p]
    if len(parts) < 2:
        raise SpecError(f"Post link adhoora hai: {raw!r}")

    first = parts[0].lower()
    if first == "c":
        if len(parts) < 3 or not parts[1].isdigit():
            raise SpecError(f"Invalid private post link: {raw!r}")
        chat: str | int = int(parts[1])  # raw channel id -> PeerChannel
    elif first == "s":
        if len(parts) < 3:
            raise SpecError(f"Invalid web preview link: {raw!r}")
        chat = _parse_chat_part(parts[1])
        parts = parts[1:]
    else:
        chat = _parse_chat_part(parts[0])
        if first in _RESERVED_USERNAMES:
            raise SpecError(f"Ye post link nahi hai: {raw!r}")

    id_expr = parts[-1]
    if not re.fullmatch(r"\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*", id_expr):
        raise SpecError(f"Message id/range invalid: {raw!r}")
    return [
        PostTarget(chat=chat, msg_id=msg_id, raw=f"{raw}#{msg_id}" if "-" in id_expr else raw)
        for msg_id in _expand_ids(id_expr, max_range)
    ]


def _targets_from_chat_range(token: str, max_range: int) -> list[PostTarget]:
    m = _CHAT_RANGE_RE.match(token)
    if not m:
        raise SpecError(f"Invalid range spec: {token!r}")
    chat = _parse_chat_part(m.group(1))
    ids = _expand_ids(m.group(2), max_range)
    return [PostTarget(chat=chat, msg_id=i, raw=token) for i in ids]


def parse_specs(text: str, *, max_range: int = 5000, max_targets: int = 10000) -> list[PostTarget]:
    """Parse links and ranges separated by whitespace/newlines/semicolons.

    Supported examples:
      https://t.me/channel/123
      https://t.me/c/1234567890/55
      https://t.me/c/1234567890/100-110
      https://t.me/channel/10,12,15-17
      @channel:100-110
      channel:100-110
      -1002621281153:100-110
    """
    if not text:
        return []
    cleaned_lines: list[str] = []
    for line in str(text).replace("\r", "\n").split("\n"):
        line = line.split("#", 1)[0] if not re.search(r"t\.me/.+#", line) else line
        # '#' comment only when line starts with '#' (avoid stripping URL fragments)
        raw_line = line
        if raw_line.lstrip().startswith("#"):
            continue
        cleaned_lines.append(raw_line)
    normalized = "\n".join(cleaned_lines)
    normalized = normalized.replace(";", "\n")
    # Allow links/ranges separated only by commas: ", https://..." / ", @channel:"
    normalized = re.sub(r",\s*(?=(?:https?://|t\.me/|telegram\.me/|@))", "\n", normalized, flags=re.I)

    result: list[PostTarget] = []
    seen: set[tuple[str, int, int]] = set()
    for token in re.split(r"[\s]+", normalized.strip()):
        token = token.strip().strip(_TRAILING_PUNCT)
        if not token:
            continue
        lower = token.lower()
        if any(x in lower for x in ("t.me/", "telegram.me/", "telegram.dog/")):
            targets = _targets_from_url(token, max_range)
        elif ":" in token and not token.startswith("http"):
            targets = _targets_from_chat_range(token, max_range)
        elif re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}/\d+(?:-\d+)?(?:(?:,\d+)+)?", token):
            # Bare channel/123 or channel/100-110 shorthand
            targets = _targets_from_url("https://t.me/" + token, max_range)
        else:
            raise SpecError(f"Samajh nahi aaya spec token: {token!r}")
        for t in targets:
            key = (str(t.chat).lower(), int(t.chat) if isinstance(t.chat, int) else 0, t.msg_id)
            if key in seen:
                continue
            seen.add(key)
            result.append(t)
            if len(result) > max_targets:
                raise SpecError(f"Total targets {max_targets} se zyada ho rahe hain; batch chhota karo.")
    return result


# --------------------------------------------------------------------------- #
# State helpers
# --------------------------------------------------------------------------- #

def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def empty_state() -> dict[str, Any]:
    return {
        "version": STATE_VERSION,
        "updated_at": now_iso(),
        "targets": {},
        "message_index": {},
    }


def _upload_done(entry: Any) -> bool:
    return bool(isinstance(entry, dict) and (entry.get("ok") or entry.get("skipped")))


def file_is_complete(file_rec: dict[str, Any], required: Optional[list[str]] = None) -> bool:
    req = required if required is not None else list(file_rec.get("required") or [])
    uploads = file_rec.get("uploads") or {}
    return bool(req) and all(_upload_done(uploads.get(d)) for d in req)


def target_is_complete(record: dict[str, Any]) -> bool:
    files = record.get("files") or {}
    if not files:
        return record.get("status") == "skipped_no_media"
    return all(file_is_complete(fr) for fr in files.values())


def _merge_file_records(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    # prefer metadata from whichever was updated later, but keep all successful uploads
    base, other = (b, a) if (b.get("updated_at") or "") >= (a.get("updated_at") or "") else (a, b)
    merged = dict(base)
    for k in ("filename", "source_filename", "size", "is_video", "mime_type", "required", "msg_id",
              "video_duration", "video_width", "video_height", "topic_id", "topic_title", "seq"):
        if not merged.get(k) and other.get(k):
            merged[k] = other[k]
    uploads_a = a.get("uploads") or {}
    uploads_b = b.get("uploads") or {}
    uploads: dict[str, Any] = {}
    for dest in set(uploads_a) | set(uploads_b):
        ea, eb = uploads_a.get(dest), uploads_b.get(dest)
        if ea is None:
            uploads[dest] = eb
        elif eb is None:
            uploads[dest] = ea
        elif _upload_done(ea) and not _upload_done(eb):
            uploads[dest] = ea
        elif _upload_done(eb) and not _upload_done(ea):
            uploads[dest] = eb
        else:
            uploads[dest] = ea if (ea.get("updated_at") or "") >= (eb.get("updated_at") or "") else eb
    merged["uploads"] = uploads
    if not merged.get("required") and other.get("required"):
        merged["required"] = list(other["required"])
    merged["updated_at"] = max(a.get("updated_at") or "", b.get("updated_at") or "") or now_iso()
    return merged


def _merge_target_records(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    base, other = (b, a) if (b.get("updated_at") or "") >= (a.get("updated_at") or "") else (a, b)
    merged = dict(base)
    for k in ("source", "chat_title", "batch", "created_at", "msg_ids", "source_channel_id", "tg_topic_id", "tg_topic_pinned"):
        if not merged.get(k) and other.get(k):
            merged[k] = other[k]
    files_a = a.get("files") or {}
    files_b = b.get("files") or {}
    files: dict[str, Any] = {}
    for mid in set(files_a) | set(files_b):
        fa, fb = files_a.get(mid), files_b.get(mid)
        if fa is None:
            files[mid] = fb
        elif fb is None:
            files[mid] = fa
        else:
            files[mid] = _merge_file_records(fa, fb)
    merged["files"] = files
    merged["updated_at"] = max(a.get("updated_at") or "", b.get("updated_at") or "") or now_iso()
    if files:
        merged["status"] = "done" if all(file_is_complete(fr) for fr in files.values()) else "partial"
    else:
        merged["status"] = base.get("status") or other.get("status") or "failed"
    return merged


def merge_states(state_a: dict[str, Any], state_b: dict[str, Any]) -> dict[str, Any]:
    """Union two state snapshots without losing successful upload URLs."""
    if not state_a:
        return json.loads(json.dumps(state_b or empty_state()))
    if not state_b:
        return json.loads(json.dumps(state_a or empty_state()))
    result = empty_state()
    targets_a = state_a.get("targets") or {}
    targets_b = state_b.get("targets") or {}
    for key in set(targets_a) | set(targets_b):
        ra, rb = targets_a.get(key), targets_b.get(key)
        if ra is None:
            result["targets"][key] = rb
        elif rb is None:
            result["targets"][key] = ra
        else:
            result["targets"][key] = _merge_target_records(ra, rb)
    idx: dict[str, str] = {}
    # Prefer index entries pointing at the newer target record.
    for source in (state_a, state_b):
        for mk, tkey in (source.get("message_index") or {}).items():
            if mk not in idx:
                idx[mk] = tkey
            else:
                old_t = result["targets"].get(idx[mk]) or {}
                new_t = result["targets"].get(tkey) or {}
                if (new_t.get("updated_at") or "") > (old_t.get("updated_at") or ""):
                    idx[mk] = tkey
    result["message_index"] = idx
    result["updated_at"] = max(state_a.get("updated_at") or "", state_b.get("updated_at") or "") or now_iso()
    return result


def encrypt_state_bytes(data: bytes, key: str) -> bytes:
    from cryptography.fernet import Fernet

    token = Fernet(key.encode("utf-8")).encrypt(data)
    wrapper = {"version": 1, "enc": "fernet", "data": token.decode("ascii")}
    return json.dumps(wrapper, separators=(",", ":")).encode("utf-8")


def decrypt_state_bytes(raw: bytes, key: str) -> bytes:
    from cryptography.fernet import Fernet

    wrapper = json.loads(raw.decode("utf-8"))
    if not isinstance(wrapper, dict) or wrapper.get("enc") != "fernet":
        raise ConfigError("State file encrypted format nahi hai; STATE_ENCRYPTION_KEY / --state-plain check karo.")
    try:
        return Fernet(key.encode("utf-8")).decrypt(str(wrapper["data"]).encode("ascii"))
    except Exception as exc:
        raise ConfigError(f"State decrypt fail hua (STATE_ENCRYPTION_KEY galat?): {exc}") from exc


def load_state_file(path: Path, key: str, state_plain: bool = False) -> dict[str, Any]:
    if not path.exists():
        return empty_state()
    raw = path.read_bytes()
    if state_plain:
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise ConfigError(f"Plain state file parse fail: {path}: {exc}") from exc
    if not key:
        raise ConfigError(
            "State file encrypted hai par STATE_ENCRYPTION_KEY missing hai. "
            "Secret set karo ya naya repo state ke liye --state-plain use karo (public repo me plain mat rakho)."
        )
    try:
        return json.loads(decrypt_state_bytes(raw, key).decode("utf-8"))
    except ConfigError:
        raise
    except Exception as exc:
        raise ConfigError(f"State file invalid hai: {path}: {exc}") from exc


def save_state_file(
    path: Path, state: dict[str, Any], key: str, state_plain: bool = False
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    state["updated_at"] = now_iso()
    plain = json.dumps(state, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    out = plain if state_plain else encrypt_state_bytes(plain, key)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(out)
    os.replace(tmp, path)


# --------------------------------------------------------------------------- #
# State manager (local/GitHub encrypted file + Telegram Saved Messages backup)
# --------------------------------------------------------------------------- #

class StateManager:
    def __init__(
        self,
        client: TelegramClient,
        path: Path,
        key: str,
        state_plain: bool = False,
        sync_telegram: bool = True,
        logger_obj: Optional[logging.Logger] = None,
        tg_marker: str = STATE_MARKER,
        tg_filename: str = "ketter_state.json",
    ) -> None:
        self.client = client
        self.path = path
        self.key = key
        self.state_plain = state_plain
        self.sync_telegram = sync_telegram
        self.log = logger_obj or logger
        self.tg_marker = tg_marker
        self.tg_filename = tg_filename
        self.state: dict[str, Any] = empty_state()
        self._dirty_tg = False
        self._tg_lock = asyncio.Lock()
        self._sync_task: Optional[asyncio.Task[Any]] = None
        self._tg_msg_id: Optional[int] = None

    async def load(self) -> dict[str, Any]:
        file_state = load_state_file(self.path, self.key, self.state_plain)
        tg_state: dict[str, Any] = {}
        if self.sync_telegram:
            try:
                tg_state, msg_id = await self._load_telegram_state()
                self._tg_msg_id = msg_id
            except Exception as exc:
                self.log.warning("Telegram state load skip: %s", exc)
        self.state = merge_states(file_state, tg_state)
        return self.state

    async def _load_telegram_state(self) -> tuple[dict[str, Any], Optional[int]]:
        msgs = await self.client.get_messages("me", limit=15)
        if not isinstance(msgs, list):
            msgs = [msgs] if msgs else []
        for m in msgs:  # newest first
            doc = getattr(m, "document", None)
            if doc is None:
                continue
            caption = (m.message or "").strip()
            fname = ""
            for attr in getattr(doc, "attributes", []) or []:
                if isinstance(attr, DocumentAttributeFilename):
                    fname = attr.file_name or ""
                    break
            if self.tg_marker not in caption and fname != self.tg_filename:
                continue
            tmpdir = Path(tempfile.mkdtemp(prefix="ketter_state_load_"))
            try:
                dest = tmpdir / "ketter_state.json"
                await self.client.download_media(m, file=str(dest))
                if not dest.exists():
                    continue
                data = json.loads(dest.read_text(encoding="utf-8"))
                self.log.info("Telegram state loaded (msg_id=%s, targets=%d)", m.id, len(data.get("targets") or {}))
                return data, int(m.id)
            finally:
                shutil.rmtree(tmpdir, ignore_errors=True)
        return {}, None

    async def _upload_telegram_state(self, payload: bytes) -> None:
        tmpdir = Path(tempfile.mkdtemp(prefix="ketter_state_save_"))
        try:
            p = tmpdir / self.tg_filename
            p.write_bytes(payload)
            msg = await self.client.send_file(
                "me",
                str(p),
                caption=self.tg_marker,
                force_document=True,
                attributes=[DocumentAttributeFilename(self.tg_filename)],
            )
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)
        old_id = self._tg_msg_id
        self._tg_msg_id = int(msg.id)
        if old_id and old_id != self._tg_msg_id:
            try:
                await self.client.delete_messages("me", [old_id])
            except Exception as exc:
                self.log.debug("Old state message delete skip: %s", exc)

    async def _sync_loop(self) -> None:
        async with self._tg_lock:
            while self._dirty_tg:
                self._dirty_tg = False
                payload = json.dumps(self.state, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                try:
                    await self._upload_telegram_state(payload)
                except Exception as exc:
                    self.log.warning("Telegram state sync fail: %s", exc)

    def _schedule_tg_sync(self) -> None:
        if not self.sync_telegram:
            return
        self._dirty_tg = True
        if self._sync_task is None or self._sync_task.done():
            self._sync_task = asyncio.get_running_loop().create_task(self._sync_loop())

    async def flush(self) -> None:
        while True:
            if self._dirty_tg and (self._sync_task is None or self._sync_task.done()):
                self._sync_task = asyncio.get_running_loop().create_task(self._sync_loop())
            task = self._sync_task
            if task is not None and not task.done():
                await task
            if not self._dirty_tg:
                return

    def mark_dirty(self, sync_telegram: bool = True) -> None:
        self.state["updated_at"] = now_iso()
        save_state_file(self.path, self.state, self.key, self.state_plain)
        if sync_telegram:
            self._schedule_tg_sync()


# --------------------------------------------------------------------------- #
# Pipeline helpers
# --------------------------------------------------------------------------- #

def slugify_folder(name: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", (name or "").strip()).strip("._-")
    return slug[:60] or "extracts"


def make_caption(*, batch_name: str, chat_title: str, title: str, filename: str, size: int, is_video: bool) -> str:
    badge = "🎥 Video" if is_video else "📄 File"
    t = re.sub(r"[`*\r\n]+", " ", title or "").strip()[:80] or Path(filename).stem[:80]
    chat = re.sub(r"[`*\r\n]+", " ", chat_title or "").strip()[:60] or "Telegram"
    fname = re.sub(r"[`\r\n]+", "", filename)[:80]
    bname = re.sub(r"[`*\r\n]+", " ", batch_name or "").strip()[:50] or "extracts"
    lines = [
        f"{badge} | **{bname}**",
        f"**Source:** {chat}",
        f"**Title:** {t}",
        f"**File:** `{fname}` ({human_size(size)})",
    ]
    return "\n".join(lines)[:720]


def classify_message_media(msg: Any) -> Optional[dict[str, Any]]:
    """Return media metadata for a Telethon message, or None if no downloadable media."""
    doc = getattr(msg, "document", None)
    photo = getattr(msg, "photo", None)
    if doc is not None:
        attrs = list(getattr(doc, "attributes", []) or [])
        filename = ""
        video_attr = None
        for attr in attrs:
            if isinstance(attr, DocumentAttributeFilename) and getattr(attr, "file_name", None) and not filename:
                filename = attr.file_name
            if isinstance(attr, DocumentAttributeVideo):
                video_attr = attr
        mime = (getattr(doc, "mime_type", None) or "").strip() or "application/octet-stream"
        is_video = video_attr is not None or mime.lower().startswith("video/")
        size = int(getattr(doc, "size", 0) or 0)
        if not size:
            try:
                size = int(getattr(getattr(msg, "file", None), "size", 0) or 0)
            except Exception:
                size = 0
        if not filename:
            ext = mimetypes.guess_extension(mime) or ""
            filename = f"file_{getattr(msg, 'id', 0)}{ext}"
        result = {
            "filename": sanitize_filename(filename, f"file_{getattr(msg, 'id', 0)}"),
            "size": size,
            "is_video": bool(is_video),
            "mime_type": mime,
            "is_photo": False,
        }
        if video_attr is not None:
            result["video_duration"] = float(getattr(video_attr, "duration", 0) or 0)
            result["video_width"] = int(getattr(video_attr, "w", 0) or 0)
            result["video_height"] = int(getattr(video_attr, "h", 0) or 0)
        return result
    if photo is not None:
        size = 0
        try:
            size = int(getattr(getattr(msg, "file", None), "size", 0) or 0)
        except Exception:
            pass
        return {
            "filename": f"photo_{getattr(msg, 'id', 0)}.jpg",
            "size": size,
            "is_video": False,
            "mime_type": "image/jpeg",
            "is_photo": True,
        }
    return None


def compute_required_destinations(is_video: bool, enabled: dict[str, bool]) -> list[str]:
    names = ("telegram", "byse", "vidara", "abyss") if is_video else ("telegram", "archive", "pone")
    return [d for d in names if enabled.get(d, False)]


def merge_required_destinations(
    existing: Optional[list[str]], required: list[str], force: bool = False
) -> list[str]:
    """Expand stored requirements when more destinations are enabled on a later run."""
    # Older states used Catbox for non-video files. Migrate that requirement to
    # Pone.rs, which works from GitHub Actions (Catbox returns HTTP 412 there).
    def normalize(dests: list[str]) -> list[str]:
        return ["pone" if d == "catbox" else d for d in dests]

    if force or not existing:
        return list(dict.fromkeys(normalize(required)))
    return list(dict.fromkeys([*normalize(existing), *normalize(required)]))


def target_is_complete_for_enabled(record: dict[str, Any], enabled: dict[str, bool]) -> bool:
    files = record.get("files") or {}
    if not files:
        return record.get("status") == "skipped_no_media"
    for fr in files.values():
        current_req = compute_required_destinations(bool(fr.get("is_video")), enabled)
        req = merge_required_destinations(fr.get("required"), current_req, force=False)
        if not file_is_complete({**fr, "required": req}):
            return False
    return True


def archive_mediatype_for(mime: str) -> str:
    mime = (mime or "").lower()
    if mime.startswith("image/"):
        return "image"
    if mime.startswith("audio/"):
        return "audio"
    if mime.startswith("video/"):
        return "movies"
    return "texts"


# --------------------------------------------------------------------------- #
# Pipeline
# --------------------------------------------------------------------------- #

class ExtractUploadPipeline:
    def __init__(
        self,
        client: TelegramClient,
        *,
        batch_name: str,
        state: StateManager,
        enabled: dict[str, bool],
        tg_backup: Optional[SanumoBaseClient],
        byse: Optional[ByseClient],
        vidara: Optional[VidaraClient],
        abyss: Optional[AbyssClient],
        archive: Optional[ArchiveOrgClient],
        pone: Optional[PoneClient],
        http_session: aiohttp.ClientSession,
        tmp_root: Path,
        force: bool = False,
        dry_run: bool = False,
        time_budget_minutes: float = 300.0,
    ) -> None:
        self.client = client
        self.batch_name = batch_name.strip() or "extracts"
        self.folder_slug = slugify_folder(self.batch_name)
        self.state = state
        self.enabled = enabled
        self.tg_backup = tg_backup
        self.byse = byse
        self.vidara = vidara
        self.abyss = abyss
        self.archive = archive
        self.pone = pone
        self.http = http_session
        self.tmp_root = tmp_root
        self.force = force
        self.dry_run = dry_run
        self.deadline = time.monotonic() + max(1.0, float(time_budget_minutes)) * 60.0
        self._chat_cache: dict[str, Any] = {}
        self._dialogs_loaded = False
        self._dialog_entities: dict[Any, Any] = {}
        self.report_rows: list[dict[str, Any]] = []
        self.failed = 0
        self.completed = 0
        self.skipped = 0
        self.paused = False

    # ----------------------------- TG helpers ----------------------------- #

    async def _with_flood(self, fn: Callable[[], Any], attempts: int = 4) -> Any:
        for attempt in range(attempts):
            try:
                return await fn()
            except errors.FloodWaitError as ex:
                if ex.seconds > 600 or attempt == attempts - 1:
                    raise
                logger.warning("FloodWait %ss; retrying...", ex.seconds)
                await asyncio.sleep(ex.seconds + 1)

    async def _load_dialog_cache(self) -> None:
        if self._dialogs_loaded:
            return
        count = 0
        async for dialog in self.client.iter_dialogs(limit=None):
            ent = dialog.entity
            if isinstance(ent, types.Channel):
                self._dialog_entities[utils.get_peer_id(ent)] = ent
                self._dialog_entities[getattr(ent, "id", None)] = ent
                if getattr(ent, "username", None):
                    self._dialog_entities[str(ent.username).lower()] = ent
                count += 1
        self._dialogs_loaded = True
        logger.info("Dialog cache loaded: %d channels", count)

    async def resolve_chat(self, chat: str | int) -> Any:
        cache_key = f"u:{str(chat).lower()}" if isinstance(chat, str) else f"i:{chat}"
        if cache_key in self._chat_cache:
            return self._chat_cache[cache_key]
        entity = None
        try:
            if isinstance(chat, int):
                if chat < 0:
                    entity = await self._with_flood(lambda: self.client.get_entity(chat))
                else:
                    entity = await self._with_flood(lambda: self.client.get_entity(PeerChannel(chat)))
            else:
                entity = await self._with_flood(lambda: self.client.get_entity(chat.lstrip("@")))
        except Exception as exc:
            logger.debug("Direct resolve failed for %r: %s", chat, exc)

        if entity is None:
            await self._load_dialog_cache()
            if isinstance(chat, int):
                entity = self._dialog_entities.get(chat)
                if entity is None and chat > 0:
                    entity = self._dialog_entities.get(-1000000000000 - chat)
                if entity is None and chat > 0:
                    entity = self._dialog_entities.get(-1000000000000 + chat)  # defensive, unlikely
            else:
                entity = self._dialog_entities.get(str(chat).lstrip("@").lower())
        if entity is None:
            raise ValueError(f"Channel/chat resolve nahi hua: {chat!r} (account member hai?)")
        self._chat_cache[cache_key] = entity
        return entity

    async def _fetch_message(self, entity: Any, msg_id: int) -> Any:
        return await self._with_flood(lambda: self.client.get_messages(entity, ids=msg_id))

    async def _album_messages(self, entity: Any, msg: Any) -> list[Any]:
        grouped = getattr(msg, "grouped_id", None)
        if not grouped:
            return [msg]
        around = await self._with_flood(
            lambda: self.client.get_messages(entity, min_id=max(0, msg.id - 12), max_id=msg.id + 13)
        )
        if not isinstance(around, list):
            return [msg]
        items = [m for m in around if getattr(m, "grouped_id", None) == grouped]
        if msg.id not in {m.id for m in items}:
            items.append(msg)
        items.sort(key=lambda m: m.id)
        return items or [msg]

    # ---------------------------- upload tasks --------------------------- #

    async def _upload_one(self, dest: str, path: Path, file_rec: dict[str, Any], caption: str) -> dict[str, Any]:
        info = file_rec
        try:
            if dest == "telegram":
                assert self.tg_backup is not None
                ok, backup_url, err = await self.tg_backup.upload_file(
                    path,
                    caption=caption,
                    is_video=bool(info["is_video"]),
                    mime_type=info.get("mime_type") or "",
                    video_duration=float(file_rec.get("video_duration") or 0),
                    video_width=int(file_rec.get("video_width") or 0),
                    video_height=int(file_rec.get("video_height") or 0),
                )
                if ok and backup_url:
                    return {"ok": True, "url": backup_url, "backup_url": backup_url}
                return {"ok": False, "error": err or "Sanumo Base upload failed"}

            if dest == "byse":
                assert self.byse is not None
                ok, url, err = await self.byse.upload_file(path, folder_name=self.folder_slug)
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Byse upload failed"}

            if dest == "vidara":
                assert self.vidara is not None
                ok, url, err = await self.vidara.upload_file(path, folder_name=self.folder_slug)
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Vidara upload failed"}

            if dest == "abyss":
                assert self.abyss is not None
                res = await self.abyss.upload_file_streaming(str(path))
                if res.success and (res.iframe_url or res.slug):
                    url = res.iframe_url or f"https://player.abyssplayer.com/{res.slug}"
                    return {
                        "ok": True,
                        "url": url,
                        "iframe_url": url,
                        "slug": res.slug or "",
                    }
                return {"ok": False, "error": res.error or "Abyss upload failed"}

            if dest == "archive":
                assert self.archive is not None
                remote_key = f"{self.folder_slug}/{file_rec['filename']}"
                title = Path(file_rec["filename"]).stem
                ok, url, err = await self.archive.upload_file(
                    path,
                    remote_key,
                    is_video=bool(info["is_video"]),
                    title=title,
                    content_type=info.get("mime_type") or "application/octet-stream",
                    archive_mediatype=archive_mediatype_for(info.get("mime_type") or ""),
                    session=self.http,
                )
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Archive upload failed"}

            if dest == "pone":
                assert self.pone is not None
                if path.stat().st_size > PONE_SAFE_MAX_BYTES:
                    return {
                        "ok": False,
                        "skipped": True,
                        "error": "Pone.rs 1GiB limit se bada file; Pone skip kiya",
                    }
                ok, url, err = await self.pone.upload_file(
                    path,
                    content_type=info.get("mime_type") or "application/octet-stream",
                    session=self.http,
                )
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Pone.rs upload failed"}

            return {"ok": False, "error": f"Unknown destination: {dest}"}
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:250]}"}

    async def _process_file(
        self,
        record: dict[str, Any],
        msg: Any,
        chat_title: str,
        target: PostTarget,
        run_tmp: Path,
    ) -> None:
        info = classify_message_media(msg)
        if info is None:
            return
        file_key = str(msg.id)
        required = compute_required_destinations(bool(info["is_video"]), self.enabled)
        if not required:
            raise ConfigError("Koi upload destination enabled nahi hai.")
        now = now_iso()
        existing = (record.get("files") or {}).get(file_key)
        if existing:
            file_rec = existing
            file_rec["required"] = merge_required_destinations(
                file_rec.get("required"), required, self.force
            )
            file_rec["updated_at"] = now
        else:
            file_rec = {
                "msg_id": int(msg.id),
                "filename": info["filename"],
                "size": int(info["size"] or 0),
                "is_video": bool(info["is_video"]),
                "mime_type": info["mime_type"],
                "required": required,
                "uploads": {},
                "created_at": now,
                "updated_at": now,
            }
            for vk in ("video_duration", "video_width", "video_height"):
                if info.get(vk):
                    file_rec[vk] = info[vk]
            record.setdefault("files", {})[file_key] = file_rec

        # Always refresh metadata (filename/size may have been missing earlier)
        file_rec["filename"] = info["filename"]
        if info["size"]:
            file_rec["size"] = int(info["size"])
        file_rec["is_video"] = bool(info["is_video"])
        file_rec["mime_type"] = info["mime_type"]
        for vk in ("video_duration", "video_width", "video_height"):
            if info.get(vk):
                file_rec[vk] = info[vk]
        uploads = file_rec.setdefault("uploads", {})
        needed = [
            d for d in file_rec["required"]
            if self.force or not _upload_done(uploads.get(d))
        ]
        if not needed:
            logger.info("  post %s file %s already complete; skipping", target.msg_id, file_rec["filename"])
            return
        if self.dry_run:
            logger.info(
                "  [dry-run] %s: %s (%s) -> %s",
                target.msg_id, file_rec["filename"], human_size(file_rec.get("size") or 0), ", ".join(needed),
            )
            return

        msg_dir = run_tmp / f"msg_{msg.id}"
        msg_dir.mkdir(parents=True, exist_ok=True)
        dest_path = msg_dir / file_rec["filename"]
        try:
            logger.info(
                "  downloading msg %s -> %s (%s) [%s]",
                msg.id, file_rec["filename"], human_size(file_rec.get("size") or 0), ", ".join(needed),
            )
            try:
                downloaded = await self._with_flood(
                    lambda: self.client.download_media(msg, file=str(dest_path))
                )
            except Exception as exc:
                file_rec["last_error"] = f"download failed: {exc}"
                file_rec["updated_at"] = now_iso()
                self.state.mark_dirty()
                logger.error("  download FAILED msg %s: %s", msg.id, exc)
                return
            if not downloaded or not Path(downloaded).exists():
                file_rec["last_error"] = "download returned empty"
                file_rec["updated_at"] = now_iso()
                self.state.mark_dirty()
                logger.error("  download FAILED msg %s: empty result", msg.id)
                return
            path = Path(downloaded)
            if not file_rec.get("size"):
                file_rec["size"] = path.stat().st_size
            file_rec.pop("last_error", None)
            file_rec["updated_at"] = now_iso()
            # Persist file metadata before long uploads start
            self.state.mark_dirty()

            first_line = ""
            for line in (getattr(msg, "message", None) or "").splitlines():
                if line.strip():
                    first_line = line.strip()
                    break
            caption = make_caption(
                batch_name=self.batch_name,
                chat_title=chat_title,
                title=first_line,
                filename=file_rec["filename"],
                size=int(file_rec.get("size") or path.stat().st_size),
                is_video=bool(file_rec["is_video"]),
            )

            async def run_dest(dest: str) -> None:
                logger.info("  uploading [%s] %s ...", dest, file_rec["filename"])
                res = await self._upload_one(dest, path, file_rec, caption)
                res["updated_at"] = now_iso()
                file_rec["uploads"][dest] = res
                file_rec["updated_at"] = res["updated_at"]
                # Save immediately after every destination so a timeout/crash never reuploads it.
                self.state.mark_dirty()
                if res.get("ok"):
                    logger.info("  [%s] OK %s", dest, file_rec["filename"])
                elif res.get("skipped"):
                    logger.warning("  [%s] SKIPPED %s: %s", dest, file_rec["filename"], res.get("error"))
                else:
                    logger.error("  [%s] FAILED %s: %s", dest, file_rec["filename"], res.get("error"))
                    record["last_error"] = f"{dest}: {res.get('error')}"

            await asyncio.gather(*(run_dest(d) for d in needed))
            if all(_upload_done(file_rec["uploads"].get(d)) for d in file_rec["required"]):
                file_rec["updated_at"] = now_iso()
            self.state.mark_dirty()
        finally:
            shutil.rmtree(msg_dir, ignore_errors=True)

    # ------------------------------ targets ------------------------------ #

    async def process_target(self, target: PostTarget, index: int, total: int) -> str:
        t0 = time.monotonic()
        try:
            entity = await self.resolve_chat(target.chat)
        except Exception as exc:
            logger.error("[%d/%d] resolve failed (msg_id=%s): %s", index, total, target.msg_id, exc)
            self.failed += 1
            self.report_rows.append({"status": "failed", "source": target.raw, "error": str(exc)})
            return "failed"

        peer_id = utils.get_peer_id(entity)
        chat_title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(target.chat)
        msg_index = self.state.state.setdefault("message_index", {})
        pre_key = msg_index.get(f"{peer_id}:{target.msg_id}")
        if pre_key and not self.force:
            rec = self.state.state["targets"].get(pre_key)
            if rec and (target_is_complete_for_enabled(rec, self.enabled) or rec.get("status") == "skipped_no_media"):
                logger.info("[%d/%d] already done/skipped (%s) — not reuploading", index, total, rec.get("status"))
                self.skipped += 1
                self.report_rows.append({"status": "skipped", "source": target.raw, "key": pre_key})
                return "skipped"

        try:
            msg = await self._fetch_message(entity, target.msg_id)
        except Exception as exc:
            logger.error("[%d/%d] fetch failed msg %s: %s", index, total, target.msg_id, exc)
            self.failed += 1
            self.report_rows.append({"status": "failed", "source": target.raw, "error": str(exc)})
            return "failed"
        if msg is None or isinstance(msg, types.MessageEmpty):
            logger.warning("[%d/%d] post not found (msg_id=%s)", index, total, target.msg_id)
            self.failed += 1
            self.report_rows.append({"status": "failed", "source": target.raw, "error": "post not found"})
            return "failed"

        msgs = await self._album_messages(entity, msg)
        grouped_id = getattr(msg, "grouped_id", None)
        key = f"{peer_id}:g{grouped_id}" if grouped_id else f"{peer_id}:{msg.id}"
        for m in msgs:
            msg_index[f"{peer_id}:{m.id}"] = key
        msg_ids = [int(m.id) for m in msgs]

        existing_rec = self.state.state["targets"].get(key)
        if existing_rec and not self.force and (target_is_complete_for_enabled(existing_rec, self.enabled) or existing_rec.get("status") == "skipped_no_media"):
            logger.info("[%d/%d] already done — skipping", index, total)
            if not self.dry_run:
                self.state.mark_dirty()
            self.skipped += 1
            self.report_rows.append({"status": "skipped", "source": target.raw, "key": key})
            return "skipped"

        media_infos = [classify_message_media(m) for m in msgs]
        media_msgs = [(m, info) for m, info in zip(msgs, media_infos) if info is not None]
        now = now_iso()
        if not existing_rec:
            record = {
                "key": key,
                "source": target.raw,
                "chat_title": chat_title,
                "batch": self.batch_name,
                "msg_ids": msg_ids,
                "files": {},
                "status": "processing",
                "created_at": now,
                "updated_at": now,
            }
            self.state.state["targets"][key] = record
        else:
            record = existing_rec
            record["source"] = record.get("source") or target.raw
            record["chat_title"] = chat_title
            record["batch"] = self.batch_name
            record["msg_ids"] = sorted(set(record.get("msg_ids") or []) | set(msg_ids))
            record["updated_at"] = now

        if not media_msgs:
            record["status"] = "skipped_no_media"
            record["updated_at"] = now_iso()
            if not self.dry_run:
                self.state.mark_dirty()
            logger.info("[%d/%d] no downloadable media; skipped (%s)", index, total, target.msg_id)
            self.skipped += 1
            self.report_rows.append({"status": "skipped_no_media", "source": target.raw, "key": key})
            return "skipped"

        if self.dry_run:
            for m, info in media_msgs:
                required = compute_required_destinations(bool(info["is_video"]), self.enabled)
                logger.info(
                    "[%d/%d] [dry-run] msg=%s %s %s -> %s",
                    index, total, m.id, info["filename"], human_size(info["size"] or 0), ", ".join(required),
                )
            return "dry"

        run_tmp = Path(tempfile.mkdtemp(prefix=f"post_{msg.id}_", dir=str(self.tmp_root)))
        try:
            for m, _info in media_msgs:
                await self._process_file(record, m, chat_title, target, run_tmp)
            record["updated_at"] = now_iso()
            record["status"] = "done" if target_is_complete(record) else "partial"
            if record["status"] == "done":
                record.pop("last_error", None)
                self.completed += 1
                status = "done"
            else:
                self.failed += 1
                status = "partial"
            self.state.mark_dirty()
            await self.state.flush()
            logger.info(
                "[%d/%d] %s %s (%.1fs)", index, total, status.upper(), record.get("files") and key, time.monotonic() - t0
            )
            self.report_rows.append(
                {
                    "status": status,
                    "source": target.raw,
                    "key": key,
                    "files": [fr.get("filename") for fr in (record.get("files") or {}).values()],
                    "last_error": record.get("last_error"),
                }
            )
            return status
        finally:
            shutil.rmtree(run_tmp, ignore_errors=True)

    async def run(self, targets: list[PostTarget]) -> int:
        total = len(targets)
        logger.info(
            "Run start: %d target(s) | batch=%r | destinations=%s | force=%s | dry_run=%s",
            total, self.batch_name,
            ",".join(k for k, v in self.enabled.items() if v),
            self.force, self.dry_run,
        )
        for i, target in enumerate(targets, 1):
            if time.monotonic() >= self.deadline:
                self.paused = True
                logger.warning("Time budget khatam; %d target(s) baaki. State save ho gaya, dobara run karo.", total - i + 1)
                break
            try:
                await self.process_target(target, i, total)
            except ConfigError:
                raise
            except Exception as exc:
                logger.exception("Target %s crashed: %s", target.raw, exc)
                self.failed += 1
                self.report_rows.append({"status": "failed", "source": target.raw, "error": str(exc)})
        if not self.dry_run:
            await self.state.flush()
        logger.info(
            "Run end: done=%d skipped=%d failed/partial=%d paused=%s",
            self.completed, self.skipped, self.failed, self.paused,
        )
        return 1 if self.failed else 0


# --------------------------------------------------------------------------- #
# CLI / config
# --------------------------------------------------------------------------- #

def _env_required(name: str) -> str:
    val = (os.getenv(name) or "").strip()
    if not val:
        raise ConfigError(f"{name} missing hai (GitHub Secrets / Kaggle Secrets / .env mein set karo).")
    return val


def _parse_bool_env(name: str, default: bool = False) -> bool:
    raw = (os.getenv(name) or "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def build_client(api_id: int, api_hash: str) -> TelegramClient:
    session_string = (os.getenv("TG_STRING_SESSION") or "").strip()
    if session_string:
        logger.info("Telegram auth: TG_STRING_SESSION (StringSession)")
        return TelegramClient(StringSession(session_string), api_id, api_hash, receive_updates=False)
    session_file = (os.getenv("TG_SESSION_FILE") or "tg_uploader.session").strip()
    path = Path(session_file)
    if not path.is_absolute():
        path = ROOT / path
    if path.suffix != ".session":
        path = path.with_suffix(".session")
    if not path.exists():
        raise ConfigError(f"TG_STRING_SESSION khaali hai aur session file nahi mili: {path}")
    logger.info("Telegram auth: session file %s", path.name)
    return TelegramClient(str(path.with_suffix("")), api_id, api_hash, receive_updates=False)


def _markdown_cell(value: Any) -> str:
    return str(value or "").replace("|", "\\|").replace("\r", " ").replace("\n", " ").strip()


def _destination_cell(entry: Any) -> str:
    if not isinstance(entry, dict):
        return "—"
    url = str(entry.get("url") or "").strip()
    if entry.get("ok") and url:
        return f"[Open]({url})"
    if entry.get("skipped"):
        return f"Skipped: {_markdown_cell(entry.get('error'))}"
    if entry.get("error"):
        return f"Failed: {_markdown_cell(entry.get('error'))}"
    return "—"


def write_upload_links_index(state: dict[str, Any], path: Path) -> None:
    """Generate the cumulative Markdown links index from resumable upload state."""
    destinations = ("telegram", "byse", "vidara", "abyss", "archive", "pone")
    lines = [
        "# Uploaded file links",
        "",
        f"- Updated: {now_iso()}",
        "- Generated from the resumable upload state.",
        "",
        "| Batch | Source post | File | Size | " + " | ".join(dest.title() for dest in destinations) + " |",
        "|---|---|---|---:|" + "|".join("---" for _ in destinations) + "|",
    ]

    rows = []
    for target_key, target in (state.get("targets") or {}).items():
        if not isinstance(target, dict):
            continue
        files = target.get("files") or {}
        if not files:
            if target.get("status") in {"skipped_no_media", "failed"}:
                rows.append((target_key, target, None))
            continue
        for file_record in files.values():
            if isinstance(file_record, dict):
                rows.append((target_key, target, file_record))

    rows.sort(
        key=lambda item: (
            str(item[1].get("batch") or "").casefold(),
            str((item[2] or {}).get("filename") or "").casefold(),
            str(item[0]),
        )
    )
    if not rows:
        lines.append("| — | — | No uploaded files yet | — |" + " |".join(" — " for _ in destinations) + " |")
    for target_key, target, file_record in rows:
        source = str(target.get("source") or "")
        source_cell = f"[Post]({source})" if source.startswith(("https://", "http://")) else _markdown_cell(source)
        if file_record is None:
            cells = [
                _markdown_cell(target.get("batch")),
                source_cell,
                _markdown_cell(target.get("status")),
                "—",
                *("—" for _ in destinations),
            ]
        else:
            uploads = file_record.get("uploads") or {}
            cells = [
                _markdown_cell(target.get("batch")),
                source_cell,
                _markdown_cell(file_record.get("filename")),
                human_size(int(file_record.get("size") or 0)),
                *(_destination_cell(uploads.get(dest)) for dest in destinations),
            ]
        lines.append("| " + " | ".join(cells) + " |")

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


async def run_cli(args: argparse.Namespace) -> int:
    load_dotenv(ROOT / ".env")
    # CLI args override env
    specs_text = args.specs
    if not specs_text and args.specs_file:
        p = Path(args.specs_file)
        if not p.exists():
            raise ConfigError(f"Specs file nahi mili: {p}")
        specs_text = p.read_text(encoding="utf-8")
    if not specs_text:
        specs_text = os.getenv("EXTRACT_SPECS", "")
    if not specs_text.strip():
        raise ConfigError("Koi link/range nahi diya. --specs, --specs-file ya EXTRACT_SPECS use karo.")
    batch_name = (args.batch_name or os.getenv("EXTRACT_BATCH_NAME") or "extracts").strip()[:80] or "extracts"

    max_range = int(os.getenv("MAX_RANGE_POSTS", "5000") or "5000")
    max_targets = int(os.getenv("MAX_TARGETS_PER_RUN", "10000") or "10000")
    targets = parse_specs(specs_text, max_range=max_range, max_targets=max_targets)
    if not targets:
        raise ConfigError("Specs se koi valid post link/range nahi mila.")
    logger.info("Parsed %d target post(s) from specs", len(targets))

    enabled = {
        "telegram": not args.skip_telegram,
        "byse": not args.skip_byse,
        "vidara": not args.skip_vidara,
        "abyss": not args.skip_abyss,
        "archive": not args.skip_archive,
        "pone": not args.skip_pone,
    }
    if not any(enabled.values()):
        raise ConfigError("Saare destinations skip kiye hue hain.")

    api_id_raw = _env_required("TG_API_ID")
    if not api_id_raw.isdigit():
        raise ConfigError("TG_API_ID numeric hona chahiye.")
    api_id = int(api_id_raw)
    api_hash = _env_required("TG_API_HASH")

    state_key = (os.getenv("STATE_ENCRYPTION_KEY") or "").strip()
    state_plain = bool(args.state_plain)
    state_file_raw = args.state_file or os.getenv("STATE_FILE") or DEFAULT_STATE_FILE
    state_path = Path(state_file_raw)
    if not state_path.is_absolute():
        state_path = ROOT / state_path
    if not args.dry_run:
        if not state_plain and not state_key:
            raise ConfigError(
                "STATE_ENCRYPTION_KEY missing hai. Public repo ke liye secret set karo:\n"
                "  python -c \"from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())\"\n"
                "Local/private testing ke liye --state-plain chala sakte ho."
            )
        # validate key early
        if not state_plain:
            try:
                from cryptography.fernet import Fernet
                Fernet(state_key.encode("utf-8"))
            except Exception as exc:
                raise ConfigError(f"STATE_ENCRYPTION_KEY valid Fernet key nahi hai: {exc}") from exc

    # Validate credentials for enabled destinations before doing any work
    if enabled["telegram"]:
        backup_channel_raw = (os.getenv("TG_BACKUP_CHANNEL_ID") or str(DEFAULT_BACKUP_CHANNEL_ID)).strip()
        if not re.fullmatch(r"-?\d+", backup_channel_raw):
            raise ConfigError("TG_BACKUP_CHANNEL_ID numeric hona chahiye (default -1002621281153 = Sanumo Base).")
    if enabled["byse"]:
        _env_required("BYSE_API_KEY")
    if enabled["vidara"]:
        _env_required("VIDARA_API_KEY")
    if enabled["abyss"]:
        _env_required("ABYSS_API_KEY")
    if enabled["archive"]:
        _env_required("ARCHIVE_ACCESS_KEY")
        _env_required("ARCHIVE_SECRET_KEY")
    # Pone.rs needs no API key/secret (free public endpoint, 1 GiB max).

    client = build_client(api_id, api_hash)
    tmp_base = Path(os.getenv("KETTER_TMP_DIR") or tempfile.gettempdir())
    tmp_base.mkdir(parents=True, exist_ok=True)
    run_tmp = Path(tempfile.mkdtemp(prefix="ketter_extract_", dir=str(tmp_base)))
    http_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=180))
    tg_backup: Optional[SanumoBaseClient] = None
    state_mgr: Optional[StateManager] = None
    try:
        await asyncio.wait_for(client.connect(), 90)
        if not await client.is_user_authorized():
            raise ConfigError("Telegram session authorized nahi hai (TG_STRING_SESSION / session file check karo).")
        me = await client.get_me()
        logger.info("Telegram user: @%s (%s)", getattr(me, "username", None), getattr(me, "id", None))

        backup_channel = int(
            (os.getenv("TG_BACKUP_CHANNEL_ID") or str(DEFAULT_BACKUP_CHANNEL_ID)).strip()
        )

        if enabled["telegram"]:
            tg_backup = SanumoBaseClient(
                client=client,
                backup_channel_id=backup_channel,
                logger=logging.getLogger("sanumo_base"),
            )
            if not await tg_backup.connect():
                raise ConfigError("Sanumo Base channel resolve nahi hua (session ko channel access/owner hona chahiye).")

        byse = ByseClient(api_key=os.getenv("BYSE_API_KEY", ""), logger=logging.getLogger("byse")) if enabled["byse"] else None
        vidara = VidaraClient(api_key=os.getenv("VIDARA_API_KEY", ""), logger=logging.getLogger("vidara")) if enabled["vidara"] else None
        abyss = AbyssClient(api_key=os.getenv("ABYSS_API_KEY", ""), logger=logging.getLogger("abyss")) if enabled["abyss"] else None
        archive = (
            ArchiveOrgClient(
                access_key=os.getenv("ARCHIVE_ACCESS_KEY", ""),
                secret_key=os.getenv("ARCHIVE_SECRET_KEY", ""),
                video_bucket=(os.getenv("ARCHIVE_VIDEO_BUCKET") or DEFAULT_ARCHIVE_VIDEO_BUCKET).strip(),
                pdf_bucket=(os.getenv("ARCHIVE_PDF_BUCKET") or DEFAULT_ARCHIVE_PDF_BUCKET).strip(),
                logger=logging.getLogger("archive"),
            )
            if enabled["archive"]
            else None
        )
        pone = PoneClient(logger=logging.getLogger("pone")) if enabled["pone"] else None

        state_mgr = StateManager(
            client,
            state_path,
            state_key,
            state_plain=state_plain,
            sync_telegram=not args.no_telegram_state and not args.dry_run,
            logger_obj=logging.getLogger("state"),
        )
        await state_mgr.load()
        logger.info("Loaded state: %d known target(s)", len(state_mgr.state.get("targets") or {}))

        pipeline = ExtractUploadPipeline(
            client,
            batch_name=batch_name,
            state=state_mgr,
            enabled=enabled,
            tg_backup=tg_backup,
            byse=byse,
            vidara=vidara,
            abyss=abyss,
            archive=archive,
            pone=pone,
            http_session=http_session,
            tmp_root=run_tmp,
            force=bool(args.force),
            dry_run=bool(args.dry_run),
            time_budget_minutes=float(args.time_budget_minutes),
        )
        rc = await pipeline.run(targets)

        if args.report:
            rp = Path(args.report)
            if not rp.is_absolute():
                rp = ROOT / rp
            rp.parent.mkdir(parents=True, exist_ok=True)
            lines = [f"# Extract run report ({now_iso()})", "", f"- Batch: {batch_name}", f"- Done: {pipeline.completed}", f"- Skipped: {pipeline.skipped}", f"- Failed/partial: {pipeline.failed}", f"- Paused: {pipeline.paused}", ""]
            for row in pipeline.report_rows:
                lines.append(f"- **{row.get('status')}** — {row.get('source')} — {row.get('error') or row.get('last_error') or ''}")
            if not args.dry_run and state_mgr is not None:
                lines.append("")
                lines.append("## Results in state")
                for key, rec in (state_mgr.state.get("targets") or {}).items():
                    if rec.get("status") not in ("done", "partial"):
                        continue
                    for fr in (rec.get("files") or {}).values():
                        lines.append(f"### {fr.get('filename')} ({key})")
                        for dest, up in (fr.get("uploads") or {}).items():
                            lines.append(f"- {dest}: {up.get('url') or up.get('error')}")
            rp.write_text("\n".join(lines) + "\n", encoding="utf-8")
            logger.info("Report saved: %s", rp)
        if not args.dry_run and state_mgr is not None:
            links_path = ROOT / "reports" / "upload_links.md"
            write_upload_links_index(state_mgr.state, links_path)
            logger.info("Cumulative upload links saved: %s", links_path)
        return rc
    finally:
        try:
            await http_session.close()
        except Exception:
            pass
        if state_mgr is not None and not args.dry_run:
            try:
                await state_mgr.flush()
            except Exception:
                pass
        if tg_backup is not None:
            try:
                await tg_backup.close()
            except Exception:
                pass
        try:
            if client.is_connected():
                await client.disconnect()
        except Exception:
            pass
        shutil.rmtree(run_tmp, ignore_errors=True)


def setup_logging() -> None:
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%H:%M:%S"))
        root.addHandler(h)
    for noisy in ("telethon", "aiohttp"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Extract Telegram posts and upload to Telegram backup + Byse + Vidara + Abyss (+ Archive/Pone.rs).")
    p.add_argument("--specs", default="", help="Links/ranges separated by spaces/newlines/semicolons")
    p.add_argument("--specs-file", default="", help="File containing links/ranges (one per line)")
    p.add_argument("--batch-name", default="", help="Batch/folder name (captions + Byse/Vidara/Abyss/Archive folder)")
    p.add_argument("--state-file", default="", help=f"State file path (default: {DEFAULT_STATE_FILE})")
    p.add_argument("--report", default="", help="Optional markdown report output path")
    p.add_argument("--dry-run", action="store_true", help="Fetch and show plan only; no downloads/uploads/state writes")
    p.add_argument("--force", action="store_true", help="Reupload even if state says done")
    p.add_argument("--state-plain", action="store_true", help="Plain JSON state (only for local/private repos; NOT public repo)")
    p.add_argument("--no-telegram-state", action="store_true", help="Telegram Saved Messages state sync band karo")
    p.add_argument("--tmp-dir", default="", help="Temporary working directory base (ephemeral runner disk)")
    p.add_argument("--time-budget-minutes", type=float, default=float(os.getenv("TIME_BUDGET_MINUTES", "300") or "300"))
    p.add_argument("--skip-telegram", action="store_true")
    p.add_argument("--skip-byse", action="store_true")
    p.add_argument("--skip-vidara", action="store_true")
    p.add_argument("--skip-abyss", action="store_true")
    p.add_argument("--skip-archive", action="store_true")
    p.add_argument("--skip-pone", action="store_true")
    return p


def main() -> int:
    setup_logging()
    args = build_parser().parse_args()
    if args.tmp_dir:
        os.environ["KETTER_TMP_DIR"] = args.tmp_dir
    try:
        return asyncio.run(run_cli(args))
    except SpecError as exc:
        print(f"SPEC ERROR: {exc}", file=sys.stderr)
        return 2
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Cancelled.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
