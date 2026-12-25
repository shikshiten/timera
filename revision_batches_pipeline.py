"""Resumable five-batch L1 revision uploader (Stutosed backup + video/PDF hosts).

Routing:
  Video -> Telegram(Stutosed) + Byse + Vidara + Abyss + Pone.rs (skip >1GiB)
  PDF   -> Telegram(Stutosed) + Archive.org + Pone.rs

Each batch gets one pinned Stutosed forum topic with the exact combined name.
Files are uploaded in ascending source message-id order and named with the
source subtopic title as prefix.  Encrypted repo state + Telegram Saved
Messages state provide resumability; temp media stays only on the ephemeral
runner and is deleted after every file.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import re
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Any, Callable, Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient, errors, utils
from telethon.tl.functions.messages import GetForumTopicsRequest

from abyss_client import AbyssClient
from archive_catbox_client import ArchiveOrgClient
from byse_client import ByseClient
from extract_upload_pipeline import (
    ConfigError,
    DEFAULT_ARCHIVE_PDF_BUCKET,
    DEFAULT_ARCHIVE_VIDEO_BUCKET,
    StateManager,
    archive_mediatype_for,
    build_client,
    classify_message_media,
    file_is_complete,
    human_size,
    now_iso,
    sanitize_filename,
    setup_logging,
)
from notion_sync import NotionSyncClient
from pone_client import PONE_SAFE_MAX_BYTES, PoneClient
from stutosed_backup_client import DEFAULT_STUTOSED_CHANNEL_ID, StutosedBackupClient
from vidara_client import VidaraClient

ROOT = Path(__file__).resolve().parent
logger = logging.getLogger("revision_batches")

DEFAULT_REVISION_STATE_FILE = "state/revision_state.enc.json"
REVISION_STATE_MARKER = "KETTER_REVISION_STATE_V1"
REVISION_STATE_FILENAME = "revision_state.json"

VIDEO_DESTINATIONS = ("telegram", "byse", "vidara", "abyss", "pone")
DOC_DESTINATIONS = ("telegram", "archive", "pone")


@dataclass(frozen=True)
class RevisionBatch:
    code: str
    label: str
    source_title: str
    exact_name: str
    source_channel_id: int


REVISION_BATCHES: tuple[RevisionBatch, ...] = (
    RevisionBatch(
        code="CS",
        label="CS (GATE 2027)",
        source_title="L-1- [CS_GATE_2027] Revision_Course_Recorded",
        exact_name="CS (GATE 2027) L-1- [CS_GATE_2027] Revision_Course_Recorded",
        source_channel_id=-1003777030310,
    ),
    RevisionBatch(
        code="ME",
        label="ME",
        source_title="L1 ME ESE & GATE 2026 Revision Course Mechanical Engineering",
        exact_name="ME L1 ME ESE & GATE 2026 Revision Course Mechanical Engineering",
        source_channel_id=-1004466683349,
    ),
    RevisionBatch(
        code="CE",
        label="CE",
        source_title="L1 CE ESE & GATE 2026 Revision Course Civil Engineering",
        exact_name="CE L1 CE ESE & GATE 2026 Revision Course Civil Engineering",
        source_channel_id=-1004335838416,
    ),
    RevisionBatch(
        code="EE",
        label="EE",
        source_title="L1 EE- ESE & GATE 2026 Revision Course",
        exact_name="EE L1 EE- ESE & GATE 2026 Revision Course",
        source_channel_id=-1004452497470,
    ),
    RevisionBatch(
        code="ECE",
        label="ECE",
        source_title="L1_Electronics_Engineering_EC_ESE_+_GATE_2027_Revision_Course_Recorded",
        exact_name="ECE L1_Electronics_Engineering_EC_ESE_+_GATE_2027_Revision_Course_Recorded",
        source_channel_id=-1004465686254,
    ),
)

BATCH_BY_CODE = {b.code: b for b in REVISION_BATCHES}
STUTOSED_REVISION_TOPIC_NAME = BATCH_BY_CODE["CS"].exact_name


class UploadProgress:
    def __init__(self, label: str, *, log: logging.Logger) -> None:
        self.label = label
        self.log = log
        self._lock = Lock()
        self._started_at = time.monotonic()
        self._last_logged_at = self._started_at
        self._last_logged_bytes = 0
        self._next_percent = 10

    def __call__(self, current: int, total: int) -> None:
        if total <= 0:
            return
        current = max(0, min(int(current), int(total)))
        now = time.monotonic()
        percent = current * 100.0 / total
        with self._lock:
            if (
                current < total
                and percent < self._next_percent
                and now - self._last_logged_at < 15
            ):
                return
            elapsed = max(now - self._last_logged_at, 0.001)
            rate = max(0, current - self._last_logged_bytes) / elapsed
            filled = min(20, int(percent // 5))
            bar = "#" * filled + "-" * (20 - filled)
            eta_seconds = int((total - current) / rate) if rate > 0 else None
            eta = f"{eta_seconds // 60:02d}:{eta_seconds % 60:02d}" if eta_seconds is not None else "--:--"
            self.log.info(
                "%s [%s] %5.1f%% %s/%s %s/s ETA %s",
                self.label,
                bar,
                percent,
                human_size(current),
                human_size(total),
                human_size(int(rate)),
                eta,
            )
            while self._next_percent <= percent:
                self._next_percent += 10
            self._last_logged_at = now
            self._last_logged_bytes = current


def _log_batch_file_progress(batch: RevisionBatch, processed: int, total: int) -> None:
    percent = processed * 100.0 / total if total else 100.0
    filled = min(20, int(percent // 5))
    bar = "#" * filled + "-" * (20 - filled)
    logger.info("[%s] files [%s] %d/%d processed (%5.1f%%)", batch.code, bar, processed, total, percent)


def _norm_batch_token(token: str) -> str:
    return re.sub(r"\s+", " ", (token or "").strip().casefold())


def select_batches(spec: str) -> list[RevisionBatch]:
    raw = (spec or "").strip()
    if not raw or raw.casefold() == "all":
        return list(REVISION_BATCHES)
    tokens = [t.strip() for t in re.split(r"[,;\n]+", raw) if t.strip()]
    if any(t.casefold() == "all" for t in tokens):
        return list(REVISION_BATCHES)
    selected: list[RevisionBatch] = []
    seen: set[str] = set()
    for token in tokens:
        norm = _norm_batch_token(token)
        match: Optional[RevisionBatch] = None
        for batch in REVISION_BATCHES:
            aliases = {
                _norm_batch_token(batch.code),
                _norm_batch_token(batch.label),
                _norm_batch_token(batch.source_title),
                _norm_batch_token(batch.exact_name),
            }
            if norm in aliases:
                match = batch
                break
        if match is None:
            raise ConfigError(f"Unknown batch {token!r}. Valid: all, CS, ME, CE, EE, ECE")
        if match.code not in seen:
            seen.add(match.code)
            selected.append(match)
    return selected


def compute_revision_required(is_video: bool, enabled: dict[str, bool]) -> list[str]:
    names = VIDEO_DESTINATIONS if is_video else DOC_DESTINATIONS
    return [d for d in names if enabled.get(d, False)]


def upload_done(entry: Any) -> bool:
    return bool(isinstance(entry, dict) and (entry.get("ok") or entry.get("skipped")))


def prefixed_filename(topic_title: str, raw_filename: str, max_len: int = 180) -> str:
    """Prefix a source filename with its source subtopic title."""
    topic = sanitize_filename(topic_title or "General", "General")
    raw = sanitize_filename(raw_filename or "file", "file")
    prefix = f"{topic} - "
    if len(prefix) + len(raw) <= max_len:
        return prefix + raw
    p = Path(raw)
    ext = p.suffix if len(p.suffix) <= 12 else ""
    stem = raw[: -len(ext)] if ext else raw
    avail = max(1, max_len - len(prefix) - len(ext))
    trimmed = stem[:avail].rstrip(" ._-") or "file"
    if len(prefix) + len(trimmed) + len(ext) > max_len:
        topic_avail = max(1, max_len - len(trimmed) - len(ext) - 3)
        topic = topic[:topic_avail].rstrip(" ._-") or "Topic"
        prefix = f"{topic} - "
    return prefix + trimmed + ext


def build_revision_caption(
    *,
    batch: RevisionBatch,
    topic_title: str,
    filename: str,
    size: int,
    is_video: bool,
    source_caption: Optional[str] = None,
) -> str:
    if source_caption is not None:
        return source_caption
    kind = "Video" if is_video else "PDF/Document"
    lines = [
        f"{kind} | Batch: {batch.exact_name}",
        f"Topic: {topic_title}",
        f"File: {filename} ({human_size(size)})",
        f"Source: {batch.source_title}",
    ]
    return "\n".join(lines)[:1024]


async def _with_flood(fn, *, attempts: int = 5):
    for attempt in range(attempts):
        try:
            return await fn()
        except errors.FloodWaitError as exc:
            wait_s = int(getattr(exc, "seconds", 5) or 5) + 1
            if attempt == attempts - 1:
                raise
            logger.warning("Telegram FloodWait %ss; retrying...", wait_s)
            await asyncio.sleep(wait_s)


async def resolve_entity(client: TelegramClient, channel_id: int) -> Any:
    try:
        return await _with_flood(lambda: client.get_entity(channel_id))
    except Exception as exc:
        logger.debug("Direct get_entity(%s) failed: %s; trying dialogs", channel_id, exc)
    async for dialog in client.iter_dialogs(limit=None):
        ent = dialog.entity
        try:
            if utils.get_peer_id(ent) == int(channel_id):
                return ent
        except Exception:
            continue
    raise ConfigError(f"Source channel resolve nahi hua: {channel_id}")


async def list_forum_topics(client: TelegramClient, entity: Any) -> list[Any]:
    topics: list[Any] = []
    seen_ids: set[int] = set()
    offset_topic = 0
    for _page in range(20):
        res = await _with_flood(
            lambda: client(
                GetForumTopicsRequest(
                    peer=entity,
                    offset_date=None,
                    offset_id=0,
                    offset_topic=offset_topic,
                    limit=100,
                )
            )
        )
        page_topics = list(getattr(res, "topics", None) or [])
        if not page_topics:
            break
        added = 0
        for t in page_topics:
            tid = int(getattr(t, "id", 0) or 0)
            if tid and tid not in seen_ids:
                seen_ids.add(tid)
                topics.append(t)
                added += 1
        count = int(getattr(res, "count", 0) or 0)
        if added == 0 or len(page_topics) < 100 or (count and len(topics) >= count):
            break
        last_id = int(getattr(page_topics[-1], "id", 0) or 0)
        if not last_id or last_id == offset_topic:
            break
        offset_topic = last_id
    return topics


async def discover_batch_media(client: TelegramClient, entity: Any) -> tuple[list[Any], list[dict[str, Any]]]:
    """Return forum topics and downloadable media sorted by source message id."""
    topics = await list_forum_topics(client, entity)
    title_by_id = {
        int(getattr(t, "id", 0) or 0): (getattr(t, "title", None) or "General")
        for t in topics
    }
    title_by_id.setdefault(1, "General")

    media: list[dict[str, Any]] = []
    async for msg in client.iter_messages(entity, reverse=True):
        info = classify_message_media(msg)
        if info is None:
            continue
        topic_id = 1
        rt = getattr(msg, "reply_to", None)
        if rt is not None:
            cand = getattr(rt, "reply_to_top_id", None) or getattr(rt, "reply_to_msg_id", None)
            if cand:
                topic_id = int(cand)
        topic_title = title_by_id.get(topic_id) or "General"
        media.append(
            {
                "msg": msg,
                "msg_id": int(msg.id),
                "topic_id": topic_id,
                "topic_title": topic_title,
                "info": info,
            }
        )
    media.sort(key=lambda x: x["msg_id"])
    for i, item in enumerate(media, 1):
        item["seq"] = i
    return topics, media


def batch_record_key(batch: RevisionBatch) -> str:
    return f"revision:{batch.code.lower()}"


def collect_batch_links(record: dict[str, Any], hosts: list[str]) -> dict[str, list[dict[str, Any]]]:
    result: dict[str, list[dict[str, Any]]] = {h: [] for h in hosts}
    files = record.get("files") or {}
    ordered = sorted(
        files.values(),
        key=lambda f: (int(f.get("seq") or 0), int(f.get("msg_id") or 0)),
    )
    for fr in ordered:
        uploads = fr.get("uploads") or {}
        for host in hosts:
            up = uploads.get(host)
            if isinstance(up, dict) and up.get("ok") and up.get("url"):
                result[host].append(
                    {
                        "seq": fr.get("seq"),
                        "filename": fr.get("filename") or "",
                        "url": str(up.get("url") or ""),
                        "msg_id": fr.get("msg_id"),
                    }
                )
    return result


def write_revision_link_log(state: dict[str, Any], path: Path) -> None:
    hosts = ("telegram", "byse", "vidara", "abyss", "archive", "pone")
    lines = [
        "# L1 Revision Upload Links",
        "",
        "Cumulative links from the five revision batches; files remain in source order.",
        "",
        "| Batch | Seq | Filename | " + " | ".join(host.title() for host in hosts) + " |",
        "|---|---:|---|---|---|---|---|---|---|",
    ]
    targets = state.get("targets") or {}
    for batch in REVISION_BATCHES:
        record = targets.get(batch_record_key(batch))
        if not isinstance(record, dict):
            continue
        files = sorted(
            (record.get("files") or {}).values(),
            key=lambda fr: (int(fr.get("seq") or 0), int(fr.get("msg_id") or 0)),
        )
        for file_rec in files:
            filename = str(file_rec.get("filename") or "").replace("|", "\\|").replace("\n", " ")
            cells = []
            uploads = file_rec.get("uploads") or {}
            for host in hosts:
                upload = uploads.get(host) or {}
                url = str(upload.get("url") or "")
                if upload.get("ok") and url:
                    cells.append(f"[open](<{url}>)")
                elif upload.get("skipped"):
                    reason = str(upload.get("error") or "skipped").replace("|", "\\|").replace("\n", " ")
                    cells.append(f"Skipped: {reason}")
                else:
                    cells.append("-")
            lines.append(
                f"| {batch.code} | {int(file_rec.get('seq') or 0)} | {filename} | "
                + " | ".join(cells)
                + " |"
            )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


class RevisionBatchesPipeline:
    def __init__(
        self,
        client: TelegramClient,
        *,
        batches: list[RevisionBatch],
        state: Optional[StateManager],
        enabled: dict[str, bool],
        tg_backup: Optional[StutosedBackupClient],
        byse: Optional[ByseClient],
        vidara: Optional[VidaraClient],
        abyss: Optional[AbyssClient],
        archive: Optional[ArchiveOrgClient],
        pone: Optional[PoneClient],
        http_session: Optional[aiohttp.ClientSession],
        tmp_root: Path,
        force: bool = False,
        dry_run: bool = False,
        topics_only: bool = False,
        time_budget_minutes: float = 300.0,
        notion: Optional[NotionSyncClient] = None,
    ) -> None:
        self.client = client
        self.batches = list(batches)
        self.state = state
        self.enabled = dict(enabled)
        self.tg_backup = tg_backup
        self.byse = byse
        self.vidara = vidara
        self.abyss = abyss
        self.archive = archive
        self.pone = pone
        self.http = http_session
        self.tmp_root = tmp_root
        self.force = bool(force)
        self.dry_run = bool(dry_run)
        self.topics_only = bool(topics_only)
        self.notion = notion
        self.deadline = time.monotonic() + max(1.0, float(time_budget_minutes)) * 60.0
        self._batch_folders: dict[str, dict[str, Any]] = {}
        self._abyss_remaining: Optional[int] = None
        self._abyss_max_size: Optional[int] = None
        self._abyss_quota_checked = False
        self.report_rows: list[dict[str, Any]] = []
        self.completed_files = 0
        self.partial_files = 0
        self.skipped_files = 0
        self.paused = False
        self.failed_batches = 0
        self.hard_failures = 0
        self.deferred_count = 0

    async def ensure_abyss_quota(self, *, force: bool = False) -> None:
        if not self.enabled.get("abyss") or self.abyss is None:
            return
        if self._abyss_quota_checked and not force:
            return
        try:
            quota = await asyncio.to_thread(self.abyss.get_about)
            self._abyss_remaining = int(getattr(quota, "daily_upload_remaining", 0) or 0)
            self._abyss_max_size = int(getattr(quota, "max_upload_size", 0) or 0)
            self._abyss_quota_checked = True
            logger.info(
                "Abyss quota: remaining=%s | max file=%s",
                human_size(self._abyss_remaining),
                human_size(self._abyss_max_size),
            )
        except Exception as exc:
            logger.warning("Abyss quota fetch failed (uploads will still be attempted): %s", exc)

    async def preflight_batch_folders(self, batch: RevisionBatch) -> dict[str, Any]:
        info: dict[str, Any] = {"byse": None, "vidara": None, "abyss": None, "errors": {}}
        if self.enabled.get("byse") and self.byse is not None and self.http is not None:
            try:
                fid = await self.byse.get_or_create_folder(self.http, batch.exact_name)
            except Exception as exc:
                fid = None
                info["errors"]["byse"] = f"{type(exc).__name__}: {exc}"[:250]
            if fid:
                info["byse"] = fid
            else:
                info["errors"].setdefault("byse", "Byse exact batch folder create/find failed")
                logger.error("Byse folder unavailable for %s: %s", batch.exact_name, info["errors"]["byse"])
        if self.enabled.get("vidara") and self.vidara is not None and self.http is not None:
            try:
                fid = await self.vidara.get_or_create_folder(self.http, batch.exact_name)
            except Exception as exc:
                fid = None
                info["errors"]["vidara"] = f"{type(exc).__name__}: {exc}"[:250]
            if fid:
                info["vidara"] = fid
            else:
                info["errors"].setdefault("vidara", "Vidara exact batch folder create/find failed")
                logger.error("Vidara folder unavailable for %s: %s", batch.exact_name, info["errors"]["vidara"])
        if self.enabled.get("abyss") and self.abyss is not None:
            try:
                fid = await asyncio.to_thread(self.abyss.get_or_create_folder, batch.exact_name)
            except Exception as exc:
                fid = None
                info["errors"]["abyss"] = f"{type(exc).__name__}: {exc}"[:250]
            if fid:
                info["abyss"] = fid
            else:
                info["errors"].setdefault("abyss", "Abyss exact batch folder create/find failed")
                logger.error("Abyss folder unavailable for %s: %s", batch.exact_name, info["errors"]["abyss"])
        self._batch_folders[batch.code] = info
        return info

    async def _upload_one(
        self,
        dest: str,
        path: Path,
        file_rec: dict[str, Any],
        caption: str,
        batch: RevisionBatch,
        topic_id: int,
        caption_entities: Optional[list[Any]] = None,
        progress_cb: Optional[Callable[[int, int], None]] = None,
    ) -> dict[str, Any]:
        try:
            if dest == "telegram":
                if self.tg_backup is None:
                    return {"ok": False, "error": "Stutosed backup client missing"}
                ok, backup_url, err = await self.tg_backup.upload_file(
                    path,
                    caption=caption,
                    caption_entities=caption_entities,
                    topic_id=int(topic_id),
                    is_video=bool(file_rec.get("is_video")),
                    mime_type=file_rec.get("mime_type") or "",
                    video_duration=float(file_rec.get("video_duration") or 0),
                    video_width=int(file_rec.get("video_width") or 0),
                    video_height=int(file_rec.get("video_height") or 0),
                    progress_cb=progress_cb,
                )
                if ok and backup_url:
                    return {"ok": True, "url": backup_url, "backup_url": backup_url, "topic_id": int(topic_id)}
                return {"ok": False, "error": err or "Stutosed Telegram upload failed"}

            if dest in ("byse", "vidara", "abyss"):
                finfo = self._batch_folders.get(batch.code) or {}
                if not finfo.get(dest):
                    err = ((finfo.get("errors") or {}).get(dest)) or f"{dest} exact folder unavailable"
                    return {"ok": False, "error": err}

            if dest == "byse":
                assert self.byse is not None and self.http is not None
                ok, url, err = await self.byse.upload_file(
                    path, folder_name=batch.exact_name, session=self.http, progress_cb=progress_cb
                )
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Byse upload failed"}

            if dest == "vidara":
                assert self.vidara is not None and self.http is not None
                ok, url, err = await self.vidara.upload_file(
                    path, folder_name=batch.exact_name, session=self.http, progress_cb=progress_cb
                )
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Vidara upload failed"}

            if dest == "abyss":
                assert self.abyss is not None and self.http is not None
                await self.ensure_abyss_quota()
                file_size = path.stat().st_size
                if self._abyss_max_size and file_size > self._abyss_max_size:
                    return {
                        "ok": False,
                        "error": f"Abyss max upload size {human_size(self._abyss_max_size)} se file badi hai",
                    }
                if self._abyss_remaining is not None and file_size > self._abyss_remaining:
                    self.deferred_count += 1
                    return {
                        "ok": False,
                        "deferred": True,
                        "quota_exhausted": True,
                        "error": (
                            f"Abyss daily quota remaining {human_size(self._abyss_remaining)} < "
                            f"file {human_size(file_size)}; next run me retry hoga"
                        ),
                    }
                res = await self.abyss.upload_file_streaming(
                    str(path), session=self.http, progress_cb=progress_cb
                )
                if res.success and res.slug:
                    folder_id = (self._batch_folders.get(batch.code) or {}).get("abyss")
                    moved = False
                    if folder_id:
                        for attempt in range(1, 4):
                            try:
                                moved = await asyncio.to_thread(self.abyss.move_file_to_folder, res.slug, folder_id)
                            except Exception as exc:
                                moved = False
                                logger.warning("Abyss move error for %s (%d/3): %s", res.slug, attempt, exc)
                            if moved:
                                break
                            await asyncio.sleep(1.5 * attempt)
                    if self._abyss_remaining is not None:
                        # The file bytes were consumed even if the exact folder
                        # move below fails.
                        self._abyss_remaining = max(0, self._abyss_remaining - file_size)
                    if folder_id and not moved:
                        # No silent root fallback: keep this host pending so a
                        # rerun retries, instead of recording a root-level file.
                        logger.error(
                            "Abyss uploaded %s but exact folder move failed; not marking complete",
                            res.slug,
                        )
                        return {
                            "ok": False,
                            "slug": res.slug,
                            "folder_moved": False,
                            "error": (
                                "Abyss upload hua par exact batch folder move failed; "
                                "rerun par retry hoga (root link accepted nahi)"
                            ),
                        }
                    url = res.iframe_url or f"https://player.abyssplayer.com/{res.slug}"
                    return {
                        "ok": True,
                        "url": url,
                        "iframe_url": url,
                        "slug": res.slug,
                        "folder_moved": moved,
                    }
                return {"ok": False, "error": res.error or "Abyss upload failed"}

            if dest == "archive":
                assert self.archive is not None and self.http is not None
                remote_key = f"{batch.exact_name}/{file_rec['filename']}"
                ok, url, err = await self.archive.upload_file(
                    path,
                    remote_key,
                    is_video=bool(file_rec.get("is_video")),
                    title=Path(file_rec["filename"]).stem,
                    content_type=file_rec.get("mime_type") or "application/octet-stream",
                    archive_mediatype=archive_mediatype_for(file_rec.get("mime_type") or ""),
                    preserve_key=True,
                    session=self.http,
                    progress_cb=progress_cb,
                )
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Archive upload failed"}

            if dest == "pone":
                assert self.pone is not None and self.http is not None
                if path.stat().st_size > PONE_SAFE_MAX_BYTES:
                    return {
                        "ok": False,
                        "skipped": True,
                        "error": "Pone.rs 1GiB limit se bada file; Pone skip kiya",
                    }
                ok, url, err = await self.pone.upload_file(
                    path,
                    content_type=file_rec.get("mime_type") or "application/octet-stream",
                    session=self.http,
                    progress_cb=progress_cb,
                )
                return {"ok": True, "url": url} if ok and url else {"ok": False, "error": err or "Pone.rs upload failed"}

            return {"ok": False, "error": f"Unknown destination: {dest}"}
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:250]}"}

    async def _dry_run_batch(self, batch: RevisionBatch) -> str:
        entity = await resolve_entity(self.client, batch.source_channel_id)
        _topics, media = await discover_batch_media(self.client, entity)
        vids = [m for m in media if m["info"]["is_video"]]
        pdfs = [m for m in media if not m["info"]["is_video"]]
        vids_under = [m for m in vids if int(m["info"].get("size") or 0) <= PONE_SAFE_MAX_BYTES]
        total_bytes = sum(int(m["info"].get("size") or 0) for m in media)
        logger.info(
            "[dry-run] %s | folder/topic=%r | media=%d (video=%d, PDF/doc=%d) | bytes=%s",
            batch.code, batch.exact_name, len(media), len(vids), len(pdfs), human_size(total_bytes),
        )
        logger.info(
            "[dry-run] %s | video required=%s | PDF/doc required=%s | Pone <=1GiB videos=%d | >1GiB skipped=%d",
            batch.code,
            ",".join(compute_revision_required(True, self.enabled)),
            ",".join(compute_revision_required(False, self.enabled)),
            len(vids_under),
            len(vids) - len(vids_under),
        )
        for item in media[:3]:
            pref = prefixed_filename(item["topic_title"], item["info"]["filename"])
            logger.info("[dry-run] %s | seq=%d msg=%s -> %s", batch.code, item["seq"], item["msg_id"], pref)
        if media:
            last = media[-1]
            logger.info(
                "[dry-run] %s | last seq=%d msg=%s -> %s",
                batch.code, last["seq"], last["msg_id"],
                prefixed_filename(last["topic_title"], last["info"]["filename"]),
            )
        self.report_rows.append(
            {
                "batch": batch.code,
                "name": batch.exact_name,
                "status": "dry",
                "media": len(media),
                "videos": len(vids),
                "docs": len(pdfs),
                "bytes": total_bytes,
                "pone_skipped": len(vids) - len(vids_under),
                "first": [
                    {
                        "seq": m["seq"],
                        "msg_id": m["msg_id"],
                        "filename": prefixed_filename(m["topic_title"], m["info"]["filename"]),
                    }
                    for m in media[:3]
                ],
            }
        )
        return "dry"

    async def process_batch(self, batch: RevisionBatch) -> str:
        t0 = time.monotonic()
        if self.topics_only:
            assert self.tg_backup is not None
            ok, topic_id, pinned, err = await self.tg_backup.ensure_topic(
                STUTOSED_REVISION_TOPIC_NAME, pin=True
            )
            if ok:
                logger.info(
                    "SHARED TOPIC READY | batch=%s | topic=%s | topic_id=%s | pinned=%s%s",
                    batch.code,
                    STUTOSED_REVISION_TOPIC_NAME,
                    topic_id,
                    pinned,
                    f" | pin_error={err}" if err else "",
                )
                self.report_rows.append(
                    {
                        "batch": batch.code,
                        "name": batch.exact_name,
                        "topic_name": STUTOSED_REVISION_TOPIC_NAME,
                        "status": "topic_ready" if pinned else "topic_pinned_failed",
                        "topic_id": topic_id,
                        "pinned": pinned,
                        "error": err,
                    }
                )
                if err or not pinned:
                    self.hard_failures += 1
                    return "partial"
                return "done"
            logger.error("SHARED TOPIC FAILED | %s", err)
            self.failed_batches += 1
            self.report_rows.append(
                {"batch": batch.code, "name": batch.exact_name, "status": "topic_failed", "error": err}
            )
            return "failed"

        if self.dry_run:
            return await self._dry_run_batch(batch)

        assert self.state is not None
        assert self.tg_backup is not None

        batch_skipped_before = self.skipped_files
        batch_hard_before = self.hard_failures

        # All five batches share the CS-named topic in Stutosed backup.
        topic_ok, topic_id, pinned, topic_err = await self.tg_backup.ensure_topic(
            STUTOSED_REVISION_TOPIC_NAME, pin=True
        )
        if not topic_ok or not topic_id:
            logger.error("Shared Stutosed topic ready nahi hua for %s: %s", batch.code, topic_err)
            self.failed_batches += 1
            self.hard_failures += 1
            self.report_rows.append(
                {"batch": batch.code, "name": batch.exact_name, "status": "topic_failed", "error": topic_err}
            )
            return "failed"

        # 2) Create/update state record for this batch.
        record_key = batch_record_key(batch)
        records = self.state.state.setdefault("targets", {})
        now = now_iso()
        record = records.get(record_key)
        if not isinstance(record, dict):
            record = {
                "key": record_key,
                "source": f"https://t.me/c/{str(batch.source_channel_id).replace('-100', '')}",
                "chat_title": batch.source_title,
                "batch": batch.exact_name,
                "batch_code": batch.code,
                "source_channel_id": batch.source_channel_id,
                "files": {},
                "status": "partial",
                "created_at": now,
                "updated_at": now,
            }
            records[record_key] = record
        else:
            record["key"] = record_key
            record["source"] = record.get("source") or f"https://t.me/c/{str(batch.source_channel_id).replace('-100', '')}"
            record["chat_title"] = batch.source_title
            record["batch"] = batch.exact_name
            record["batch_code"] = batch.code
            record["source_channel_id"] = batch.source_channel_id
            record["updated_at"] = now
        record["tg_topic_id"] = int(topic_id)
        record["tg_topic_pinned"] = bool(pinned)
        pin_problem = topic_err or (None if pinned else "Topic pin confirm nahi hua")
        if pin_problem:
            record["tg_topic_pin_error"] = pin_problem
            self.hard_failures += 1
            logger.warning("Shared Stutosed topic pin failed for %s: %s", batch.code, pin_problem)
        else:
            record.pop("tg_topic_pin_error", None)

        # 3) Discover source media in ascending message-id order.
        try:
            entity = await resolve_entity(self.client, batch.source_channel_id)
            _topics, media = await discover_batch_media(self.client, entity)
        except Exception as exc:
            logger.error("Source discovery failed for %s: %s", batch.code, exc)
            self.failed_batches += 1
            self.hard_failures += 1
            record["last_error"] = f"source discovery failed: {exc}"
            record["updated_at"] = now_iso()
            self.state.mark_dirty()
            await self.state.flush()
            self.report_rows.append(
                {"batch": batch.code, "name": batch.exact_name, "status": "discovery_failed", "error": str(exc)}
            )
            return "failed"

        logger.info(
            "[%s] %d media discovered | exact folder=%r | shared topic=%r | topic_id=%s pinned=%s",
            batch.code, len(media), batch.exact_name, STUTOSED_REVISION_TOPIC_NAME, topic_id, pinned,
        )

        # 4) Initialize/refresh file records for every discovered media item.
        files = record.setdefault("files", {})
        for item in media:
            msg_id = item["msg_id"]
            info = item["info"]
            fkey = str(msg_id)
            fname = prefixed_filename(item["topic_title"], info["filename"])
            required = compute_revision_required(bool(info["is_video"]), self.enabled)
            if not required:
                raise ConfigError("Koi upload destination enabled nahi hai.")
            existing = files.get(fkey)
            if not isinstance(existing, dict):
                fr = {
                    "msg_id": int(msg_id),
                    "seq": int(item["seq"]),
                    "filename": fname,
                    "source_filename": info["filename"],
                    "size": int(info.get("size") or 0),
                    "is_video": bool(info["is_video"]),
                    "mime_type": info.get("mime_type") or "application/octet-stream",
                    "topic_id": int(item["topic_id"]),
                    "topic_title": item["topic_title"],
                    "required": required,
                    "uploads": {},
                    "created_at": now_iso(),
                    "updated_at": now_iso(),
                }
                files[fkey] = fr
            else:
                fr = existing
                fr.setdefault("uploads", {})
                fr["updated_at"] = now_iso()
            fr["msg_id"] = int(msg_id)
            fr["seq"] = int(item["seq"])
            fr["filename"] = fname
            fr["source_filename"] = info["filename"]
            fr["size"] = int(info.get("size") or fr.get("size") or 0)
            fr["is_video"] = bool(info["is_video"])
            fr["mime_type"] = info.get("mime_type") or "application/octet-stream"
            fr["topic_id"] = int(item["topic_id"])
            fr["topic_title"] = item["topic_title"]
            fr["required"] = required
            for vk in ("video_duration", "video_width", "video_height"):
                if info.get(vk):
                    fr[vk] = info[vk]

        record["msg_ids"] = [int(m["msg_id"]) for m in media]
        if not media:
            record["status"] = "done"
            record["updated_at"] = now_iso()
            self.state.mark_dirty()
            await self.state.flush()
            logger.warning("[%s] No downloadable media found", batch.code)
            self.report_rows.append(
                {"batch": batch.code, "name": batch.exact_name, "status": "done", "media": 0, "topic_id": int(topic_id)}
            )
            return "done"

        record["status"] = "partial"
        record["updated_at"] = now_iso()
        self.state.mark_dirty()
        await self.state.flush()

        # 5) Preflight exact host folders + Abyss quota.
        await self.preflight_batch_folders(batch)
        await self.ensure_abyss_quota()

        stopped_for_telegram = False
        paused_batch = False
        processed_files = 0

        for item in media:
            if time.monotonic() >= self.deadline:
                self.paused = True
                paused_batch = True
                logger.warning(
                    "[%s] Time budget khatam at seq=%d msg=%s; state saved, next run continue karega",
                    batch.code, item["seq"], item["msg_id"],
                )
                break

            msg = item["msg"]
            msg_id = item["msg_id"]
            fr = files[str(msg_id)]
            needed = [
                d for d in fr["required"]
                if self.force or not upload_done((fr.get("uploads") or {}).get(d))
            ]
            if not needed:
                self.skipped_files += 1
                processed_files += 1
                _log_batch_file_progress(batch, processed_files, len(media))
                continue

            msg_dir = Path(tempfile.mkdtemp(prefix=f"msg_{msg_id}_", dir=str(self.tmp_root)))
            dest_path = msg_dir / fr["filename"]
            try:
                logger.info(
                    "[%s %d/%d] msg=%s downloading %s (%s) needed=%s",
                    batch.code, item["seq"], len(media), msg_id, fr["filename"],
                    human_size(int(fr.get("size") or 0)), ",".join(needed),
                )
                download_progress = UploadProgress(
                    f"[{batch.code} {item['seq']}/{len(media)}] download",
                    log=logger,
                )
                try:
                    downloaded = await _with_flood(
                        lambda: self.client.download_media(
                            msg,
                            file=str(dest_path),
                            progress_callback=download_progress,
                        )
                    )
                except Exception as exc:
                    fr["last_error"] = f"download failed: {exc}"
                    fr["updated_at"] = now_iso()
                    self.hard_failures += 1
                    self.state.mark_dirty()
                    await self.state.flush()
                    logger.error("[%s] msg=%s download FAILED: %s", batch.code, msg_id, exc)
                    if "telegram" in needed and not upload_done((fr.get("uploads") or {}).get("telegram")):
                        stopped_for_telegram = True
                        break
                    continue
                if not downloaded or not Path(downloaded).exists():
                    fr["last_error"] = "download returned empty"
                    fr["updated_at"] = now_iso()
                    self.hard_failures += 1
                    self.state.mark_dirty()
                    await self.state.flush()
                    logger.error("[%s] msg=%s download empty", batch.code, msg_id)
                    if "telegram" in needed and not upload_done((fr.get("uploads") or {}).get("telegram")):
                        stopped_for_telegram = True
                        break
                    continue

                path = Path(downloaded)
                actual_size = path.stat().st_size
                if actual_size:
                    fr["size"] = actual_size
                fr.pop("last_error", None)
                fr["updated_at"] = now_iso()
                caption = build_revision_caption(
                    batch=batch,
                    topic_title=item["topic_title"],
                    filename=fr["filename"],
                    size=int(fr.get("size") or actual_size),
                    is_video=bool(fr.get("is_video")),
                    source_caption=getattr(msg, "message", None) or "",
                )
                caption_entities = getattr(msg, "entities", None)

                async def run_dest(dest: str) -> None:
                    logger.info("[%s msg=%s] uploading [%s] %s", batch.code, msg_id, dest, fr["filename"])
                    progress = UploadProgress(
                        f"[{batch.code} {item['seq']}/{len(media)}] {dest}",
                        log=logger,
                    )
                    res = await self._upload_one(
                        dest,
                        path,
                        fr,
                        caption,
                        batch,
                        int(topic_id),
                        caption_entities=caption_entities,
                        progress_cb=progress,
                    )
                    res["updated_at"] = now_iso()
                    fr.setdefault("uploads", {})[dest] = res
                    fr["updated_at"] = res["updated_at"]
                    self.state.mark_dirty()
                    if res.get("ok"):
                        logger.info("[%s msg=%s] [%s] OK", batch.code, msg_id, dest)
                    elif res.get("skipped"):
                        logger.warning("[%s msg=%s] [%s] SKIPPED: %s", batch.code, msg_id, dest, res.get("error"))
                    elif res.get("deferred"):
                        logger.warning("[%s msg=%s] [%s] DEFERRED: %s", batch.code, msg_id, dest, res.get("error"))
                    else:
                        self.hard_failures += 1
                        fr["last_error"] = f"{dest}: {res.get('error')}"
                        logger.error("[%s msg=%s] [%s] FAILED: %s", batch.code, msg_id, dest, res.get("error"))

                await asyncio.gather(*(run_dest(d) for d in needed))

                if file_is_complete(fr, fr["required"]):
                    self.completed_files += 1
                    fr.pop("last_error", None)
                else:
                    self.partial_files += 1

                if not upload_done((fr.get("uploads") or {}).get("telegram")):
                    logger.error(
                        "[%s msg=%s] Telegram upload missing; stopping batch to preserve source order",
                        batch.code, msg_id,
                    )
                    stopped_for_telegram = True

                await self.state.flush()
                if stopped_for_telegram:
                    break
            finally:
                shutil.rmtree(msg_dir, ignore_errors=True)
                processed_files += 1
                _log_batch_file_progress(batch, processed_files, len(media))

        # 6) Mark batch status based on all discovered media completion.
        all_complete = True
        pending_media = 0
        for item in media:
            fr = files.get(str(item["msg_id"])) or {}
            if not file_is_complete(fr, fr.get("required") or []):
                all_complete = False
                pending_media += 1
        record["status"] = "done" if all_complete else "partial"
        if all_complete:
            record.pop("last_error", None)
        record["updated_at"] = now_iso()
        self.state.mark_dirty()
        await self.state.flush()

        # 7) Sync Notion row (one row per batch) with whichever links are ready.
        notion_result: Optional[dict[str, Any]] = None
        notion_error: Optional[str] = None
        if self.notion is not None:
            try:
                links_by_host = collect_batch_links(record, self.notion.hosts)
                notion_result = await self.notion.sync_batch(batch.exact_name, links_by_host)
            except Exception as exc:
                notion_error = f"{type(exc).__name__}: {exc}"
                logger.error("Notion sync failed for %s: %s", batch.exact_name, exc)

        dest_counts: dict[str, dict[str, int]] = {}
        for item in media:
            fr = files.get(str(item["msg_id"])) or {}
            for d in fr.get("required") or []:
                up = (fr.get("uploads") or {}).get(d) or {}
                c = dest_counts.setdefault(d, {"ok": 0, "skipped": 0, "deferred": 0, "pending": 0, "failed": 0})
                if up.get("ok"):
                    c["ok"] += 1
                elif up.get("skipped"):
                    c["skipped"] += 1
                elif up.get("deferred"):
                    c["deferred"] += 1
                elif up:
                    c["failed"] += 1
                else:
                    c["pending"] += 1

        row = {
            "batch": batch.code,
            "name": batch.exact_name,
            "status": record["status"],
            "media": len(media),
            "completed_files": sum(
                1
                for item in media
                if file_is_complete(
                    files.get(str(item["msg_id"])) or {},
                    (files.get(str(item["msg_id"])) or {}).get("required") or [],
                )
            ),
            "pending_files": pending_media,
            "topic_id": int(topic_id),
            "pinned": bool(pinned),
            "pin_error": pin_problem,
            "destinations": dest_counts,
            "stopped_for_telegram": stopped_for_telegram,
            "paused": paused_batch,
            "notion": notion_result,
            "notion_error": notion_error,
            "hard_failures": self.hard_failures - batch_hard_before,
            "skipped_files_this_run": self.skipped_files - batch_skipped_before,
            "elapsed_s": round(time.monotonic() - t0, 1),
        }
        self.report_rows.append(row)
        logger.info(
            "[%s] batch end: status=%s complete=%d/%d pending=%d pinned=%s elapsed=%.1fs",
            batch.code, record["status"], row["completed_files"], len(media), pending_media, pinned, row["elapsed_s"],
        )
        return "done" if all_complete else "partial"

    async def run(self) -> int:
        if self.topics_only:
            for batch in self.batches:
                await self.process_batch(batch)
            return 1 if (self.failed_batches or self.hard_failures) else 0

        logger.info(
            "Revision run start: batches=%s | destinations=%s | force=%s | dry_run=%s | notion=%s",
            ",".join(b.code for b in self.batches),
            ",".join(k for k, v in self.enabled.items() if v),
            self.force,
            self.dry_run,
            "on" if self.notion is not None else "off",
        )
        for batch in self.batches:
            if time.monotonic() >= self.deadline:
                self.paused = True
                logger.warning("Time budget khatam before batch %s; state saved.", batch.code)
                break
            try:
                await self.process_batch(batch)
            except ConfigError:
                raise
            except Exception as exc:
                logger.exception("Batch %s crashed: %s", batch.code, exc)
                self.failed_batches += 1
                self.hard_failures += 1
                self.report_rows.append(
                    {"batch": batch.code, "name": batch.exact_name, "status": "crashed", "error": str(exc)}
                )
        if self.state is not None and not self.dry_run:
            await self.state.flush()
        logger.info(
            "Revision run end: completed_files=%d partial_files=%d skipped_files=%d hard_failures=%d failed_batches=%d paused=%s deferred_abyss=%d",
            self.completed_files, self.partial_files, self.skipped_files, self.hard_failures,
            self.failed_batches, self.paused, self.deferred_count,
        )
        return 1 if (self.failed_batches or self.hard_failures) else 0


# --------------------------------------------------------------------------- #
# CLI / config
# --------------------------------------------------------------------------- #

def _env_required(name: str) -> str:
    val = (os.getenv(name) or "").strip()
    if not val:
        raise ConfigError(f"{name} missing hai (GitHub Secrets / .env mein set karo).")
    return val


def write_report(path: Path, pipeline: RevisionBatchesPipeline) -> None:
    lines = [
        f"# L1 Revision Batch Upload Report ({now_iso()})",
        "",
        f"- Batches: {', '.join(b.code for b in pipeline.batches)}",
        f"- Dry run: {pipeline.dry_run}",
        f"- Topics only: {pipeline.topics_only}",
        f"- Paused (time budget): {pipeline.paused}",
        f"- Completed files: {pipeline.completed_files}",
        f"- Partial files: {pipeline.partial_files}",
        f"- Skipped files this run (already done): {pipeline.skipped_files}",
        f"- Hard failures: {pipeline.hard_failures}",
        f"- Abyss quota deferrals: {pipeline.deferred_count}",
        "",
    ]
    for row in pipeline.report_rows:
        lines.append(f"## {row.get('batch')} - {row.get('name')}")
        status = row.get("status")
        lines.append(f"- Status: **{status}**")
        if row.get("topic_id") is not None:
            lines.append(f"- Stutosed topic id: `{row.get('topic_id')}` | pinned: `{row.get('pinned')}`")
        if row.get("pin_error"):
            lines.append(f"- Pin error: {row.get('pin_error')}")
        if "media" in row:
            lines.append(f"- Media discovered: {row.get('media')} (videos={row.get('videos', '-')}, docs={row.get('docs', '-')})")
        if row.get("bytes"):
            lines.append(f"- Source bytes: {human_size(int(row.get('bytes') or 0))}")
        if row.get("pone_skipped") is not None and status == "dry":
            lines.append(f"- Pone.rs skip (>1GiB videos): {row.get('pone_skipped')}")
        if "completed_files" in row:
            lines.append(f"- Complete files: {row.get('completed_files')}/{row.get('media')} | pending: {row.get('pending_files')}")
        if row.get("destinations"):
            lines.append("- Destinations:")
            for d, c in row["destinations"].items():
                lines.append(
                    f"  - {d}: ok={c.get('ok',0)} skipped={c.get('skipped',0)} deferred={c.get('deferred',0)} failed={c.get('failed',0)} pending={c.get('pending',0)}"
                )
        if row.get("notion"):
            n = row["notion"] or {}
            lines.append(
                f"- Notion: ok={n.get('ok')} page={n.get('page_url') or n.get('page_id')} updated={','.join(n.get('updated_hosts') or []) or 'none'}"
            )
        if row.get("notion_error"):
            lines.append(f"- Notion error: {row.get('notion_error')}")
        if row.get("error"):
            lines.append(f"- Error: {row.get('error')}")
        if row.get("first"):
            lines.append("- First filenames:")
            for f in row["first"]:
                lines.append(f"  - seq {f.get('seq')} msg {f.get('msg_id')}: `{f.get('filename')}`")
        lines.append("")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    logger.info("Report saved: %s", path)


async def run_cli(args: argparse.Namespace) -> int:
    # GitHub Actions sets unset optional secrets to empty strings; drop those so
    # values present in DOTENV_B64/.env can still be loaded for optional keys
    # (Notion, Abyss login, etc.).
    for _key, _val in list(os.environ.items()):
        if _val == "":
            os.environ.pop(_key, None)
    load_dotenv(ROOT / ".env")
    batches = select_batches(args.batches or os.getenv("REVISION_BATCHES", "all"))

    enabled = {
        "telegram": True,
        "byse": not args.skip_byse,
        "vidara": not args.skip_vidara,
        "abyss": not args.skip_abyss,
        "archive": not args.skip_archive,
        "pone": not args.skip_pone,
    }
    if not compute_revision_required(True, enabled) or not compute_revision_required(False, enabled):
        raise ConfigError("Kam se kam ek destination enabled hona chahiye (video aur PDF dono ke liye).")

    api_id_raw = _env_required("TG_API_ID")
    if not api_id_raw.isdigit():
        raise ConfigError("TG_API_ID numeric hona chahiye.")
    api_hash = _env_required("TG_API_HASH")
    backup_channel = int(
        (os.getenv("STUTOSED_BACKUP_CHANNEL_ID") or str(DEFAULT_STUTOSED_CHANNEL_ID)).strip()
    )

    state_path = Path(args.state_file or os.getenv("STATE_FILE") or DEFAULT_REVISION_STATE_FILE)
    if not state_path.is_absolute():
        state_path = ROOT / state_path

    # Topics-only mode needs only Telegram (no upload host credentials/state).
    if args.topics_only and not args.dry_run:
        client = build_client(int(api_id_raw), api_hash)
        try:
            await asyncio.wait_for(client.connect(), 90)
            if not await client.is_user_authorized():
                raise ConfigError("Telegram session authorized nahi hai (TG_STRING_SESSION / session file check karo).")
            me = await client.get_me()
            logger.info("Telegram user: @%s (%s)", getattr(me, "username", None), getattr(me, "id", None))
            tg_backup = StutosedBackupClient(
                client=client, backup_channel_id=backup_channel, logger=logging.getLogger("stutosed_backup")
            )
            if not await tg_backup.connect():
                raise ConfigError("Stutosed backup channel resolve nahi hua.")
            pipeline = RevisionBatchesPipeline(
                client,
                batches=batches,
                state=None,
                enabled=enabled,
                tg_backup=tg_backup,
                byse=None,
                vidara=None,
                abyss=None,
                archive=None,
                pone=None,
                http_session=None,
                tmp_root=ROOT,
                topics_only=True,
                time_budget_minutes=float(args.time_budget_minutes),
            )
            rc = await pipeline.run()
            write_revision_link_log(
                state_mgr.state,
                ROOT / "reports" / "revision_upload_links.md",
            )
            if args.report:
                rp = Path(args.report)
                if not rp.is_absolute():
                    rp = ROOT / rp
                write_report(rp, pipeline)
            return rc
        finally:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass

    # Dry-run: Telegram only, no state writes / no uploads / no host credentials needed.
    if args.dry_run:
        client = build_client(int(api_id_raw), api_hash)
        try:
            await asyncio.wait_for(client.connect(), 90)
            if not await client.is_user_authorized():
                raise ConfigError("Telegram session authorized nahi hai.")
            pipeline = RevisionBatchesPipeline(
                client,
                batches=batches,
                state=None,
                enabled=enabled,
                tg_backup=None,
                byse=None,
                vidara=None,
                abyss=None,
                archive=None,
                pone=None,
                http_session=None,
                tmp_root=ROOT,
                dry_run=True,
                time_budget_minutes=float(args.time_budget_minutes),
            )
            rc = await pipeline.run()
            if args.report:
                rp = Path(args.report)
                if not rp.is_absolute():
                    rp = ROOT / rp
                write_report(rp, pipeline)
            return rc
        finally:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass

    # Real upload run: validate state key + host credentials.
    state_key = (os.getenv("STATE_ENCRYPTION_KEY") or "").strip()
    state_plain = bool(args.state_plain)
    if not state_plain and not state_key:
        raise ConfigError(
            "STATE_ENCRYPTION_KEY missing hai. Public repo ke liye secret set karo:\n"
            "  python -c \"from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())\""
        )
    if not state_plain:
        try:
            from cryptography.fernet import Fernet
            Fernet(state_key.encode("utf-8"))
        except Exception as exc:
            raise ConfigError(f"STATE_ENCRYPTION_KEY valid Fernet key nahi hai: {exc}") from exc

    if enabled["byse"]:
        _env_required("BYSE_API_KEY")
    if enabled["vidara"]:
        _env_required("VIDARA_API_KEY")
    if enabled["abyss"]:
        _env_required("ABYSS_API_KEY")
    if enabled["archive"]:
        _env_required("ARCHIVE_ACCESS_KEY")
        _env_required("ARCHIVE_SECRET_KEY")

    client = build_client(int(api_id_raw), api_hash)
    tmp_base = Path(
        args.tmp_dir
        or os.getenv("KETTER_REVISION_TMP_DIR")
        or os.getenv("KETTER_TMP_DIR")
        or tempfile.gettempdir()
    )
    tmp_base.mkdir(parents=True, exist_ok=True)
    run_tmp = Path(tempfile.mkdtemp(prefix="revision_batches_", dir=str(tmp_base)))
    http_session = aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=180)
    )
    state_mgr: Optional[StateManager] = None
    try:
        await asyncio.wait_for(client.connect(), 90)
        if not await client.is_user_authorized():
            raise ConfigError("Telegram session authorized nahi hai (TG_STRING_SESSION / session file check karo).")
        me = await client.get_me()
        logger.info("Telegram user: @%s (%s)", getattr(me, "username", None), getattr(me, "id", None))

        tg_backup = StutosedBackupClient(
            client=client, backup_channel_id=backup_channel, logger=logging.getLogger("stutosed_backup")
        )
        if not await tg_backup.connect():
            raise ConfigError("Stutosed backup channel resolve nahi hua (session ko owner/admin/access hona chahiye).")

        byse = ByseClient(api_key=os.getenv("BYSE_API_KEY", ""), logger=logging.getLogger("byse")) if enabled["byse"] else None
        vidara = VidaraClient(api_key=os.getenv("VIDARA_API_KEY", ""), logger=logging.getLogger("vidara")) if enabled["vidara"] else None
        abyss = (
            AbyssClient(
                api_key=os.getenv("ABYSS_API_KEY", ""),
                bearer_token=(os.getenv("ABYSS_BEARER_TOKEN") or "").strip() or None,
                logger=logging.getLogger("abyss"),
            )
            if enabled["abyss"]
            else None
        )
        if abyss is not None:
            if not abyss.has_bearer and (os.getenv("ABYSS_EMAIL") or "").strip() and (os.getenv("ABYSS_PASSWORD") or ""):
                ok_login = await asyncio.to_thread(
                    abyss.login,
                    (os.getenv("ABYSS_EMAIL") or "").strip(),
                    os.getenv("ABYSS_PASSWORD") or "",
                )
                if not ok_login:
                    logger.warning("Abyss login failed; ABYSS_BEARER_TOKEN check karo.")
            if not abyss.has_bearer:
                raise ConfigError(
                    "Abyss exact-folder organization ke liye ABYSS_BEARER_TOKEN ya working ABYSS_EMAIL/ABYSS_PASSWORD chahiye."
                )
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

        notion: Optional[NotionSyncClient] = None
        if not args.skip_notion:
            try:
                notion = NotionSyncClient.from_env(session=http_session, logger=logging.getLogger("notion_sync"))
                if notion is None:
                    logger.info("Notion sync skipped: NOTION_TOKEN / NOTION_DATABASE_URL configure nahi hai.")
            except Exception as exc:
                logger.warning("Notion config invalid; sync skip: %s", exc)
                notion = None

        state_mgr = StateManager(
            client,
            state_path,
            state_key,
            state_plain=state_plain,
            sync_telegram=not args.no_telegram_state,
            logger_obj=logging.getLogger("state"),
            tg_marker=REVISION_STATE_MARKER,
            tg_filename=REVISION_STATE_FILENAME,
        )
        await state_mgr.load()
        logger.info(
            "Loaded revision state: %d known batch(es) from %s",
            len(state_mgr.state.get("targets") or {}),
            state_path,
        )

        pipeline = RevisionBatchesPipeline(
            client,
            batches=batches,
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
            time_budget_minutes=float(args.time_budget_minutes),
            notion=notion,
        )
        rc = await pipeline.run()
        if args.report:
            rp = Path(args.report)
            if not rp.is_absolute():
                rp = ROOT / rp
            write_report(rp, pipeline)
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
        try:
            if client.is_connected():
                await client.disconnect()
        except Exception:
            pass
        shutil.rmtree(run_tmp, ignore_errors=True)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Upload five L1 revision batches to Stutosed backup topics + Byse/Vidara/Abyss/Archive/Pone.rs."
    )
    p.add_argument("--batches", default="", help="all or comma-separated: CS, ME, CE, EE, ECE")
    p.add_argument("--state-file", default="", help=f"Encrypted state path (default: {DEFAULT_REVISION_STATE_FILE})")
    p.add_argument("--report", default="", help="Optional markdown report output path")
    p.add_argument("--dry-run", action="store_true", help="Fetch source metadata and show plan only")
    p.add_argument("--topics-only", action="store_true", help="Only create/reuse and pin Stutosed topics")
    p.add_argument("--force", action="store_true", help="Reupload even if state says already done")
    p.add_argument("--state-plain", action="store_true", help="Plain JSON state (local/private only)")
    p.add_argument("--no-telegram-state", action="store_true", help="Disable Telegram Saved Messages state sync")
    p.add_argument("--skip-notion", action="store_true", help="Disable Notion row update")
    p.add_argument("--skip-byse", action="store_true")
    p.add_argument("--skip-vidara", action="store_true")
    p.add_argument("--skip-abyss", action="store_true")
    p.add_argument("--skip-archive", action="store_true")
    p.add_argument("--skip-pone", action="store_true")
    p.add_argument(
        "--time-budget-minutes",
        type=float,
        default=float(os.getenv("TIME_BUDGET_MINUTES", "300") or "300"),
    )
    p.add_argument("--tmp-dir", default="", help="Ephemeral temp working directory base")
    return p


def main() -> int:
    setup_logging()
    args = build_parser().parse_args()
    if args.tmp_dir:
        os.environ["KETTER_REVISION_TMP_DIR"] = args.tmp_dir
    try:
        return asyncio.run(run_cli(args))
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Cancelled.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
