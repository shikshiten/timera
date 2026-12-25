"""Telegram Stutosed backup uploader with forum topic + video thumbnail support.

Stutosed backup (-1005905232045) is a forum supergroup.  This client:
  - creates/reuses one topic per batch,
  - pins that topic (so batches are easy to find in the topic bar),
  - posts files into the topic in the caller-provided order,
  - generates a real JPEG thumbnail for videos so Telegram does not show a
    black preview frame.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any, Callable, Optional

from telethon import TelegramClient, errors, utils
from telethon.tl.functions.messages import (
    CreateForumTopicRequest,
    GetForumTopicsRequest,
    UpdatePinnedForumTopicRequest,
)
from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

from sanumo_base_client import build_media_attributes

try:
    from FastTelethonhelper import upload_file as fast_upload_file

    HAS_FAST_UPLOAD = True
except ImportError:
    HAS_FAST_UPLOAD = False

DEFAULT_STUTOSED_CHANNEL_ID = -1005905232045  # Stutosed backup (forum)
TOPIC_TITLE_MAX_LEN = 128


def _probe_duration_seconds(file_path: Path) -> float:
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return 0.0
    try:
        proc = subprocess.run(
            [
                ffprobe,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(file_path),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        return max(0.0, float((proc.stdout or "0").strip() or 0.0))
    except Exception:
        return 0.0


def generate_video_thumbnail(
    file_path: Path,
    *,
    duration: float = 0.0,
    output_dir: Optional[Path] = None,
    width: int = 320,
) -> Optional[Path]:
    """Generate a small JPEG frame for Telegram video previews.

    Returns the thumbnail path on success, or None when ffmpeg is unavailable
    or frame extraction fails.  The caller uploads the JPEG via send_file(thumb=).
    """
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None
    file_path = Path(file_path)
    if not file_path.exists():
        return None
    out_dir = Path(output_dir) if output_dir else file_path.parent
    out_dir.mkdir(parents=True, exist_ok=True)
    safe_stem = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in file_path.stem)[:50]
    thumb_path = out_dir / f".tg_thumb_{safe_stem}.jpg"

    dur = float(duration or 0.0)
    if dur <= 0:
        dur = _probe_duration_seconds(file_path)

    if dur > 2:
        seek = min(max(dur * 0.1, 1.0), 30.0)
        seek = min(seek, max(0.0, dur - 0.2))
    else:
        seek = 0.0
    candidates = [seek] if seek <= 0 else [seek, 0.0]

    for pos in candidates:
        cmd = [ffmpeg, "-y", "-loglevel", "error"]
        if pos > 0:
            cmd.extend(["-ss", f"{pos:.2f}"])
        cmd.extend(
            [
                "-i",
                str(file_path),
                "-frames:v",
                "1",
                "-vf",
                f"scale='min({int(width)},iw)':-2",
                "-q:v",
                "4",
                str(thumb_path),
            ]
        )
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        except Exception:
            continue
        try:
            if proc.returncode == 0 and thumb_path.exists() and thumb_path.stat().st_size > 0:
                return thumb_path
        except OSError:
            continue
    try:
        thumb_path.unlink(missing_ok=True)
    except OSError:
        pass
    return None


class StutosedBackupClient:
    """Uploads media into Stutosed backup forum topics and returns message URLs."""

    def __init__(
        self,
        client: TelegramClient,
        backup_channel_id: int = DEFAULT_STUTOSED_CHANNEL_ID,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.client = client
        self.backup_channel_id = int(backup_channel_id)
        self.logger = logger or logging.getLogger("stutosed_backup")
        self._channel_entity = None
        self._topics_cache: dict[str, int] = {}
        self._upload_lock = asyncio.Lock()

    @property
    def channel_title(self) -> str:
        return getattr(self._channel_entity, "title", str(self.backup_channel_id))

    async def _with_flood(self, fn: Callable[[], object], attempts: int = 4):
        for attempt in range(attempts):
            try:
                return await fn()
            except errors.FloodWaitError as exc:
                if attempt == attempts - 1:
                    raise
                wait_s = int(getattr(exc, "seconds", 5) or 5) + 2
                self.logger.warning("Stutosed FloodWait %ss; retrying...", wait_s)
                await asyncio.sleep(wait_s)

    async def connect(self) -> bool:
        if self._channel_entity is not None:
            return True
        try:
            self._channel_entity = await self._with_flood(
                lambda: self.client.get_entity(self.backup_channel_id)
            )
        except Exception as exc:
            self.logger.debug("Direct Stutosed resolve failed: %s", exc)
            async for dialog in self.client.iter_dialogs(limit=None):
                ent = dialog.entity
                try:
                    if utils.get_peer_id(ent) == self.backup_channel_id:
                        self._channel_entity = ent
                        break
                except Exception:
                    continue
        if self._channel_entity is None:
            self.logger.error("Stutosed backup (%s) resolve nahi hua.", self.backup_channel_id)
            return False
        return True

    async def close(self) -> None:
        # Shared Telegram client is owned by the pipeline caller.
        return None

    async def list_topics(self, *, refresh: bool = True) -> list:
        """Return raw Telethon ForumTopic objects, or raise on API failure.

        Raising is important: callers must not mistake a transient list failure
        for "topic does not exist" and create a duplicate topic.
        """
        if not await self.connect():
            raise RuntimeError("Stutosed backup resolve nahi hua")
        if not refresh and getattr(self, "_topic_objects", None) is not None:
            return list(self._topic_objects)
        topics: list = []
        seen_ids: set[int] = set()
        offset_topic = 0
        try:
            for _page in range(20):
                res = await self._with_flood(
                    lambda: self.client(
                        GetForumTopicsRequest(
                            peer=self._channel_entity,
                            offset_date=None,
                            offset_id=0,
                            offset_topic=offset_topic,
                            limit=100,
                        )
                    )
                )
                page_topics = list(getattr(res, "topics", []) or [])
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
        except Exception as exc:
            self.logger.warning("Stutosed topics list failed: %s", exc)
            raise RuntimeError(f"Stutosed topics list failed: {exc}") from exc
        self._topic_objects = topics
        self._topics_cache = {
            str(getattr(t, "title", "") or "").strip().casefold(): int(t.id)
            for t in topics
            if getattr(t, "id", None)
        }
        return topics

    async def _pin_topic(self, topic_id: int) -> tuple[bool, Optional[str]]:
        try:
            await self._with_flood(
                lambda: self.client(
                    UpdatePinnedForumTopicRequest(
                        peer=self._channel_entity,
                        topic_id=int(topic_id),
                        pinned=True,
                    )
                )
            )
        except Exception as exc:
            # Verify the current topic state first; maybe it was already pinned.
            try:
                topics = await self.list_topics(refresh=True)
            except Exception as list_exc:
                return False, f"{type(exc).__name__}: {exc}; list failed: {list_exc}"[:250]
            for t in topics:
                if int(getattr(t, "id", 0) or 0) == int(topic_id):
                    if bool(getattr(t, "pinned", False)):
                        return True, None
                    break
            return False, f"{type(exc).__name__}: {exc}"[:250]
        # Refresh cache and confirm pinned flag when Telegram returns it.
        try:
            topics = await self.list_topics(refresh=True)
        except Exception:
            return True, None  # API accepted; listing transiently failed
        for t in topics:
            if int(getattr(t, "id", 0) or 0) == int(topic_id):
                if bool(getattr(t, "pinned", False)):
                    return True, None
                # Some layers omit/limit this flag; treat accepted API call as success.
                return True, None
        return True, None

    async def ensure_topic(
        self, title: str, *, pin: bool = True
    ) -> tuple[bool, Optional[int], bool, Optional[str]]:
        """Find or create a forum topic by exact title and pin it.

        Returns (ok, topic_id, pinned, error).
        """
        if not await self.connect():
            return False, None, False, "Stutosed backup resolve nahi hua"
        clean = " ".join((title or "").split()).strip()[:TOPIC_TITLE_MAX_LEN]
        if not clean:
            return False, None, False, "Topic title khaali hai"
        key = clean.casefold()
        try:
            topics = await self.list_topics(refresh=True)
        except Exception as exc:
            return False, None, False, f"Topics list failed: {exc}"[:250]
        topic_obj = None
        for t in topics:
            if str(getattr(t, "title", "") or "").strip().casefold() == key:
                topic_obj = t
                break

        if topic_obj is None:
            try:
                upd = await self._with_flood(
                    lambda: self.client(
                        CreateForumTopicRequest(peer=self._channel_entity, title=clean)
                    )
                )
            except Exception as exc:
                return False, None, False, f"Topic create failed: {type(exc).__name__}: {exc}"[:250]
            topic_id: Optional[int] = None
            for u in getattr(upd, "updates", []) or []:
                mo = getattr(u, "message", None)
                if mo is not None and getattr(mo, "id", None):
                    topic_id = int(mo.id)
                    break
            for _attempt in range(3):
                try:
                    topics = await self.list_topics(refresh=True)
                except Exception as exc:
                    return (
                        False,
                        topic_id,
                        False,
                        f"Topic create hua par list refresh fail: {exc}"[:250],
                    )
                for t in topics:
                    if int(getattr(t, "id", 0) or 0) == int(topic_id or 0):
                        topic_obj = t
                        break
                    if str(getattr(t, "title", "") or "").strip().casefold() == key:
                        topic_obj = t
                        break
                if topic_obj is not None:
                    break
                await asyncio.sleep(1.5)
            if topic_obj is None:
                return False, topic_id, False, "Topic create hua par topics list me nahi mila"
            self.logger.info(
                "Created Stutosed topic '%s' (topic_id=%s)", clean, getattr(topic_obj, "id", None)
            )
            await asyncio.sleep(1.0)

        topic_id = int(getattr(topic_obj, "id", 0) or 0)
        if not topic_id:
            return False, None, False, "Topic ID nahi mila"
        self._topics_cache[key] = topic_id

        already_pinned = bool(getattr(topic_obj, "pinned", False))
        if not pin:
            return True, topic_id, already_pinned, None
        if already_pinned:
            return True, topic_id, True, None
        pinned, pin_err = await self._pin_topic(topic_id)
        if pinned:
            self.logger.info("Pinned Stutosed topic '%s' (topic_id=%s)", clean, topic_id)
        else:
            self.logger.warning("Stutosed topic '%s' pin failed: %s", clean, pin_err)
        return True, topic_id, pinned, (None if pinned else pin_err)

    def message_url(self, message_id: int) -> str:
        chan_num = str(self.backup_channel_id).replace("-100", "")
        return f"https://t.me/c/{chan_num}/{int(message_id)}"

    async def upload_file(
        self,
        file_path: Path,
        *,
        caption: str,
        caption_entities: Optional[list[Any]] = None,
        topic_id: int,
        is_video: bool,
        mime_type: str = "",
        video_duration: float = 0,
        video_width: int = 0,
        video_height: int = 0,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 4,
    ) -> tuple[bool, str, Optional[str]]:
        """Upload one file into a Stutosed forum topic.

        Returns (ok, backup_url, error).  Video uploads get an ffmpeg-generated
        JPEG thumbnail so Telegram previews are not black.
        """
        if not await self.connect():
            return False, "", "Stutosed backup resolve nahi hua"
        file_path = Path(file_path)
        if not file_path.exists():
            return False, "", f"File not found: {file_path}"
        fname = file_path.name
        file_size = os.path.getsize(file_path)
        attrs = build_media_attributes(
            fname,
            is_video=is_video,
            duration=video_duration,
            width=video_width,
            height=video_height,
        )
        if not any(isinstance(a, DocumentAttributeFilename) for a in attrs):
            attrs.insert(0, DocumentAttributeFilename(fname))
        thumb_path: Optional[Path] = None
        if is_video:
            thumb_path = generate_video_thumbnail(
                file_path,
                duration=video_duration,
                output_dir=file_path.parent,
            )
            if not thumb_path:
                self.logger.warning("Video thumbnail generate nahi hua: %s", fname)

        send_opts: dict = dict(
            caption=caption or "",
            formatting_entities=caption_entities,
            parse_mode=None,
            supports_streaming=is_video,
            force_document=not is_video,
            attributes=attrs,
            mime_type=mime_type or None,
            reply_to=int(topic_id),
        )
        if thumb_path is not None:
            send_opts["thumb"] = str(thumb_path)

        last_err = "Unknown Telegram upload error"
        try:
            for attempt in range(1, max_retries + 1):
                try:
                    async with self._upload_lock:
                        msg = None
                        if HAS_FAST_UPLOAD:
                            try:
                                with open(file_path, "rb") as fp:
                                    input_file = await fast_upload_file(
                                        client=self.client,
                                        file=fp,
                                        name=fname,
                                        progress_callback=progress_cb,
                                    )
                                msg = await self.client.send_file(
                                    self._channel_entity,
                                    file=input_file,
                                    **send_opts,
                                )
                            except errors.FloodWaitError:
                                raise
                            except Exception as fast_exc:
                                # Do not lose the attempt if the optional
                                # accelerator breaks on a newer Telethon; use
                                # Telethon's native uploader immediately.
                                last_err = str(fast_exc) or fast_exc.__class__.__name__
                                self.logger.warning(
                                    "FastTelethon upload failed for %s (%s); native Telethon fallback",
                                    fname,
                                    last_err,
                                )
                                msg = None
                        if msg is None:
                            msg = await self.client.send_file(
                                self._channel_entity,
                                file=str(file_path),
                                progress_callback=progress_cb,
                                **send_opts,
                            )
                    if progress_cb:
                        progress_cb(file_size, file_size)
                    return True, self.message_url(msg.id), None
                except errors.FloodWaitError as fwe:
                    wait_s = int(getattr(fwe, "seconds", 5) or 5) + 3
                    last_err = f"Telegram FloodWait ({wait_s}s)"
                    self.logger.warning("%s for %s (%d/%d)", last_err, fname, attempt, max_retries)
                    if attempt < max_retries:
                        await asyncio.sleep(wait_s)
                except Exception as exc:
                    last_err = str(exc) or exc.__class__.__name__
                    self.logger.warning(
                        "Stutosed upload error for %s: %s (%d/%d)",
                        fname,
                        last_err,
                        attempt,
                        max_retries,
                    )
                    if attempt < max_retries:
                        await asyncio.sleep(3.0 * attempt)
        finally:
            if thumb_path is not None:
                try:
                    thumb_path.unlink(missing_ok=True)
                except OSError:
                    pass
        return False, "", last_err
