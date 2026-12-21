"""Upload files to the Telegram backup channel (Sanumo Base) only.

No @Filetosed_bot link generation / forwarding is performed here.
"""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from typing import Callable, Optional

from telethon import TelegramClient, errors
from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

try:
    from FastTelethonhelper import upload_file as fast_upload_file
    HAS_FAST_UPLOAD = True
except ImportError:
    HAS_FAST_UPLOAD = False

DEFAULT_BACKUP_CHANNEL_ID = -1002621281153  # Sanumo Base


def build_media_attributes(
    filename: str,
    *,
    is_video: bool,
    duration: float = 0,
    width: int = 0,
    height: int = 0,
) -> list:
    """Build explicit Telegram document attributes so videos stay playable/streamable."""
    attrs = [DocumentAttributeFilename(filename)]
    if is_video:
        attrs.append(
            DocumentAttributeVideo(
                duration=float(duration or 0),
                w=max(1, int(width or 1)),
                h=max(1, int(height or 1)),
                supports_streaming=True,
            )
        )
    return attrs


class SanumoBaseClient:
    """Uploads media to Sanumo Base channel and returns the channel message URL."""

    def __init__(
        self,
        client: TelegramClient,
        backup_channel_id: int = DEFAULT_BACKUP_CHANNEL_ID,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.client = client
        self.backup_channel_id = int(backup_channel_id)
        self.logger = logger or logging.getLogger("sanumo_base")
        self._channel_entity = None
        self._upload_lock = asyncio.Lock()

    @property
    def channel_title(self) -> str:
        return getattr(self._channel_entity, "title", str(self.backup_channel_id))

    async def connect(self) -> bool:
        if self._channel_entity is not None:
            return True
        try:
            self._channel_entity = await self.client.get_entity(self.backup_channel_id)
        except Exception as exc:
            self.logger.debug("Direct Sanumo Base resolve failed: %s", exc)
            async for dialog in self.client.iter_dialogs(limit=None):
                ent = dialog.entity
                if getattr(ent, "id", None) == self.backup_channel_id:
                    self._channel_entity = ent
                    break
                try:
                    from telethon import utils
                    if utils.get_peer_id(ent) == self.backup_channel_id:
                        self._channel_entity = ent
                        break
                except Exception:
                    continue
        if self._channel_entity is None:
            self.logger.error("Sanumo Base channel (%s) resolve nahi hua.", self.backup_channel_id)
            return False
        self.logger.info(
            "Telegram backup ready: '%s' (%s) — Filetosed disabled",
            self.channel_title,
            self.backup_channel_id,
        )
        return True

    async def close(self) -> None:
        """Shared Telegram client is owned by the pipeline caller; nothing to disconnect."""
        return None

    async def upload_file(
        self,
        file_path: Path,
        *,
        caption: str,
        is_video: bool,
        mime_type: str = "",
        video_duration: float = 0,
        video_width: int = 0,
        video_height: int = 0,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
    ) -> tuple[bool, str, Optional[str]]:
        """Upload ``file_path`` to Sanumo Base. Returns (ok, backup_url, error)."""
        if not await self.connect():
            return False, "", "Sanumo Base channel resolve nahi hua"

        file_path = Path(file_path)
        file_size = os.path.getsize(file_path)
        fname = file_path.name
        last_err = "Unknown Telegram upload error"
        attrs = build_media_attributes(
            fname,
            is_video=is_video,
            duration=video_duration,
            width=video_width,
            height=video_height,
        )
        send_opts = dict(
            caption=caption,
            supports_streaming=is_video,
            force_document=not is_video,
            attributes=attrs,
            mime_type=mime_type or None,
        )

        for attempt in range(1, max_retries + 1):
            try:
                async with self._upload_lock:
                    if HAS_FAST_UPLOAD:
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
                    else:
                        msg = await self.client.send_file(
                            self._channel_entity,
                            file=str(file_path),
                            part_size_kb=512,
                            progress_callback=progress_cb,
                            **send_opts,
                        )

                if progress_cb:
                    progress_cb(file_size, file_size)
                chan_num = str(self.backup_channel_id).replace("-100", "")
                backup_url = f"https://t.me/c/{chan_num}/{msg.id}"
                return True, backup_url, None

            except errors.FloodWaitError as fwe:
                wait_s = int(getattr(fwe, "seconds", 3)) + 3
                last_err = f"Telegram FloodWait ({wait_s}s)"
                self.logger.warning("%s for %s (%d/%d)", last_err, fname, attempt, max_retries)
                await asyncio.sleep(wait_s)
            except Exception as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning(
                    "Sanumo Base upload error for %s: %s (%d/%d)",
                    fname, last_err, attempt, max_retries,
                )
                if attempt < max_retries:
                    if progress_cb:
                        progress_cb(0, file_size)
                    await asyncio.sleep(3.0 * attempt)

        return False, "", last_err
