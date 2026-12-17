"""Telegram backup uploader (Sanumo Base) + @Filetosed_bot link generator."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from pathlib import Path
from typing import Callable, Optional

try:
    from telethon import TelegramClient, errors
    from telethon.tl.types import DocumentAttributeFilename
    HAS_TELETHON = True
except ImportError:
    TelegramClient = None  # type: ignore[assignment,misc]
    errors = None  # type: ignore[assignment]
    DocumentAttributeFilename = None  # type: ignore[assignment,misc]
    HAS_TELETHON = False

try:
    from FastTelethonhelper import upload_file as fast_upload_file
    HAS_FAST_UPLOAD = True
except ImportError:
    HAS_FAST_UPLOAD = False


def build_telegram_caption(
    *,
    batch_name: str,
    subject: str,
    title: str,
    filename: str,
    size_str: str,
    media_type: str,
    abyss_url: str = "",
    archive_url: str = "",
    catbox_url: str = "",
    filestore_url: str = "",
) -> str:
    """Build a clean Telegram caption within Telegram's 1024-character limit."""
    badge = "🎥 Video" if media_type == "video" else "📄 PDF"
    lines = [
        f"{badge} | **{batch_name}**",
        f"**Folder:** `{subject}`",
        f"**Title:** {title}",
        f"**File:** `{filename}` ({size_str})",
    ]
    if abyss_url:
        lines.append(f"**Abyss:** {abyss_url}")
    if archive_url:
        lines.append(f"**Archive:** {archive_url}")
    if catbox_url:
        lines.append(f"**Catbox:** {catbox_url}")
    if filestore_url:
        lines.append(f"**Filetosed:** {filestore_url}")

    caption = "\n".join(lines)
    return caption[:1020]


class TelegramBackupClient:
    """Uploads remaining lectures/PDFs to a Telegram backup channel and generates @Filetosed_bot links."""

    def __init__(
        self,
        session_path: Path,
        api_id: int,
        api_hash: str,
        backup_channel_id: int = -1002621281153,
        filestore_bot: str = "Filetosed_bot",
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.session_path = Path(session_path)
        self.api_id = api_id
        self.api_hash = api_hash.strip()
        self.backup_channel_id = int(backup_channel_id)
        self.filestore_bot_name = filestore_bot.lstrip("@").strip()
        self.logger = logger or logging.getLogger(__name__)
        self._client: Optional[TelegramClient] = None
        self._channel_entity = None
        self._bot_entity = None
        self._upload_lock = asyncio.Lock()
        self._bot_lock = asyncio.Lock()

    @property
    def is_configured(self) -> bool:
        return bool(
            HAS_TELETHON
            and self.api_id
            and self.api_hash
            and self.backup_channel_id
            and self.session_path.with_suffix(".session").exists()
        )

    @property
    def client(self) -> Optional[TelegramClient]:
        return self._client

    async def connect(self) -> bool:
        """Connect to Telegram and resolve backup channel + @Filetosed_bot."""
        if not self.is_configured:
            return False
        if self._client and self._client.is_connected():
            return True

        session_stem = str(self.session_path.with_suffix(""))
        self._client = TelegramClient(session_stem, self.api_id, self.api_hash)
        await self._client.connect()
        if not await self._client.is_user_authorized():
            self.logger.warning("Telegram session '%s' is not authorized.", self.session_path)
            await self.close()
            return False

        self._channel_entity = await self._client.get_entity(self.backup_channel_id)
        self._bot_entity = await self._client.get_entity(self.filestore_bot_name)
        ch_title = getattr(self._channel_entity, "title", str(self.backup_channel_id))
        self.logger.info(
            "Connected to Telegram Backup '%s' (%s) + @%s",
            ch_title,
            self.backup_channel_id,
            self.filestore_bot_name,
        )
        return True

    async def close(self) -> None:
        if self._client:
            try:
                await self._client.disconnect()
            except Exception:
                pass
            self._client = None

    async def _generate_filetosed_link(self, msg, timeout: int = 30) -> str:
        """Forward an uploaded message to @Filetosed_bot via /genlink and capture its start link."""
        if not self._client or not self._bot_entity:
            return ""

        async with self._bot_lock:
            recent = await self._client.get_messages(self._bot_entity, limit=1)
            last_id = recent[0].id if recent else 0

            cmd_msg = await self._client.send_message(self._bot_entity, "/genlink")
            last_id = max(last_id, cmd_msg.id)

            t0 = time.monotonic()
            prompt_ok = False
            while time.monotonic() - t0 < 12:
                await asyncio.sleep(0.35)
                replies = await self._client.get_messages(self._bot_entity, min_id=last_id, limit=5)
                for m in reversed(replies):
                    if not getattr(m, "out", False):
                        last_id = max(last_id, m.id)
                        txt = (m.raw_text or "").lower()
                        if "send me" in txt or "store" in txt:
                            prompt_ok = True
                            break
                if prompt_ok:
                    break

            if not prompt_ok:
                return ""

            fwd = await self._client.forward_messages(self._bot_entity, msg)
            if hasattr(fwd, "id"):
                last_id = max(last_id, fwd.id)

            btn_msg = None
            t1 = time.monotonic()
            while time.monotonic() - t1 < timeout:
                await asyncio.sleep(0.4)
                replies = await self._client.get_messages(self._bot_entity, min_id=last_id, limit=6)
                for m in reversed(replies):
                    if not getattr(m, "out", False) and m.reply_markup and hasattr(m.reply_markup, "rows"):
                        btn_msg = m
                        break
                if btn_msg:
                    break

            if not btn_msg:
                try:
                    await self._client.send_message(self._bot_entity, "/cancel")
                except Exception:
                    pass
                return ""

            try:
                await btn_msg.click(0, 0)
            except Exception:
                try:
                    await btn_msg.click(1, 1)
                except Exception:
                    pass
                return ""

            t2 = time.monotonic()
            while time.monotonic() - t2 < 15:
                await asyncio.sleep(0.4)
                updated = await self._client.get_messages(self._bot_entity, ids=btn_msg.id)
                candidates = [updated] if updated else []
                newer = await self._client.get_messages(self._bot_entity, min_id=btn_msg.id, limit=4)
                for nm in reversed(newer):
                    if not getattr(nm, "out", False):
                        candidates.append(nm)

                for cand in candidates:
                    raw = getattr(cand, "raw_text", None) or getattr(cand, "text", None) or ""
                    m_url = re.search(r'https?://t\.me/[A-Za-z0-9_]+\?start=[^\s<>")\]]+', raw)
                    if m_url:
                        return m_url.group(0).strip("`.,")

            return ""

    async def upload_and_get_link(
        self,
        file_path: Path,
        *,
        caption: str,
        is_video: bool,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
    ) -> tuple[bool, str, str, Optional[str]]:
        """
        Upload file to backup channel with caption, then generate @Filetosed_bot link.
        Returns (success, filestore_url, backup_msg_url, error).
        """
        if not self._client or not self._channel_entity:
            ok = await self.connect()
            if not ok or not self._client or not self._channel_entity:
                return False, "", "", "Telegram client not connected/authorized"

        file_size = os.path.getsize(file_path)
        fname = file_path.name
        last_err = "Unknown Telegram upload error"

        for attempt in range(1, max_retries + 1):
            try:
                async with self._upload_lock:
                    if HAS_FAST_UPLOAD:
                        with open(file_path, "rb") as fp:
                            input_file = await fast_upload_file(
                                client=self._client,
                                file=fp,
                                name=fname,
                                progress_callback=progress_cb,
                            )
                        msg = await self._client.send_file(
                            self._channel_entity,
                            file=input_file,
                            caption=caption,
                            supports_streaming=is_video,
                            attributes=[DocumentAttributeFilename(fname)],
                            force_document=not is_video,
                        )
                    else:
                        msg = await self._client.send_file(
                            self._channel_entity,
                            file=str(file_path),
                            caption=caption,
                            supports_streaming=is_video,
                            force_document=not is_video,
                            part_size_kb=512,
                            progress_callback=progress_cb,
                        )

                if progress_cb:
                    progress_cb(file_size, file_size)

                chan_num = str(self.backup_channel_id).replace("-100", "")
                backup_url = f"https://t.me/c/{chan_num}/{msg.id}"

                filestore_url = await self._generate_filetosed_link(msg)
                if not filestore_url:
                    return False, "", backup_url, "Filetosed_bot did not return a link"

                # Append Filetosed link to the backup channel caption
                try:
                    updated_cap = f"{caption}\n**Filetosed:** {filestore_url}"[:1020]
                    await msg.edit(updated_cap)
                except Exception:
                    pass

                return True, filestore_url, backup_url, None

            except errors.FloodWaitError as fwe:
                wait_s = fwe.seconds + 3
                last_err = f"Telegram FloodWait ({wait_s}s)"
                self.logger.warning("%s for %s (%d/%d)", last_err, fname, attempt, max_retries)
                await asyncio.sleep(wait_s)
            except Exception as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("Telegram upload error for %s: %s (%d/%d)", fname, last_err, attempt, max_retries)
                if attempt < max_retries:
                    if progress_cb:
                        progress_cb(0, file_size)
                    await asyncio.sleep(3.0 * attempt)

        return False, "", "", last_err
