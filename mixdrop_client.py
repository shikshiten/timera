"""Streaming upload client for MixDrop (https://mixdrop.ag/api)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any, Callable, Optional

import aiohttp


class MixDropClient:
    """Uploads videos to MixDrop with automatic folder creation and live progress."""

    API_BASE = "https://api.mixdrop.ag"
    UPLOAD_URL = "https://ul.mixdrop.ag/api"

    def __init__(
        self,
        email: str,
        api_key: str,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.email = email.strip()
        self.api_key = api_key.strip()
        self.logger = logger or logging.getLogger(__name__)
        self._folder_cache: dict[str, str] = {}
        self._folder_lock = asyncio.Lock()

    @property
    def is_configured(self) -> bool:
        return bool(self.email and self.api_key)

    async def get_or_create_folder(self, session: aiohttp.ClientSession, folder_name: str) -> Optional[str]:
        clean = folder_name.strip()
        if not clean:
            return None
        async with self._folder_lock:
            if clean in self._folder_cache:
                return self._folder_cache[clean]
            try:
                async with session.get(
                    f"{self.API_BASE}/folderlist",
                    params={"email": self.email, "key": self.api_key},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(await resp.text())
                        res = data.get("result")
                        folders = res.get("folders", []) if isinstance(res, dict) else []
                        for f in folders:
                            if str(f.get("title") or "").strip().lower() == clean.lower():
                                fid = str(f.get("id") or "").strip()
                                if fid:
                                    self._folder_cache[clean] = fid
                                    return fid
            except Exception as exc:
                self.logger.warning("MixDrop /folderlist error: %s", exc)

            try:
                async with session.get(
                    f"{self.API_BASE}/foldercreate",
                    params={"email": self.email, "key": self.api_key, "title": clean},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(await resp.text())
                        fid = str((data.get("result") or {}).get("id") or "").strip()
                        if fid:
                            self._folder_cache[clean] = fid
                            self.logger.info("Created MixDrop folder '%s' (id=%s)", clean, fid)
                            return fid
            except Exception as exc:
                self.logger.warning("MixDrop /foldercreate error: %s", exc)
            return None

    async def upload_file(
        self,
        file_path: Path,
        *,
        folder_name: str = "",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        if not self.is_configured:
            return False, None, "MIXDROP_EMAIL / MIXDROP_API_KEY not configured"
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        file_size = os.path.getsize(file_path)
        last_err = "Unknown MixDrop error"

        for attempt in range(1, max_retries + 1):
            own_session = session is None
            timeout = aiohttp.ClientTimeout(total=7200, sock_connect=30, sock_read=180)
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                fld_id = await self.get_or_create_folder(active_session, folder_name) if folder_name else None
                with open(file_path, "rb") as fp:
                    form = aiohttp.FormData(quote_fields=False)
                    form.add_field("email", self.email)
                    form.add_field("key", self.api_key)
                    if fld_id:
                        form.add_field("folder", fld_id)
                    safe_upload_name = file_path.name.replace(";", "_").replace('"', "_")
                    form.add_field("file", fp, filename=safe_upload_name, content_type="video/mp4")

                    stop_poll = asyncio.Event()

                    async def poll_progress() -> None:
                        while not stop_poll.is_set():
                            try:
                                if progress_cb:
                                    progress_cb(min(file_size, fp.tell()), file_size)
                            except Exception:
                                pass
                            await asyncio.sleep(0.5)

                    poll_task = asyncio.create_task(poll_progress())
                    try:
                        async with active_session.post(self.UPLOAD_URL, data=form, timeout=timeout) as resp:
                            txt = await resp.text()
                    finally:
                        stop_poll.set()
                        await poll_task

                    if resp.status != 200:
                        last_err = f"MixDrop HTTP {resp.status}: {txt[:200]}"
                        continue
                    data: dict[str, Any] = json.loads(txt)
                    if data.get("success") and isinstance(data.get("result"), dict):
                        res = data["result"]
                        url = str(res.get("embedurl") or res.get("url") or "").strip()
                        if not url and res.get("fileref"):
                            url = f"https://mixdrop.ag/e/{res['fileref']}"
                        if url:
                            if progress_cb:
                                progress_cb(file_size, file_size)
                            return True, url, None
                    last_err = f"MixDrop upload failed: {txt[:200]}"
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("MixDrop error for %s: %s (%d/%d)", file_path.name, last_err, attempt, max_retries)
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err
