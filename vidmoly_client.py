"""Streaming upload client for Vidmoly (https://vidmoly.me/api)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any, Callable, Optional

import aiohttp


class VidmolyClient:
    """Uploads videos to Vidmoly.me with automatic folder creation and move."""

    API_BASE = "https://vidmoly.me/api"

    def __init__(
        self,
        api_key: str,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.api_key = api_key.strip()
        self.logger = logger or logging.getLogger(__name__)
        self._folder_cache: dict[str, str] = {}
        self._folder_lock = asyncio.Lock()

    @property
    def is_configured(self) -> bool:
        return bool(self.api_key)

    async def get_or_create_folder(self, session: aiohttp.ClientSession, folder_name: str) -> Optional[str]:
        clean = folder_name.strip()
        if not clean:
            return None
        async with self._folder_lock:
            if clean in self._folder_cache:
                return self._folder_cache[clean]
            try:
                async with session.get(
                    f"{self.API_BASE}/folder/list",
                    params={"key": self.api_key},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(await resp.text())
                        folders = (data.get("result") or {}).get("folders") or []
                        for f in folders:
                            if str(f.get("name") or "").strip().lower() == clean.lower():
                                fid = str(f.get("fld_id") or "").strip()
                                if fid:
                                    self._folder_cache[clean] = fid
                                    return fid
            except Exception as exc:
                self.logger.warning("Vidmoly /folder/list error: %s", exc)

            try:
                async with session.get(
                    f"{self.API_BASE}/folder/create",
                    params={"key": self.api_key, "name": clean},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(await resp.text())
                        res = data.get("result") or {}
                        fid = str(res.get("fld_id") or "").strip()
                        if fid:
                            self._folder_cache[clean] = fid
                            self.logger.info("Created Vidmoly folder '%s' (fld_id=%s)", clean, fid)
                            return fid
            except Exception as exc:
                self.logger.warning("Vidmoly /folder/create error: %s", exc)
            return None

    async def _get_upload_server(self, session: aiohttp.ClientSession) -> tuple[Optional[str], Optional[str]]:
        try:
            async with session.get(
                f"{self.API_BASE}/upload/server",
                params={"key": self.api_key},
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                txt = await resp.text()
                if resp.status != 200:
                    return None, f"Vidmoly /upload/server HTTP {resp.status}: {txt[:200]}"
                data = json.loads(txt)
                if data.get("status") == 200 and data.get("result"):
                    return str(data["result"]).strip(), None
                return None, f"Vidmoly /upload/server error: {txt[:200]}"
        except Exception as exc:
            return None, str(exc) or exc.__class__.__name__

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
            return False, None, "VIDMOLY_API_KEY not configured"
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        file_size = os.path.getsize(file_path)
        last_err = "Unknown Vidmoly error"

        for attempt in range(1, max_retries + 1):
            own_session = session is None
            timeout = aiohttp.ClientTimeout(total=7200, sock_connect=30, sock_read=180)
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                upload_url, srv_err = await self._get_upload_server(active_session)
                if not upload_url:
                    last_err = srv_err or "Failed to get Vidmoly upload server"
                    continue

                fld_id = await self.get_or_create_folder(active_session, folder_name) if folder_name else None

                with open(file_path, "rb") as fp:
                    form = aiohttp.FormData(quote_fields=False)
                    form.add_field("key", self.api_key)
                    form.add_field("file", fp, filename=file_path.name, content_type="video/mp4")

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
                        async with active_session.post(upload_url, data=form, timeout=timeout) as resp:
                            txt = await resp.text()
                    finally:
                        stop_poll.set()
                        await poll_task

                    if resp.status != 200:
                        last_err = f"Vidmoly upload HTTP {resp.status}: {txt[:200]}"
                        continue

                    data: dict[str, Any] = json.loads(txt)
                    files = data.get("files") or []
                    file_code = ""
                    if isinstance(files, list) and files:
                        file_code = str(files[0].get("file_code") or files[0].get("filecode") or "").strip()
                    if not file_code:
                        file_code = str(data.get("file_code") or data.get("filecode") or "").strip()

                    if file_code:
                        if fld_id:
                            try:
                                await active_session.get(
                                    f"{self.API_BASE}/file/set_folder",
                                    params={"key": self.api_key, "file_code": file_code, "fld_id": fld_id},
                                    timeout=aiohttp.ClientTimeout(total=20),
                                )
                            except Exception:
                                pass
                        if progress_cb:
                            progress_cb(file_size, file_size)
                        return True, f"https://vidmoly.me/embed-{file_code}.html", None
                    last_err = f"Vidmoly upload failed: {txt[:200]}"
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("Vidmoly error for %s: %s (%d/%d)", file_path.name, last_err, attempt, max_retries)
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err
