"""Streaming upload client for Byse.sx (Filemoon-compatible API)."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
from pathlib import Path
from typing import Any, Callable, Optional

import aiohttp


class ByseClient:
    """Uploads videos to https://byse.sx via https://api.byse.sx."""

    API_BASE = "https://api.byse.sx"
    CHUNK_SIZE = 512 * 1024

    def __init__(
        self,
        api_key: str,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.api_key = api_key.strip()
        self.logger = logger or logging.getLogger(__name__)
        self._folder_cache: dict[str, str] = {}
        self._folder_lock = asyncio.Lock()
        self._embed_domain: Optional[str] = None

    async def _get_embed_domain(self, session: aiohttp.ClientSession) -> str:
        if self._embed_domain:
            return self._embed_domain
        try:
            async with session.get(
                f"{self.API_BASE}/get/domain",
                params={"key": self.api_key},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                if resp.status == 200:
                    data = json.loads(await resp.text())
                    dom = str(data.get("embed_domain") or data.get("new_domain") or "").strip()
                    if dom:
                        self._embed_domain = dom.removeprefix("https://").removeprefix("http://").strip("/")
                        return self._embed_domain
        except Exception:
            pass
        self._embed_domain = "bysejikuar.com"
        return self._embed_domain

    @property
    def is_configured(self) -> bool:
        return bool(self.api_key)

    async def get_or_create_folder(self, session: aiohttp.ClientSession, folder_name: str) -> Optional[str]:
        clean_name = folder_name.strip()
        if not clean_name:
            return None
        async with self._folder_lock:
            if clean_name in self._folder_cache:
                return self._folder_cache[clean_name]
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
                            if html.unescape(str(f.get("name") or "")).strip().lower() == clean_name.lower():
                                fid = str(f.get("fld_id") or "").strip()
                                if fid:
                                    self._folder_cache[clean_name] = fid
                                    return fid
            except Exception as exc:
                self.logger.warning("Byse /folder/list error: %s", exc)

            try:
                async with session.get(
                    f"{self.API_BASE}/folder/create",
                    params={"key": self.api_key, "name": clean_name},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(await resp.text())
                        fid = str((data.get("result") or {}).get("fld_id") or "").strip()
                        if fid:
                            self._folder_cache[clean_name] = fid
                            self.logger.info("Created Byse.sx folder '%s' (fld_id=%s)", clean_name, fid)
                            return fid
            except Exception as exc:
                self.logger.warning("Byse /folder/create error: %s", exc)
            return None

    async def _get_upload_server(self, session: aiohttp.ClientSession) -> tuple[Optional[str], Optional[str]]:
        url = f"{self.API_BASE}/upload/server?key={self.api_key}"
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                txt = await resp.text()
                if resp.status != 200:
                    return None, f"Byse /upload/server HTTP {resp.status}: {txt[:200]}"
                data = json.loads(txt)
                if data.get("status") == 200 and data.get("result"):
                    return str(data["result"]).strip(), None
                return None, f"Byse /upload/server error: {txt[:200]}"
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
        """Upload a video file to Byse.sx and return (ok, watch_url, error)."""
        if not self.is_configured:
            return False, None, "BYSE_API_KEY not configured"
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        file_size = os.path.getsize(file_path)
        last_err = "Unknown Byse.sx upload error"

        for attempt in range(1, max_retries + 1):
            own_session = session is None
            timeout = aiohttp.ClientTimeout(total=7200, sock_connect=30, sock_read=180)
            connector = aiohttp.TCPConnector(force_close=True, enable_cleanup_closed=True) if own_session else None
            active_session = session or aiohttp.ClientSession(timeout=timeout, connector=connector)
            try:
                upload_url, srv_err = await self._get_upload_server(active_session)
                if not upload_url:
                    last_err = srv_err or "Failed to get Byse upload server"
                    continue

                fld_id = await self.get_or_create_folder(active_session, folder_name) if folder_name else None

                with open(file_path, "rb") as fp:
                    form = aiohttp.FormData(quote_fields=False)
                    form.add_field("key", self.api_key)
                    if fld_id:
                        form.add_field("fld_id", fld_id)
                    form.add_field(
                        "file",
                        fp,
                        filename=file_path.name,
                        content_type="video/mp4",
                    )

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
                        last_err = f"Byse upload HTTP {resp.status}: {txt[:200]}"
                        continue
                    try:
                        data: dict[str, Any] = json.loads(txt)
                    except Exception:
                        last_err = f"Byse invalid JSON response: {txt[:200]}"
                        continue

                    files = data.get("files") or []
                    if isinstance(files, list) and files:
                        file_code = str(files[0].get("file_code") or files[0].get("filecode") or "").strip()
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
                            embed_domain = await self._get_embed_domain(active_session)
                            if progress_cb:
                                progress_cb(file_size, file_size)
                            return True, f"https://{embed_domain}/e/{file_code}", None
                    last_err = f"Byse upload failed: {txt[:200]}"
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning(
                    "Byse.sx error for %s: %s (%d/%d)",
                    file_path.name,
                    last_err,
                    attempt,
                    max_retries,
                )
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err
