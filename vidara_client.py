"""Streaming upload client for Vidara (https://api.vidara.so/v1)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any, Callable, Optional

import aiohttp


class VidaraClient:
    """Uploads videos to Vidara.so with automatic folder creation and move."""

    API_BASE = "https://api.vidara.so/v1"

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
                    params={"api_key": self.api_key},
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
                self.logger.warning("Vidara /folder/list error: %s", exc)

            try:
                async with session.get(
                    f"{self.API_BASE}/folder/create",
                    params={"api_key": self.api_key, "name": clean},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(await resp.text())
                        res = data.get("result") or {}
                        fid = str(res.get("folder_id") or res.get("fld_id") or "").strip()
                        if fid:
                            self._folder_cache[clean] = fid
                            self.logger.info("Created Vidara folder '%s' (fld_id=%s)", clean, fid)
                            return fid
            except Exception as exc:
                self.logger.warning("Vidara /folder/create error: %s", exc)
            return None

    async def _get_upload_server(self, session: aiohttp.ClientSession) -> tuple[Optional[str], Optional[str]]:
        try:
            async with session.get(
                f"{self.API_BASE}/upload/server",
                params={"api_key": self.api_key},
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                txt = await resp.text()
                if resp.status != 200:
                    return None, f"Vidara /upload/server HTTP {resp.status}: {txt[:200]}"
                data = json.loads(txt)
                res = data.get("result")
                if isinstance(res, dict) and res.get("upload_server"):
                    return str(res["upload_server"]).strip(), None
                if isinstance(res, str) and res.startswith("http"):
                    return res.strip(), None
                return None, f"Vidara /upload/server invalid: {txt[:200]}"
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
            return False, None, "VIDARA_API_KEY not configured"
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        file_size = os.path.getsize(file_path)
        last_err = "Unknown Vidara error"

        for attempt in range(1, max_retries + 1):
            own_session = session is None
            timeout = aiohttp.ClientTimeout(total=7200, sock_connect=30, sock_read=180)
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                upload_url, srv_err = await self._get_upload_server(active_session)
                if not upload_url:
                    last_err = srv_err or "Failed to get Vidara upload server"
                    continue

                fld_id = await self.get_or_create_folder(active_session, folder_name) if folder_name else None

                with open(file_path, "rb") as fp:
                    form = aiohttp.FormData(quote_fields=False)
                    form.add_field("api_key", self.api_key)
                    if fld_id:
                        form.add_field("fld_id", fld_id)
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
                        last_err = f"Vidara upload HTTP {resp.status}: {txt[:200]}"
                        continue

                    data: dict[str, Any] = json.loads(txt)
                    raw_filecode = str(data.get("filecode") or data.get("file_code") or "").strip()
                    url = str(data.get("url") or "").strip()
                    if not raw_filecode and isinstance(data.get("files"), list) and data["files"]:
                        raw_filecode = str(data["files"][0].get("filecode") or data["files"][0].get("file_code") or "").strip()
                    # Vidara sometimes returns a full embed URL in `filecode` — strip it down to the bare ID
                    filecode = raw_filecode.rstrip("/").split("/")[-1].split("?")[0] if "/" in raw_filecode else raw_filecode
                    if not url and raw_filecode:
                        url = raw_filecode if raw_filecode.startswith("http") else f"https://vidara.so/v/{filecode}"

                    if url and filecode:
                        if fld_id:
                            for mv_try in range(4):
                                try:
                                    await asyncio.sleep(2.0 * (mv_try + 1))
                                    async with active_session.get(
                                        f"{self.API_BASE}/video/move",
                                        params={"api_key": self.api_key, "filecode": filecode, "fld_id": fld_id},
                                        timeout=aiohttp.ClientTimeout(total=30),
                                    ) as mv_resp:
                                        mv_txt = await mv_resp.text()
                                        mv_data = json.loads(mv_txt) if mv_txt else {}
                                        if mv_resp.status == 200 and int(mv_data.get("status") or 0) == 200:
                                            break
                                        if mv_try == 3:
                                            self.logger.warning(
                                                "Vidara /video/move HTTP %d for %s: %s",
                                                mv_resp.status,
                                                filecode,
                                                mv_txt[:200],
                                            )
                                except Exception as mv_exc:
                                    if mv_try == 3:
                                        err_msg = str(mv_exc) or mv_exc.__class__.__name__
                                        self.logger.warning("Vidara /video/move failed for %s: %s", filecode, err_msg)
                        if progress_cb:
                            progress_cb(file_size, file_size)
                        return True, url, None
                    last_err = f"Vidara upload failed: {txt[:200]}"
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("Vidara error for %s: %s (%d/%d)", file_path.name, last_err, attempt, max_retries)
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err
