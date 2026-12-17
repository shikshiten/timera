"""Streaming Dailymotion REST API video uploader."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Callable, Optional

import aiohttp


class DailymotionClient:
    """Uploads videos to Dailymotion using OAuth2 password grant + /file/upload + /me/videos."""

    API_BASE = "https://api.dailymotion.com"

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        username: str,
        password: str,
        private: bool = True,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.api_key = api_key.strip()
        self.api_secret = api_secret.strip()
        self.username = username.strip()
        self.password = password.strip()
        self.private = private
        self.logger = logger or logging.getLogger(__name__)
        self._access_token: str = ""

    @property
    def is_configured(self) -> bool:
        return bool(self.api_key and self.api_secret and self.username and self.password)

    async def _authenticate(self, session: aiohttp.ClientSession) -> tuple[bool, Optional[str]]:
        data = {
            "grant_type": "password",
            "client_id": self.api_key,
            "client_secret": self.api_secret,
            "username": self.username,
            "password": self.password,
            "scope": "manage_videos",
        }
        async with session.post(f"{self.API_BASE}/oauth/token", data=data, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            txt = await resp.text()
            if resp.status != 200:
                return False, f"Dailymotion OAuth HTTP {resp.status}: {txt[:200]}"
            payload = json.loads(txt)
            tok = str(payload.get("access_token") or "").strip()
            if not tok:
                return False, f"Dailymotion OAuth missing token: {txt[:200]}"
            self._access_token = tok
            return True, None

    async def upload_file(
        self,
        file_path: Path,
        *,
        title: str = "",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        if not self.is_configured:
            return False, None, "Dailymotion credentials not configured"
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        file_size = os.path.getsize(file_path)
        last_err = "Unknown Dailymotion error"

        for attempt in range(1, max_retries + 1):
            own_session = session is None
            timeout = aiohttp.ClientTimeout(total=7200, sock_connect=30, sock_read=180)
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                if not self._access_token:
                    ok_auth, auth_err = await self._authenticate(active_session)
                    if not ok_auth:
                        last_err = auth_err or "Dailymotion auth failed"
                        continue

                # 1. Get upload URL
                async with active_session.get(
                    f"{self.API_BASE}/file/upload",
                    params={"access_token": self._access_token},
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status == 401:
                        self._access_token = ""
                        ok_auth, auth_err = await self._authenticate(active_session)
                        if not ok_auth:
                            last_err = auth_err or "Dailymotion re-auth failed"
                            continue
                        continue
                    txt = await resp.text()
                    if resp.status != 200:
                        last_err = f"Dailymotion /file/upload HTTP {resp.status}: {txt[:200]}"
                        continue
                    upload_url = str(json.loads(txt).get("upload_url") or "").strip()
                    if not upload_url:
                        last_err = f"Dailymotion missing upload_url: {txt[:200]}"
                        continue

                # 2. Stream video file to upload_url
                async def file_sender():
                    sent = 0
                    with open(file_path, "rb") as fp:
                        while True:
                            chunk = fp.read(512 * 1024)
                            if not chunk:
                                break
                            sent += len(chunk)
                            if progress_cb:
                                progress_cb(min(file_size, sent), file_size)
                            yield chunk

                form = aiohttp.FormData(quote_fields=False)
                form.add_field("file", file_sender(), filename=file_path.name, content_type="video/mp4")
                async with active_session.post(upload_url, data=form, timeout=timeout) as up_resp:
                    up_txt = await up_resp.text()
                    if up_resp.status != 200:
                        last_err = f"Dailymotion file POST HTTP {up_resp.status}: {up_txt[:200]}"
                        continue
                    file_url = str(json.loads(up_txt).get("url") or "").strip()
                    if not file_url:
                        last_err = f"Dailymotion upload returned no file url: {up_txt[:200]}"
                        continue

                # 3. Create & publish video
                create_data = {
                    "url": file_url,
                    "title": (title or file_path.stem)[:255],
                    "channel": "school",
                    "private": "true" if self.private else "false",
                    "published": "true",
                }
                async with active_session.post(
                    f"{self.API_BASE}/me/videos",
                    params={"access_token": self._access_token},
                    data=create_data,
                    timeout=aiohttp.ClientTimeout(total=60),
                ) as cr_resp:
                    cr_txt = await cr_resp.text()
                    if cr_resp.status != 200:
                        last_err = f"Dailymotion /me/videos HTTP {cr_resp.status}: {cr_txt[:200]}"
                        continue
                    vid_id = str(json.loads(cr_txt).get("id") or "").strip()
                    if vid_id:
                        if progress_cb:
                            progress_cb(file_size, file_size)
                        return True, f"https://www.dailymotion.com/video/{vid_id}", None
                    last_err = f"Dailymotion video creation returned no id: {cr_txt[:200]}"
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("Dailymotion error for %s: %s (%d/%d)", file_path.name, last_err, attempt, max_retries)
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err
