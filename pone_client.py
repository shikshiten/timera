"""Streaming upload client for Pone.rs (https://pone.rs)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Callable, Optional

import aiohttp

PONE_UPLOAD_URL = "https://pone.rs/upload"
PONE_SAFE_MAX_BYTES = 1024 * 1024 * 1024  # Pone.rs FAQ: max upload size is 1 GiB


def parse_pone_upload_response(
    status: int, body: str
) -> tuple[bool, Optional[str], Optional[str]]:
    """Parse Pone.rs `/upload` JSON response -> (ok, url, error)."""
    text = (body or "").strip()
    if status != 200:
        return False, None, f"Pone.rs HTTP {status}: {text[:180]}"
    try:
        payload = json.loads(text)
    except (TypeError, ValueError):
        return False, None, f"Pone.rs invalid JSON response: {text[:180]}"
    if not isinstance(payload, dict) or not payload.get("success"):
        message = None
        if isinstance(payload, dict):
            message = payload.get("error") or payload.get("message")
        return False, None, f"Pone.rs upload failed: {message or text[:180]}"

    files = payload.get("files")
    if isinstance(files, list) and files and isinstance(files[0], dict):
        url = str(files[0].get("url") or "").strip()
        if url.startswith(("http://", "https://")):
            return True, url, None
    return False, None, f"Pone.rs response me file URL nahi mila: {text[:180]}"


class PoneClient:
    """Uploads PDFs/documents/files to Pone.rs (free, no API key required)."""

    UPLOAD_URL = PONE_UPLOAD_URL

    def __init__(self, logger: Optional[logging.Logger] = None) -> None:
        self.logger = logger or logging.getLogger(__name__)

    @property
    def is_configured(self) -> bool:
        return True

    async def upload_file(
        self,
        file_path: Path,
        *,
        content_type: str = "application/pdf",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        """Upload one file (<=1 GiB) to Pone.rs and return (success, url, error)."""
        file_size = os.path.getsize(file_path)
        if file_size > PONE_SAFE_MAX_BYTES:
            return False, None, "Pone.rs 1GiB limit se bada file"
        fname = file_path.name
        last_err = "Unknown Pone.rs error"

        for attempt in range(1, max_retries + 1):
            timeout = aiohttp.ClientTimeout(total=1800, sock_connect=30, sock_read=180)
            own_session = session is None
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                with open(file_path, "rb") as fp:
                    form = aiohttp.FormData(quote_fields=False)
                    form.add_field(
                        "files[]",
                        fp,
                        filename=fname,
                        content_type=content_type or "application/octet-stream",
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
                        async with active_session.post(
                            self.UPLOAD_URL, data=form, timeout=timeout
                        ) as resp:
                            status = resp.status
                            txt = await resp.text()
                    finally:
                        stop_poll.set()
                        await poll_task

                ok, url, err = parse_pone_upload_response(status, txt)
                if ok and url:
                    if progress_cb:
                        progress_cb(file_size, file_size)
                    return True, url, None
                last_err = err or "Pone.rs upload failed"
                self.logger.warning(
                    "Pone.rs error for %s: %s (%d/%d)", fname, last_err, attempt, max_retries
                )
                if 400 <= status < 500 and status != 429:
                    break
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning(
                    "Pone.rs error for %s: %s (%d/%d)", fname, last_err, attempt, max_retries
                )
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(2.5 * attempt)

        return False, None, last_err
