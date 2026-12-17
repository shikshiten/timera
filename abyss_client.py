"""Abyss.to REST and streaming upload client."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass
from typing import Callable, Optional
from urllib.parse import unquote

import aiohttp
import requests


DEFAULT_API_BASE = "https://api.abyss.to"
DEFAULT_UPLOAD_BASE = "http://up.abyss.to"
CHUNK_SIZE = 1024 * 1024  # 1 MB streaming chunks for smooth progress updates


def normalize_filename(name: str) -> str:
    """Decode percent-encoded Abyss filenames and collapse whitespace for matching."""
    decoded = unquote(name or "").strip()
    return re.sub(r"\s+", " ", decoded).lower()


@dataclass
class AbyssQuota:
    storage_limit: int
    storage_usage: int
    daily_upload_quota: int
    daily_upload_used: int
    daily_upload_remaining: int
    max_upload_size: int


@dataclass
class RemoteFile:
    file_id: str
    name: str
    decoded_name: str
    size: int
    status: str
    folder_id: Optional[str]
    folder_name: str

    @property
    def iframe_url(self) -> str:
        return f"https://player.abyssplayer.com/{self.file_id}"


@dataclass
class UploadResult:
    success: bool
    slug: Optional[str] = None
    iframe_url: Optional[str] = None
    error: Optional[str] = None
    moved_to_folder: bool = False


class AbyssClient:
    """Handles Abyss metadata queries, JWT folder management, and streaming uploads."""

    def __init__(
        self,
        api_key: str,
        api_base: str = DEFAULT_API_BASE,
        upload_base: str = DEFAULT_UPLOAD_BASE,
        bearer_token: Optional[str] = None,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.api_key = api_key.strip()
        self.api_base = api_base.rstrip("/")
        self.upload_base = upload_base.rstrip("/")
        self.bearer_token = bearer_token.strip() if bearer_token else None
        self.logger = logger or logging.getLogger(__name__)
        self._folder_cache: dict[tuple[Optional[str], str], str] = {}
        self._email: Optional[str] = None
        self._password: Optional[str] = None
        self.last_move_status: Optional[int] = None

    @property
    def upload_url(self) -> str:
        return f"{self.upload_base}/{self.api_key}"

    @property
    def has_bearer(self) -> bool:
        return bool(self.bearer_token)

    def _bearer_headers(self) -> dict[str, str]:
        if not self.bearer_token:
            return {}
        return {"Authorization": f"Bearer {self.bearer_token}"}

    def _request_with_retry(
        self,
        method: str,
        url: str,
        *,
        params: Optional[dict] = None,
        headers: Optional[dict] = None,
        json_body: Optional[dict] = None,
        timeout: int = 30,
        max_retries: int = 3,
    ) -> requests.Response:
        """Execute a synchronous HTTP request with 429 rate-limit and transient backoff."""
        last_exc: Optional[Exception] = None
        for attempt in range(1, max_retries + 1):
            try:
                resp = requests.request(
                    method,
                    url,
                    params=params,
                    headers=headers,
                    json=json_body,
                    timeout=timeout,
                )
                if resp.status_code == 429:
                    retry_after = int(resp.headers.get("Retry-After", "60"))
                    wait_s = min(max(retry_after, 5), 305)
                    self.logger.warning(
                        "Abyss API rate limit (HTTP 429). Waiting %ds before retry (%d/%d).",
                        wait_s,
                        attempt,
                        max_retries,
                    )
                    import time

                    time.sleep(wait_s)
                    continue
                return resp
            except requests.RequestException as exc:
                last_exc = exc
                if attempt < max_retries:
                    import time

                    wait_s = 2**attempt
                    self.logger.warning(
                        "API request %s %s failed (%s). Retrying in %ds...",
                        method,
                        url,
                        exc,
                        wait_s,
                    )
                    time.sleep(wait_s)
        raise RuntimeError(f"API request failed after {max_retries} attempts: {last_exc}")

    def get_about(self) -> AbyssQuota:
        """Fetch storage and daily upload quota via GET /v1/about?key=..."""
        resp = self._request_with_retry(
            "GET",
            f"{self.api_base}/v1/about",
            params={"key": self.api_key},
        )
        resp.raise_for_status()
        data = resp.json()
        storage = data.get("storageQuota", {})
        upload = data.get("uploadQuota", {})
        return AbyssQuota(
            storage_limit=int(storage.get("limit", 0)),
            storage_usage=int(storage.get("usage", 0)),
            daily_upload_quota=int(upload.get("dailyUploadQuota", 0)),
            daily_upload_used=int(upload.get("dailyUploadUsed", 0)),
            daily_upload_remaining=int(upload.get("dailyUploadRemaining", 0)),
            max_upload_size=int(data.get("maxUploadSize", 0)),
        )

    def login(self, email: str, password: str) -> bool:
        """Authenticate via POST /auth/login to obtain a Bearer token for folder writes."""
        if not email or not password:
            return False
        try:
            resp = self._request_with_retry(
                "POST",
                f"{self.api_base}/auth/login",
                json_body={"email": email, "password": password},
            )
            if resp.status_code == 200:
                payload = resp.json()
                token = (
                    payload.get("token")
                    or payload.get("accessToken")
                    or (payload.get("data") or {}).get("token")
                )
                if token:
                    self.bearer_token = token
                    self._email = email
                    self._password = password
                    self.logger.info("Authenticated with Abyss (/auth/login) for folder organization.")
                    return True
            self.logger.warning(
                "Abyss login failed (HTTP %s): %s",
                resp.status_code,
                resp.text[:200],
            )
        except Exception as exc:
            self.logger.warning("Abyss login error: %s", exc)
        return False

    def list_resources(self, folder_id: Optional[str] = None, max_results: int = 100) -> dict:
        """List all files and subfolders in Root or a specific folder (handling pagination)."""
        all_items: list[dict] = []
        page_token: Optional[str] = None
        last_data: dict = {}

        while True:
            params: dict[str, object] = {"key": self.api_key, "maxResults": max_results}
            if folder_id:
                params["folderId"] = folder_id
            if page_token:
                params["pageToken"] = page_token
            resp = self._request_with_retry(
                "GET",
                f"{self.api_base}/v1/resources",
                params=params,
            )
            resp.raise_for_status()
            last_data = resp.json()
            all_items.extend(last_data.get("items", []))
            page_token = last_data.get("pageToken")
            if not page_token:
                break

        last_data["items"] = all_items
        return last_data

    def list_all_remote_files(
        self,
        max_depth: int = 4,
        target_root_folder: Optional[str] = None,
    ) -> list[RemoteFile]:
        """
        Recursively collect remote files across Root and subfolders.
        When target_root_folder is provided, only traverses Root and that root subfolder
        to avoid unnecessary API calls and cross-batch collisions.
        """
        collected: list[RemoteFile] = []
        visited_folders: set[Optional[str]] = set()
        target_norm = target_root_folder.strip().lower() if target_root_folder else None

        def walk(folder_id: Optional[str], folder_path: str, depth: int) -> None:
            if folder_id in visited_folders or depth > max_depth:
                return
            visited_folders.add(folder_id)

            data = self.list_resources(folder_id)
            for item in data.get("items", []):
                if item.get("isDir"):
                    sub_id = item.get("id")
                    sub_name = item.get("name") or sub_id or "Folder"
                    if depth == 0 and target_norm and sub_name.strip().lower() != target_norm:
                        continue
                    next_path = f"{folder_path}/{sub_name}" if folder_path else sub_name
                    walk(sub_id, next_path, depth + 1)
                else:
                    raw_name = item.get("name") or ""
                    collected.append(
                        RemoteFile(
                            file_id=item.get("id", ""),
                            name=raw_name,
                            decoded_name=unquote(raw_name),
                            size=int(item.get("size") or 0),
                            status=item.get("status") or "unknown",
                            folder_id=folder_id,
                            folder_name=folder_path or "Root",
                        )
                    )

        walk(None, "Root", 0)
        return collected

    def _request_with_bearer_refresh(
        self,
        method: str,
        url: str,
        *,
        params: Optional[dict] = None,
        json_body: Optional[dict] = None,
        timeout: int = 30,
    ) -> requests.Response:
        """Execute a Bearer-authenticated request and auto-relogin once on HTTP 401."""
        resp = self._request_with_retry(
            method,
            url,
            params=params,
            headers=self._bearer_headers(),
            json_body=json_body,
            timeout=timeout,
        )
        if resp.status_code == 401 and self._email and self._password:
            self.logger.info("Abyss session token expired (HTTP 401). Re-authenticating automatically...")
            if self.login(self._email, self._password):
                resp = self._request_with_retry(
                    method,
                    url,
                    params=params,
                    headers=self._bearer_headers(),
                    json_body=json_body,
                    timeout=timeout,
                )
        return resp

    def get_or_create_folder(self, folder_name: str, parent_id: Optional[str] = None) -> Optional[str]:
        """Find an existing folder (via API key) or create one (requires Bearer JWT)."""
        clean_name = folder_name.strip()
        cache_key = (parent_id, clean_name.lower())
        if cache_key in self._folder_cache:
            return self._folder_cache[cache_key]

        try:
            page_token: Optional[str] = None
            while True:
                params: dict[str, object] = {"key": self.api_key, "maxResults": 100}
                if parent_id:
                    params["folderId"] = parent_id
                if page_token:
                    params["pageToken"] = page_token
                resp = self._request_with_retry(
                    "GET",
                    f"{self.api_base}/v1/folders/list",
                    params=params,
                    headers=self._bearer_headers(),
                )
                if resp.status_code != 200:
                    break
                body = resp.json()
                for item in body.get("items", []):
                    if item.get("name", "").strip().lower() == clean_name.lower():
                        fid = item.get("id")
                        if fid:
                            self._folder_cache[cache_key] = fid
                            return fid
                page_token = body.get("pageToken")
                if not page_token:
                    break
        except Exception as exc:
            self.logger.debug("Listing folders failed for %s: %s", clean_name, exc)

        if not self.bearer_token:
            return None

        payload = {"name": clean_name}
        if parent_id:
            payload["parentId"] = parent_id

        try:
            resp = self._request_with_bearer_refresh(
                "POST",
                f"{self.api_base}/v1/folders",
                json_body=payload,
            )
            if resp.status_code in (200, 201):
                fid = resp.json().get("id")
                if fid:
                    self._folder_cache[cache_key] = fid
                    self.logger.info("Created Abyss folder '%s' (id=%s)", clean_name, fid)
                    return fid
            self.logger.warning(
                "Failed to create folder '%s' (HTTP %s): %s",
                clean_name,
                resp.status_code,
                resp.text[:200],
            )
        except Exception as exc:
            self.logger.warning("Error creating folder '%s': %s", clean_name, exc)
        return None

    def move_file_to_folder(self, file_id: str, folder_id: str) -> bool:
        """Move an Abyss file into folder_id using PATCH /v1/files/:id?parentId=... (requires Bearer JWT)."""
        self.last_move_status = None
        if not self.bearer_token or not file_id or not folder_id:
            return False
        try:
            resp = self._request_with_bearer_refresh(
                "PATCH",
                f"{self.api_base}/v1/files/{file_id}",
                params={"parentId": folder_id},
            )
            self.last_move_status = resp.status_code
            if resp.status_code in (200, 204):
                return True
            self.logger.warning(
                "Failed to move file %s into folder %s (HTTP %s): %s",
                file_id,
                folder_id,
                resp.status_code,
                resp.text[:200],
            )
        except Exception as exc:
            self.logger.warning("PATCH /v1/files/%s?parentId=%s failed: %s", file_id, folder_id, exc)
        return False

    async def upload_file_streaming(
        self,
        file_path: str,
        *,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> UploadResult:
        """
        Stream a local video file to POST http://up.abyss.to/{key} using aiohttp.
        Uses quote_fields=False so filenames are not percent-encoded (%20).
        """
        file_size = os.path.getsize(file_path)
        fname = os.path.basename(file_path)
        last_error = "Unknown error"

        for attempt in range(1, max_retries + 1):
            async def file_sender():
                sent = 0
                with open(file_path, "rb") as fp:
                    while True:
                        chunk = fp.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        sent += len(chunk)
                        if progress_cb:
                            progress_cb(sent, file_size)
                        yield chunk

            # quote_fields=False avoids %20 URL-encoding in Abyss dashboard filenames
            form = aiohttp.FormData(quote_fields=False)
            form.add_field("file", file_sender(), filename=fname, content_type="video/mp4")

            timeout = aiohttp.ClientTimeout(total=7200, sock_connect=30, sock_read=180)
            own_session = session is None
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                async with active_session.post(self.upload_url, data=form, timeout=timeout) as resp:
                    body = await resp.text()
                    if resp.status == 429:
                        retry_after = int(resp.headers.get("Retry-After", "60"))
                        wait_s = min(max(retry_after, 5), 305)
                        last_error = f"HTTP 429 rate limited (waiting {wait_s}s)"
                        self.logger.warning("%s for %s (attempt %d/%d)", last_error, fname, attempt, max_retries)
                        if attempt < max_retries:
                            await asyncio.sleep(wait_s)
                            continue
                        return UploadResult(success=False, error=last_error)

                    if resp.status == 200:
                        try:
                            data = json.loads(body)
                        except json.JSONDecodeError:
                            last_error = f"Invalid JSON response: {body[:200]}"
                            if attempt < max_retries:
                                await asyncio.sleep(2**attempt)
                                continue
                            return UploadResult(success=False, error=last_error)

                        if data.get("status"):
                            slug = data.get("slug")
                            iframe = data.get("urlIframe") or (
                                f"https://player.abyssplayer.com/{slug}" if slug else None
                            )
                            if progress_cb:
                                progress_cb(file_size, file_size)
                            return UploadResult(success=True, slug=slug, iframe_url=iframe)

                        last_error = data.get("msg") or f"Abyss rejected upload: {body[:200]}"
                        return UploadResult(success=False, error=last_error)

                    last_error = f"HTTP {resp.status}: {body[:200]}"
                    self.logger.warning("Upload error for %s: %s (attempt %d/%d)", fname, last_error, attempt, max_retries)
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_error = str(exc) or exc.__class__.__name__
                self.logger.warning(
                    "Network error uploading %s: %s (attempt %d/%d)",
                    fname,
                    last_error,
                    attempt,
                    max_retries,
                )
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(2**attempt)

        return UploadResult(success=False, error=last_error)
