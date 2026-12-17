"""Resumable YouTube Data API v3 video uploader with automatic playlist organization."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from pathlib import Path
from typing import Any, Callable, Optional


class YouTubeClient:
    """Uploads videos to YouTube via OAuth2 token JSON and organizes them into a playlist."""

    SCOPES = ["https://www.googleapis.com/auth/youtube"]

    def __init__(
        self,
        token_path: Path,
        privacy_status: str = "unlisted",
        category_id: str = "27",  # 27 = Education
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.token_path = Path(token_path)
        self.privacy_status = privacy_status.strip() or "unlisted"
        self.category_id = category_id.strip() or "27"
        self.logger = logger or logging.getLogger(__name__)
        self._playlist_cache: dict[str, str] = {}
        self._playlist_lock = threading.Lock()

    @property
    def is_configured(self) -> bool:
        return self.token_path.exists()

    def _get_or_create_playlist(self, youtube: Any, playlist_title: str) -> Optional[str]:
        clean_name = playlist_title.strip()
        if not clean_name:
            return None
        with self._playlist_lock:
            if clean_name in self._playlist_cache:
                return self._playlist_cache[clean_name]

            # Search existing user playlists
            page_token = None
            while True:
                resp = youtube.playlists().list(
                    part="snippet",
                    mine=True,
                    maxResults=50,
                    pageToken=page_token,
                ).execute()
                for item in resp.get("items", []):
                    title = (item.get("snippet") or {}).get("title", "").strip()
                    if title.lower() == clean_name.lower():
                        pid = item["id"]
                        self._playlist_cache[clean_name] = pid
                        return pid
                page_token = resp.get("nextPageToken")
                if not page_token:
                    break

            # Create new playlist
            created = youtube.playlists().insert(
                part="snippet,status",
                body={
                    "snippet": {
                        "title": clean_name[:150],
                        "description": f"Lectures for {clean_name}",
                    },
                    "status": {"privacyStatus": self.privacy_status},
                },
            ).execute()
            pid = created.get("id")
            if pid:
                self._playlist_cache[clean_name] = pid
                self.logger.info("Created YouTube playlist '%s' (%s)", clean_name, pid)
            return pid

    def _upload_sync(
        self,
        file_path: Path,
        *,
        title: str,
        description: str,
        playlist_name: str,
        progress_cb: Optional[Callable[[int, int], None]],
    ) -> tuple[bool, Optional[str], Optional[str]]:
        try:
            from google.auth.transport.requests import Request
            from google.oauth2.credentials import Credentials
            from googleapiclient.discovery import build
            from googleapiclient.http import MediaFileUpload
        except ImportError as exc:
            return False, None, f"Missing YouTube packages ({exc}). Install google-api-python-client google-auth-oauthlib."

        if not self.token_path.exists():
            return False, None, f"YouTube token not found: {self.token_path}"

        file_size = os.path.getsize(file_path)
        creds = Credentials.from_authorized_user_file(str(self.token_path), self.SCOPES)
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
            self.token_path.write_text(creds.to_json(), encoding="utf-8")

        youtube = build("youtube", "v3", credentials=creds, cache_discovery=False)
        body = {
            "snippet": {
                "title": (title or file_path.stem)[:100],
                "description": description or f"{title or file_path.stem} - English Lecture",
                "categoryId": self.category_id,
            },
            "status": {
                "privacyStatus": self.privacy_status,
                "selfDeclaredMadeForKids": False,
            },
        }
        media = MediaFileUpload(
            str(file_path),
            mimetype="video/mp4",
            chunksize=8 * 1024 * 1024,
            resumable=True,
        )
        request = youtube.videos().insert(part="snippet,status", body=body, media_body=media)

        response = None
        while response is None:
            status, response = request.next_chunk()
            if status and progress_cb:
                progress_cb(min(file_size, int(status.resumable_progress)), file_size)

        video_id = str((response or {}).get("id") or "").strip()
        if not video_id:
            return False, None, f"YouTube upload returned no video ID: {response}"

        if playlist_name.strip():
            try:
                pid = self._get_or_create_playlist(youtube, playlist_name)
                if pid:
                    youtube.playlistItems().insert(
                        part="snippet",
                        body={
                            "snippet": {
                                "playlistId": pid,
                                "resourceId": {
                                    "kind": "youtube#video",
                                    "videoId": video_id,
                                },
                            }
                        },
                    ).execute()
            except Exception as pl_exc:
                self.logger.warning("Uploaded video %s but failed adding to playlist '%s': %s", video_id, playlist_name, pl_exc)

        if progress_cb:
            progress_cb(file_size, file_size)
        return True, f"https://youtu.be/{video_id}", None

    async def upload_file(
        self,
        file_path: Path,
        *,
        title: str = "",
        description: str = "",
        playlist_name: str = "",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        if not self.is_configured:
            return False, None, "YouTube yt_token.json not configured"
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        last_err = "Unknown YouTube error"
        for attempt in range(1, max_retries + 1):
            try:
                ok, url, err = await asyncio.to_thread(
                    self._upload_sync,
                    file_path,
                    title=title,
                    description=description,
                    playlist_name=playlist_name,
                    progress_cb=progress_cb,
                )
                if ok and url:
                    return True, url, None
                last_err = err or "YouTube upload failed"
            except Exception as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("YouTube upload error for %s: %s (%d/%d)", file_path.name, last_err, attempt, max_retries)

            if attempt < max_retries:
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err
