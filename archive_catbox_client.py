"""Streaming upload clients for Internet Archive (archive.org IAS3) and Catbox.moe."""

from __future__ import annotations

import asyncio
import logging
import math
import os
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Callable, Optional
from urllib.parse import quote

import aiohttp


PDF_CHUNK_SIZE = 256 * 1024
VIDEO_CHUNK_SIZE = 2 * 1024 * 1024  # 2 MB chunks for high-throughput streaming


def build_archive_remote_key(remote_key: str, *, preserve: bool = False) -> str:
    """Build the S3 object key for Archive.org.

    The legacy behaviour (``preserve=False``) replaces every non-ASCII-safe
    character with ``_``.  ``preserve=True`` keeps punctuation/Unicode and only
    removes control characters, empty segments and path traversal segments so
    callers that need the exact filename (e.g. revision batches) can use it.
    """
    raw = str(remote_key or "").replace("\\", "/")
    if not preserve:
        return re.sub(r"[^A-Za-z0-9._/\-]", "_", raw).lstrip("/")
    clean = re.sub(r"[\x00-\x1f\x7f]", "_", raw)
    parts = [p for p in clean.split("/") if p not in ("", ".", "..")]
    return "/".join(parts)


def parse_curl_progress_bytes(line: str, total_size: int) -> Optional[int]:
    """
    Parse uploaded bytes from curl --progress-meter output line.
    Format: '% Total    % Received % Xferd  Average Speed   Time ...'
    Example: ' 42  516M    0     0   42  217M      0  1234k ...'
    """
    stripped = line.strip()
    if not stripped:
        return None
    parts = stripped.split()
    if len(parts) >= 6 and parts[0].isdigit() and parts[4].isdigit():
        pct = min(100, max(0, int(parts[0])))
        return int(total_size * (pct / 100.0))
    return None


class ArchiveOrgClient:
    """Uploads videos and PDFs to Internet Archive via IAS3 HTTP PUT API."""

    def __init__(
        self,
        access_key: str,
        secret_key: str,
        video_bucket: str = "perfection-12-2026-lectures",
        pdf_bucket: str = "bault-course-pdf-1615",
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.access_key = access_key.strip()
        self.secret_key = secret_key.strip()
        self.video_bucket = video_bucket.strip()
        self.pdf_bucket = pdf_bucket.strip()
        self.logger = logger or logging.getLogger(__name__)

    @property
    def is_configured(self) -> bool:
        return bool(self.access_key and self.secret_key)

    async def upload_file(
        self,
        file_path: Path,
        remote_key: str,
        *,
        is_video: bool = True,
        title: str = "",
        content_type: str = "",
        archive_mediatype: str = "",
        preserve_key: bool = False,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 5,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        """Upload a local file to archive.org and return (success, download_url, error)."""
        if not self.is_configured:
            return False, None, "ARCHIVE_ACCESS_KEY / ARCHIVE_SECRET_KEY not configured"

        bucket = self.video_bucket if is_video else self.pdf_bucket
        if not bucket:
            return False, None, "Archive.org bucket ID is empty"

        file_size = os.path.getsize(file_path)
        clean_key = build_archive_remote_key(remote_key, preserve=preserve_key)
        if not clean_key:
            return False, None, "Archive.org remote key is empty"
        quoted_key = quote(clean_key, safe="/")

        put_url = f"https://s3.us.archive.org/{bucket}/{quoted_key}"
        download_url = f"https://archive.org/download/{bucket}/{quoted_key}"

        if not content_type:
            content_type = "video/mp4" if is_video else "application/pdf"
        if not archive_mediatype:
            archive_mediatype = "movies" if is_video else "texts"
        headers = {
            "Authorization": f"LOW {self.access_key}:{self.secret_key}",
            "x-archive-auto-make-bucket": "1",
            "x-archive-meta-mediatype": archive_mediatype,
            "x-archive-meta-collection": "opensource",
            "x-archive-queue-derive": "0",
            "x-archive-keep-old-version": "0",
            "Content-Type": content_type,
            "Content-Length": str(file_size),
        }
        if title:
            headers["x-archive-meta-title"] = re.sub(r"[^\x20-\x7e]", "", title)[:120]

        if is_video:
            curl_bin = shutil.which("curl")
            if curl_bin:
                return await self._upload_via_curl(
                    curl_bin=curl_bin,
                    file_path=file_path,
                    file_size=file_size,
                    put_url=put_url,
                    download_url=download_url,
                    headers=headers,
                    max_retries=max_retries,
                    progress_cb=progress_cb,
                )

        last_err = "Unknown Archive.org error"
        timeout_total = 7200 if is_video else 600
        chunk_sz = VIDEO_CHUNK_SIZE if is_video else PDF_CHUNK_SIZE

        for attempt in range(1, max_retries + 1):
            last_chunk_t = time.monotonic()
            sent_bytes = 0

            async def file_sender():
                nonlocal last_chunk_t, sent_bytes
                sent = 0
                with open(file_path, "rb") as fp:
                    while True:
                        chunk = fp.read(chunk_sz)
                        if not chunk:
                            break
                        sent += len(chunk)
                        sent_bytes = sent
                        last_chunk_t = time.monotonic()
                        if progress_cb:
                            progress_cb(sent, file_size)
                        yield chunk

            read_timeout = 600 if is_video else 180
            timeout = aiohttp.ClientTimeout(total=timeout_total, sock_connect=30, sock_read=read_timeout)
            own_session = session is None
            active_session = session or aiohttp.ClientSession(timeout=timeout)

            async def _do_put() -> tuple[int, str]:
                async with active_session.put(put_url, data=file_sender(), headers=headers, timeout=timeout) as resp:
                    return resp.status, await resp.text()

            put_task = asyncio.create_task(_do_put())
            stalled = False
            try:
                while not put_task.done():
                    await asyncio.sleep(2.0)
                    if not put_task.done() and sent_bytes < file_size and (time.monotonic() - last_chunk_t) > 45.0:
                        stalled = True
                        put_task.cancel()
                        break

                if stalled:
                    raise asyncio.TimeoutError("Archive.org upload stalled for >45s")

                status_code, txt = await put_task
                if status_code in (200, 201):
                    if progress_cb:
                        progress_cb(file_size, file_size)
                    return True, download_url, None
                last_err = f"Archive.org HTTP {status_code}: {txt[:200]}"
                if status_code == 503 or "SlowDown" in txt:
                    if attempt < max_retries:
                        wait_s = 15.0 * attempt
                        self.logger.warning("Archive.org SlowDown/503; waiting %.0fs (%d/%d)", wait_s, attempt, max_retries)
                        await asyncio.sleep(wait_s)
                        continue
            except (aiohttp.ClientError, asyncio.TimeoutError, asyncio.CancelledError, OSError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning(
                    "Archive.org network error for %s: %s (%d/%d)",
                    file_path.name,
                    last_err,
                    attempt,
                    max_retries,
                )
            finally:
                if not put_task.done():
                    put_task.cancel()
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err

    async def _upload_via_curl(
        self,
        *,
        curl_bin: str,
        file_path: Path,
        file_size: int,
        put_url: str,
        download_url: str,
        headers: dict[str, str],
        max_retries: int,
        progress_cb: Optional[Callable[[int, int], None]],
    ) -> tuple[bool, Optional[str], Optional[str]]:
        """Stream large video uploads via native C libcurl (curl.exe) for steady TCP throughput."""
        last_err = "Unknown curl upload error"
        cmd = [
            curl_bin,
            "-g",
            "-sS",
            "--progress-meter",
            "--connect-timeout", "30",
            "--speed-limit", "10240",
            "--speed-time", "90",
            "-X", "PUT",
            "-T", str(file_path),
            "-w", "\n__HTTP_CODE__:%{http_code}\n",
        ]
        for hk, hv in headers.items():
            if hk.lower() != "content-length":
                cmd.extend(["-H", f"{hk}: {hv}"])
        cmd.append(put_url)

        for attempt in range(1, max_retries + 1):
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )

            async def drain_stderr() -> str:
                buf = ""
                chunks: list[str] = []
                assert proc.stderr is not None
                while True:
                    raw = await proc.stderr.read(512)
                    if not raw:
                        break
                    text = raw.decode("utf-8", errors="replace")
                    chunks.append(text)
                    buf += text
                    while "\r" in buf or "\n" in buf:
                        sep_idx = min(
                            buf.find("\r") if "\r" in buf else len(buf),
                            buf.find("\n") if "\n" in buf else len(buf),
                        )
                        line = buf[:sep_idx]
                        buf = buf[sep_idx + 1:]
                        sent = parse_curl_progress_bytes(line, file_size)
                        if sent is not None and progress_cb:
                            progress_cb(sent, file_size)
                return "".join(chunks)

            stdout_task = asyncio.create_task(proc.stdout.read())  # type: ignore[union-attr]
            stderr_task = asyncio.create_task(drain_stderr())
            rc = await proc.wait()
            stdout_raw, stderr_txt = await asyncio.gather(stdout_task, stderr_task)
            stdout_txt = stdout_raw.decode("utf-8", errors="replace")

            http_code = 0
            m = re.search(r"__HTTP_CODE__:(\d{3})", stdout_txt)
            if m:
                http_code = int(m.group(1))

            if rc == 0 and http_code in (200, 201):
                if progress_cb:
                    progress_cb(file_size, file_size)
                return True, download_url, None

            body_clean = re.sub(r"__HTTP_CODE__:\d+", "", stdout_txt).strip()
            last_err = f"curl rc={rc} HTTP {http_code}: {(body_clean or stderr_txt)[:200]}"
            if http_code == 503 or "SlowDown" in body_clean:
                if attempt < max_retries:
                    wait_s = 15.0 * attempt
                    self.logger.warning("Archive.org SlowDown/503 (curl); waiting %.0fs (%d/%d)", wait_s, attempt, max_retries)
                    await asyncio.sleep(wait_s)
                    continue
            elif attempt < max_retries:
                self.logger.warning("Archive.org curl retry (%d/%d): %s", attempt, max_retries, last_err)
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(3.0 * attempt)

        return False, None, last_err


CATBOX_MAX_PART_BYTES = 195 * 1024 * 1024  # 195 MB safety margin under Catbox 200 MB limit


def _probe_duration_seconds(file_path: Path) -> float:
    """Return video duration in seconds via ffprobe, or 0.0 if unavailable."""
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return 0.0
    try:
        proc = subprocess.run(
            [
                ffprobe,
                "-v", "error",
                "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1",
                str(file_path),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        return max(0.0, float((proc.stdout or "0").strip()))
    except Exception:
        return 0.0


def split_video_for_catbox(
    file_path: Path,
    work_dir: Path,
    max_part_bytes: int = CATBOX_MAX_PART_BYTES,
) -> list[Path]:
    """Split a video into playable <=195 MB MP4 parts using ffmpeg stream copy."""
    file_size = os.path.getsize(file_path)
    if file_size <= max_part_bytes:
        return [file_path]

    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("ffmpeg not found on PATH; cannot split video for Catbox (<200 MB)")

    dur = _probe_duration_seconds(file_path)
    if dur <= 0:
        raise RuntimeError(f"Could not determine duration for {file_path.name} via ffprobe")

    target_bytes = int(max_part_bytes * 0.90)  # ~175 MB target to avoid VBR spikes > 200 MB
    num_parts = max(2, math.ceil(file_size / target_bytes))
    seg_time = max(10, int(dur / num_parts))

    work_dir.mkdir(parents=True, exist_ok=True)
    stem = re.sub(r"[^A-Za-z0-9._\-]", "_", file_path.stem)[:60]
    pattern = str(work_dir / f"{stem}_part%03d.mp4")

    cmd = [
        ffmpeg, "-y",
        "-i", str(file_path),
        "-c", "copy",
        "-map", "0",
        "-f", "segment",
        "-segment_time", str(seg_time),
        "-reset_timestamps", "1",
        pattern,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg split failed: {(proc.stderr or '')[-300:]}")

    parts = sorted(work_dir.glob(f"{stem}_part*.mp4"))
    if not parts:
        raise RuntimeError("ffmpeg produced no split parts")

    # Safety pass: if any part still exceeds max_part_bytes, split it in half
    final_parts: list[Path] = []
    for idx, part in enumerate(parts):
        if os.path.getsize(part) <= max_part_bytes:
            final_parts.append(part)
            continue
        part_dur = _probe_duration_seconds(part)
        half_t = max(5, int(part_dur / 2)) if part_dur > 10 else 30
        sub_pat = str(work_dir / f"{stem}_sub{idx}_%03d.mp4")
        sub_cmd = [
            ffmpeg, "-y", "-i", str(part), "-c", "copy", "-map", "0",
            "-f", "segment", "-segment_time", str(half_t), "-reset_timestamps", "1", sub_pat,
        ]
        sub_proc = subprocess.run(sub_cmd, capture_output=True, text=True, timeout=600)
        if sub_proc.returncode == 0:
            sub_parts = sorted(work_dir.glob(f"{stem}_sub{idx}_*.mp4"))
            if sub_parts:
                part.unlink(missing_ok=True)
                final_parts.extend(sub_parts)
                continue
        final_parts.append(part)
    return final_parts


class CatboxClient:
    """Uploads PDFs and <=200 MB video parts to Catbox.moe."""

    UPLOAD_URL = "https://catbox.moe/user/api.php"

    def __init__(self, userhash: str, logger: Optional[logging.Logger] = None) -> None:
        self.userhash = userhash.strip()
        self.logger = logger or logging.getLogger(__name__)

    @property
    def is_configured(self) -> bool:
        return bool(self.userhash)

    async def upload_file(
        self,
        file_path: Path,
        *,
        content_type: str = "application/pdf",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        """Upload a single file (<=200 MB) to Catbox.moe and return (success, url, error)."""
        if not self.is_configured:
            return False, None, "CATBOX_USERHASH not configured"

        file_size = os.path.getsize(file_path)
        fname = file_path.name
        last_err = "Unknown Catbox error"
        use_userhash = True

        for attempt in range(1, max_retries + 1):
            timeout = aiohttp.ClientTimeout(total=1800, sock_connect=30, sock_read=120)
            own_session = session is None
            active_session = session or aiohttp.ClientSession(timeout=timeout)
            try:
                with open(file_path, "rb") as fp:
                    form = aiohttp.FormData(quote_fields=False)
                    form.add_field("reqtype", "fileupload")
                    if use_userhash and self.userhash:
                        form.add_field("userhash", self.userhash)
                    form.add_field("fileToUpload", fp, filename=fname, content_type=content_type)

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
                            txt = (await resp.text()).strip()
                    finally:
                        stop_poll.set()
                        await poll_task

                    if resp.status == 200 and txt.startswith("http"):
                        if progress_cb:
                            progress_cb(file_size, file_size)
                        return True, txt, None
                    last_err = f"Catbox HTTP {resp.status}: {txt[:150]}"
                    if resp.status == 412 or "invalid uploader" in txt.lower():
                        use_userhash = False
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                self.logger.warning("Catbox error for %s: %s (%d/%d)", fname, last_err, attempt, max_retries)
            finally:
                if own_session:
                    await active_session.close()

            if attempt < max_retries:
                if progress_cb:
                    progress_cb(0, file_size)
                await asyncio.sleep(2.5 * attempt)

        return False, None, last_err

    async def upload_pdf(
        self,
        file_path: Path,
        *,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        """Upload a local PDF to Catbox.moe and return (success, url, error)."""
        return await self.upload_file(
            file_path,
            content_type="application/pdf",
            progress_cb=progress_cb,
            max_retries=max_retries,
            session=session,
        )

    async def upload_video_split(
        self,
        file_path: Path,
        *,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> tuple[bool, list[str], Optional[str]]:
        """Split a video into <=195 MB parts if needed, upload all parts to Catbox, and return (ok, urls, err)."""
        if not self.is_configured:
            return False, [], "CATBOX_USERHASH not configured"

        orig_size = os.path.getsize(file_path)
        tmp_dir = Path(tempfile.mkdtemp(prefix="catbox_split_"))
        try:
            parts = await asyncio.to_thread(split_video_for_catbox, file_path, tmp_dir)
            total_parts_size = sum(os.path.getsize(p) for p in parts) or orig_size
            uploaded_urls: list[str] = []
            bytes_before = 0

            for part in parts:
                part_size = os.path.getsize(part)

                def part_cb(sent: int, _tot: int, base: int = bytes_before) -> None:
                    if progress_cb:
                        scaled = int(orig_size * min(1.0, (base + sent) / total_parts_size))
                        progress_cb(scaled, orig_size)

                ok, url, err = await self.upload_file(
                    part,
                    content_type="video/mp4",
                    progress_cb=part_cb,
                    max_retries=max_retries,
                    session=session,
                )
                if not ok or not url:
                    return False, uploaded_urls, err or f"Failed uploading {part.name} to Catbox"
                uploaded_urls.append(url)
                bytes_before += part_size

            if progress_cb:
                progress_cb(orig_size, orig_size)
            return True, uploaded_urls, None
        except Exception as exc:
            return False, [], str(exc) or exc.__class__.__name__
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
