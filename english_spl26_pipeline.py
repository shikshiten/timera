"""Resumable yt-dlp -> Byse.sx uploader for English Grammar (English SPL-26)."""

from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
from pathlib import Path
from typing import Optional

import aiohttp
from dotenv import load_dotenv
from tqdm import tqdm

from abyss_client import AbyssClient
from abyss_uploader import (
    LocalLecture,
    clean_lecture_title,
    format_bytes,
    is_record_complete,
    load_state,
    setup_logging,
    upload_batch,
    write_markdown_report,
)
from byse_client import ByseClient
from mixdrop_client import MixDropClient
from vidara_client import VidaraClient
from vidmoly_client import VidmolyClient

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_FOLDER_NAME = "English SPL-26"


def _safe_filename(index: int, title: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", title).strip(" .")
    cleaned = re.sub(r"\s+", " ", cleaned)[:120] or f"lecture_{index:03d}"
    return f"{index:03d} - {cleaned}.mp4"


def _download_with_pytubefix(url: str, dest_path: Path, logger: logging.Logger) -> Path:
    from pytubefix import YouTube

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_suffix(".part.mp4")
    v_tmp = dest_path.with_suffix(".v.mp4")
    a_tmp = dest_path.with_suffix(".a.m4a")
    for p in (part_path, v_tmp, a_tmp):
        p.unlink(missing_ok=True)

    last_err = "pytubefix failed"
    for client_name in ("VISION_OS", "ANDROID_VR", "ANDROID", "IOS"):
        pbar: Optional[tqdm] = None
        try:
            yt = YouTube(url, client=client_name)
            v_stream = yt.streams.filter(adaptive=True, file_extension="mp4", only_video=True).order_by("resolution").desc().first()
            a_stream = yt.streams.filter(only_audio=True, file_extension="mp4").order_by("abr").desc().first()
            if v_stream and a_stream:
                v_total = int(getattr(v_stream, "filesize", 0) or 0)
                a_total = int(getattr(a_stream, "filesize", 0) or 0)
                total_bytes = v_total + a_total
                pbar = tqdm(
                    total=total_bytes or None,
                    unit="B",
                    unit_scale=True,
                    unit_divisor=1024,
                    desc=f"DL {dest_path.name[:28]}",
                    position=2,
                    leave=False,
                    dynamic_ncols=True,
                )
                lock = threading.Lock()
                done_map = {"v": 0, "a": 0}

                def _on_prog(stream: object, _chunk: bytes, bytes_remaining: int) -> None:
                    with lock:
                        if stream is v_stream:
                            cur = max(0, v_total - int(bytes_remaining))
                            delta = cur - done_map["v"]
                            done_map["v"] = cur
                        else:
                            cur = max(0, a_total - int(bytes_remaining))
                            delta = cur - done_map["a"]
                            done_map["a"] = cur
                        if delta > 0 and pbar is not None:
                            pbar.update(delta)

                yt.register_on_progress_callback(_on_prog)
                with ThreadPoolExecutor(max_workers=2) as pool:
                    fv = pool.submit(v_stream.download, output_path=str(dest_path.parent), filename=v_tmp.name)
                    fa = pool.submit(a_stream.download, output_path=str(dest_path.parent), filename=a_tmp.name)
                    fv.result()
                    fa.result()
                pbar.close()
                pbar = None
                ff = subprocess.run(
                    ["ffmpeg", "-y", "-loglevel", "error", "-i", str(v_tmp), "-i", str(a_tmp), "-c", "copy", "-movflags", "+faststart", str(part_path)],
                    capture_output=True,
                    text=True,
                    timeout=600,
                )
                v_tmp.unlink(missing_ok=True)
                a_tmp.unlink(missing_ok=True)
                if ff.returncode == 0 and part_path.exists() and part_path.stat().st_size > 0:
                    part_path.replace(dest_path)
                    return dest_path
                last_err = (ff.stderr or "ffmpeg merge failed").strip()
            else:
                prog_stream = yt.streams.filter(progressive=True, file_extension="mp4").order_by("resolution").desc().first()
                if prog_stream:
                    p_total = int(getattr(prog_stream, "filesize", 0) or 0)
                    pbar = tqdm(
                        total=p_total or None,
                        unit="B",
                        unit_scale=True,
                        unit_divisor=1024,
                        desc=f"DL {dest_path.name[:28]}",
                        position=2,
                        leave=False,
                        dynamic_ncols=True,
                    )
                    done_p = [0]

                    def _on_prog_single(_stream: object, _chunk: bytes, bytes_remaining: int) -> None:
                        cur = max(0, p_total - int(bytes_remaining))
                        delta = cur - done_p[0]
                        done_p[0] = cur
                        if delta > 0 and pbar is not None:
                            pbar.update(delta)

                    yt.register_on_progress_callback(_on_prog_single)
                    prog_stream.download(output_path=str(dest_path.parent), filename=part_path.name)
                    pbar.close()
                    pbar = None
                    if part_path.exists() and part_path.stat().st_size > 0:
                        part_path.replace(dest_path)
                        return dest_path
        except Exception as exc:
            last_err = str(exc) or exc.__class__.__name__
            logger.warning("pytubefix (%s) failed for %s: %s", client_name, dest_path.name, last_err[:150])
        finally:
            if pbar is not None:
                pbar.close()
            for p in (part_path, v_tmp, a_tmp):
                p.unlink(missing_ok=True)

    raise RuntimeError(last_err[-300:])


def _download_with_ytdlp(url: str, dest_path: Path, logger: logging.Logger) -> Path:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    for leftover in dest_path.parent.glob(f"{dest_path.stem}.part*"):
        leftover.unlink(missing_ok=True)
    part_path = dest_path.with_suffix(".part.mp4")

    cookies_file = BASE_DIR / "yt_cookies.txt"
    extra_yt_args: list[str] = []
    if cookies_file.exists():
        extra_yt_args.extend(["--cookies", str(cookies_file), "--remote-components", "ejs:github", "--sleep-requests", "1"])
        if shutil.which("deno"):
            extra_yt_args.extend(["--js-runtimes", "deno"])
        elif shutil.which("node"):
            extra_yt_args.extend(["--js-runtimes", "node"])

    attempts = [
        [
            sys.executable, "-m", "yt_dlp",
            "--no-warnings",
            "--no-playlist",
            "--no-mtime",
            *extra_yt_args,
            "-N", "16",
            "-f", "bv*+ba/b",
            "--merge-output-format", "mp4",
            "--retries", "5",
            "--fragment-retries", "8",
            "-o", str(part_path),
            url,
        ],
        [
            sys.executable, "-m", "yt_dlp",
            "--no-warnings",
            "--no-playlist",
            "--no-mtime",
            *extra_yt_args,
            "-N", "16",
            "-f", "b",
            "--retries", "5",
            "--fragment-retries", "8",
            "-o", str(part_path),
            url,
        ],
    ]

    last_err = "yt-dlp failed"
    for attempt_idx, cmd in enumerate(attempts, 1):
        for leftover in dest_path.parent.glob(f"{dest_path.stem}.part*"):
            leftover.unlink(missing_ok=True)
        full_cmd = cmd + ["--newline", "--progress-template", "download:DLPROG %(progress.downloaded_bytes)s %(progress.total_bytes)s %(progress.total_bytes_estimate)s"]
        proc = subprocess.Popen(full_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        pbar = tqdm(
            total=None,
            unit="B",
            unit_scale=True,
            unit_divisor=1024,
            desc=f"DL {dest_path.name[:28]}",
            position=2,
            leave=False,
            dynamic_ncols=True,
        )
        tail_lines: list[str] = []
        last_dl = 0
        try:
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                line = raw_line.strip()
                if line.startswith("DLPROG "):
                    parts = line.split()
                    if len(parts) >= 4:
                        try:
                            dl_b = int(float(parts[1])) if parts[1] != "NA" else 0
                            tot_b = int(float(parts[2])) if parts[2] != "NA" else (int(float(parts[3])) if parts[3] != "NA" else 0)
                            if tot_b > 0 and pbar.total != tot_b:
                                pbar.total = tot_b
                            if dl_b > last_dl:
                                pbar.update(dl_b - last_dl)
                                last_dl = dl_b
                        except ValueError:
                            pass
                elif line:
                    tail_lines.append(line)
                    if len(tail_lines) > 10:
                        tail_lines.pop(0)
            rc = proc.wait(timeout=3600)
        finally:
            pbar.close()
        if rc == 0 and part_path.exists() and part_path.stat().st_size > 0:
            part_path.replace(dest_path)
            return dest_path
        last_err = "\n".join(tail_lines) or "yt-dlp failed"
        if attempt_idx < len(attempts):
            logger.warning("yt-dlp primary format failed for %s; retrying fallback format (-f b)...", dest_path.name)

    for leftover in dest_path.parent.glob(f"{dest_path.stem}.part*"):
        leftover.unlink(missing_ok=True)
    raise RuntimeError(last_err[-300:])


async def run_english_spl26(args: argparse.Namespace) -> int:
    log_dir = BASE_DIR / "logs"
    logger, log_path = setup_logging(log_dir, verbose=args.verbose)
    logger.info("English SPL-26 Pipeline initialized | Folder: %s | Log: %s", DEFAULT_FOLDER_NAME, log_path)

    manifest_path = BASE_DIR / "english_spl26_videos.json"
    if not manifest_path.exists():
        logger.error("Manifest not found: %s", manifest_path)
        return 1

    items = json.loads(manifest_path.read_text(encoding="utf-8"))
    if args.hls_only:
        items = [it for it in items if it.get("source") == "hls"]
    items = [it for it in items if args.min_index <= int(it["index"]) <= args.max_index]

    byse_client = ByseClient(api_key=os.getenv("BYSE_API_KEY", ""), logger=logger)
    if not byse_client.is_configured:
        logger.error("BYSE_API_KEY not configured in .env")
        return 1

    mixdrop_client = MixDropClient(
        email=os.getenv("MIXDROP_EMAIL", ""),
        api_key=os.getenv("MIXDROP_API_KEY", ""),
        logger=logger,
    ) if os.getenv("UPLOAD_MIXDROP", "true").strip().lower() not in {"0", "false", "no"} else None
    mixdrop_enabled = bool(mixdrop_client and mixdrop_client.is_configured)

    vidara_client = VidaraClient(
        api_key=os.getenv("VIDARA_API_KEY", ""),
        logger=logger,
    ) if os.getenv("UPLOAD_VIDARA", "true").strip().lower() not in {"0", "false", "no"} else None
    vidara_enabled = bool(vidara_client and vidara_client.is_configured)

    vidmoly_client = VidmolyClient(
        api_key=os.getenv("VIDMOLY_API_KEY", ""),
        logger=logger,
    ) if os.getenv("UPLOAD_VIDMOLY", "true").strip().lower() not in {"0", "false", "no"} else None
    vidmoly_enabled = bool(vidmoly_client and vidmoly_client.is_configured)

    state_path = BASE_DIR / "upload_state_english_spl26.json"
    report_path = BASE_DIR / "UPLOAD_REPORT_ENGLISH_SPL26.md"
    download_root = Path(args.download_dir) / DEFAULT_FOLDER_NAME
    download_root.mkdir(parents=True, exist_ok=True)

    dummy_abyss = AbyssClient(api_key="", logger=logger)
    state = load_state(state_path)
    uploads = state.get("uploads", {})

    # Sync already-uploaded videos from Byse.sx, MixDrop, and Vidara 'English SPL-26' folders
    byse_remote_by_idx: dict[int, str] = {}
    mixdrop_remote_by_idx: dict[int, str] = {}
    vidara_remote_by_idx: dict[int, str] = {}

    try:
        async with aiohttp.ClientSession() as b_sess:
            embed_dom = await byse_client._get_embed_domain(b_sess)
            fld_id = await byse_client.get_or_create_folder(b_sess, DEFAULT_FOLDER_NAME)
            page_no = 1
            while True:
                params: dict[str, object] = {"key": byse_client.api_key, "per_page": 100, "page": page_no}
                if fld_id:
                    params["fld_id"] = fld_id
                async with b_sess.get("https://api.byse.sx/file/list", params=params, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if resp.status != 200:
                        break
                    res = (await resp.json()).get("result") or {}
                    files = res.get("files") or []
                    for f in files:
                        title_s = str(f.get("title") or "")
                        fcode = str(f.get("file_code") or "").strip()
                        m_id = re.match(r"^\s*(\d{1,4})\b", title_s)
                        if m_id and fcode:
                            byse_remote_by_idx[int(m_id.group(1))] = f"https://{embed_dom}/e/{fcode}"
                    if page_no >= int(res.get("pages") or 1) or not files:
                        break
                    page_no += 1
        if byse_remote_by_idx:
            logger.info("Synced %d already-uploaded video(s) from Byse.sx '%s' folder.", len(byse_remote_by_idx), DEFAULT_FOLDER_NAME)
    except Exception as sync_exc:
        logger.warning("Byse.sx remote sync skipped: %s", sync_exc)

    if mixdrop_enabled and mixdrop_client is not None:
        try:
            async with aiohttp.ClientSession() as m_sess:
                m_fld = await mixdrop_client.get_or_create_folder(m_sess, DEFAULT_FOLDER_NAME)
                page_no = 1
                while True:
                    m_params: dict[str, object] = {"email": mixdrop_client.email, "key": mixdrop_client.api_key, "page": page_no}
                    if m_fld:
                        m_params["id"] = m_fld
                    async with m_sess.get(f"{mixdrop_client.API_BASE}/folderlist", params=m_params, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                        if resp.status != 200:
                            break
                        data = json.loads(await resp.text())
                        res = data.get("result") or {}
                        files = res.get("files") or []
                        for f in files:
                            title_s = str(f.get("title") or "")
                            fref = str(f.get("fileref") or "").strip()
                            url_s = str(f.get("embedurl") or f.get("url") or (f"https://mixdrop.ag/e/{fref}" if fref else "")).strip()
                            m_id = re.match(r"^\s*(\d{1,4})\b", title_s)
                            if m_id and url_s:
                                mixdrop_remote_by_idx[int(m_id.group(1))] = url_s
                        if page_no >= int(data.get("pages") or 1) or not files:
                            break
                        page_no += 1
            if mixdrop_remote_by_idx:
                logger.info("Synced %d already-uploaded video(s) from MixDrop '%s' folder.", len(mixdrop_remote_by_idx), DEFAULT_FOLDER_NAME)
        except Exception as sync_exc:
            logger.warning("MixDrop remote sync skipped: %s", sync_exc)

    if vidara_enabled and vidara_client is not None:
        try:
            async with aiohttp.ClientSession() as v_sess:
                v_fld = await vidara_client.get_or_create_folder(v_sess, DEFAULT_FOLDER_NAME)
                for scan_fld in ([v_fld, None] if v_fld else [None]):
                    page_no = 1
                    while True:
                        v_params: dict[str, object] = {"api_key": vidara_client.api_key, "page": page_no, "limit": 200}
                        if scan_fld:
                            v_params["fld_id"] = scan_fld
                        async with v_sess.get(f"{vidara_client.API_BASE}/video/list", params=v_params, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                            if resp.status != 200:
                                break
                            data = json.loads(await resp.text())
                            res = data.get("result") or {}
                            videos = res.get("videos") or []
                            for v in videos:
                                title_s = str(v.get("title") or "")
                                fcode = str(v.get("filecode") or "").strip()
                                url_s = str(v.get("link") or (f"https://vidara.so/e/{fcode}" if fcode else "")).strip()
                                m_id = re.match(r"^\s*(\d{1,4})\b", title_s)
                                if m_id and url_s:
                                    idx_val = int(m_id.group(1))
                                    if 1 <= idx_val <= 480:
                                        vidara_remote_by_idx.setdefault(idx_val, url_s)
                            if page_no >= int(res.get("total_pages") or 1) or not videos:
                                break
                            page_no += 1
            if vidara_remote_by_idx:
                logger.info("Synced %d already-uploaded video(s) from Vidara '%s' folder.", len(vidara_remote_by_idx), DEFAULT_FOLDER_NAME)
        except Exception as sync_exc:
            logger.warning("Vidara remote sync skipped: %s", sync_exc)

    all_lectures: list[LocalLecture] = []
    pending_items: list[tuple[dict, LocalLecture]] = []

    for it in items:
        idx_num = int(it["index"])
        fname = _safe_filename(idx_num, str(it["title"]))
        rel_key = f"{DEFAULT_FOLDER_NAME}/{fname}"
        local_path = download_root / fname
        lec = LocalLecture(
            path=local_path,
            rel_key=rel_key,
            subject=DEFAULT_FOLDER_NAME,
            filename=fname,
            title=clean_lecture_title(str(it["title"])),
            size=0,
            media_type="video",
        )
        all_lectures.append(lec)
        if idx_num in byse_remote_by_idx or idx_num in mixdrop_remote_by_idx or idx_num in vidara_remote_by_idx:
            rec = uploads.setdefault(rel_key, {
                "media_type": "video",
                "filename": fname,
                "subject": DEFAULT_FOLDER_NAME,
                "size": 0,
                "remote_status": "uploaded",
            })
            if idx_num in byse_remote_by_idx and not rec.get("byse_url"):
                rec["byse_url"] = byse_remote_by_idx[idx_num]
            if idx_num in mixdrop_remote_by_idx and not rec.get("mixdrop_url"):
                rec["mixdrop_url"] = mixdrop_remote_by_idx[idx_num]
            if idx_num in vidara_remote_by_idx and not rec.get("vidara_url"):
                rec["vidara_url"] = vidara_remote_by_idx[idx_num]
        if not is_record_complete(
            uploads.get(rel_key),
            "video",
            abyss_enabled=False,
            byse_enabled=True,
            mixdrop_enabled=mixdrop_enabled,
            vidara_enabled=vidara_enabled,
            vidmoly_enabled=vidmoly_enabled,
        ):
            pending_items.append((it, lec))

    logger.info(
        "English SPL-26 Queue: %d total | %d already complete | %d remaining",
        len(all_lectures),
        len(all_lectures) - len(pending_items),
        len(pending_items),
    )
    write_markdown_report(report_path, state, all_lectures)

    prefetch_count = max(1, int(getattr(args, "prefetch", 2) or 1))
    ready_q: asyncio.Queue[Optional[tuple[dict, LocalLecture]]] = asyncio.Queue(maxsize=prefetch_count)

    async def _download_one(pos: int, it: dict, lec: LocalLecture) -> Optional[tuple[dict, LocalLecture]]:
        logger.info("[%d/%d] Downloading #%s: %s", pos, len(pending_items), it["index"], lec.filename)
        try:
            if not lec.path.exists() or lec.path.stat().st_size == 0:
                src_url = str(it["url"])
                if "youtu" in src_url.lower():
                    try:
                        await asyncio.to_thread(_download_with_pytubefix, src_url, lec.path, logger)
                    except Exception as ptf_exc:
                        logger.warning("pytubefix fallback to yt-dlp for %s: %s", lec.filename, str(ptf_exc)[:150])
                        await asyncio.to_thread(_download_with_ytdlp, src_url, lec.path, logger)
                else:
                    await asyncio.to_thread(_download_with_ytdlp, src_url, lec.path, logger)
            done_lec = LocalLecture(
                path=lec.path,
                rel_key=lec.rel_key,
                subject=lec.subject,
                filename=lec.filename,
                title=lec.title,
                size=lec.path.stat().st_size,
                media_type="video",
            )
            logger.info("Downloaded %s (%s) -> queued for upload...", done_lec.filename, format_bytes(done_lec.size))
            return (it, done_lec)
        except Exception as dl_exc:
            logger.error("Download failed for #%s (%s): %s — skipping.", it["index"], lec.filename, dl_exc)
            return None

    async def _producer() -> None:
        try:
            for pos, (it, lec) in enumerate(pending_items, 1):
                res = await _download_one(pos, it, lec)
                if res is not None:
                    await ready_q.put(res)
        finally:
            await ready_q.put(None)

    producer_task = asyncio.create_task(_producer())
    try:
        while True:
            item = await ready_q.get()
            if item is None:
                break
            it, lec = item
            ok, failed = await upload_batch(
                client=dummy_abyss,
                pending=[lec],
                state=state,
                state_path=state_path,
                report_path=report_path,
                all_lectures=all_lectures,
                root_folder_name=DEFAULT_FOLDER_NAME,
                concurrency=1,
                logger=logger,
                auto_delete=(not args.keep_local),
                abyss_enabled=False,
                archive_client=None,
                catbox_client=None,
                catbox_video_split=False,
                telegram_client=None,
                byse_client=byse_client,
                mixdrop_client=mixdrop_client,
                vidara_client=vidara_client,
                vidmoly_client=vidmoly_client,
                youtube_client=None,
                dailymotion_client=None,
            )
            logger.info("Item #%s finished (ok=%d, failed=%d).", it["index"], ok, failed)
            if not args.keep_local and lec.path.exists():
                try:
                    free_gb = shutil.disk_usage(download_root).free / (1024 ** 3)
                    if free_gb < 4.0:
                        lec.path.unlink(missing_ok=True)
                        logger.warning("Low disk (%.2f GB free) — removed local file %s.", free_gb, lec.filename)
                except OSError:
                    pass
    finally:
        if not producer_task.done():
            producer_task.cancel()
            await asyncio.gather(producer_task, return_exceptions=True)

    return 0


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="English SPL-26 yt-dlp -> Byse.sx Kaggle uploader.")
    p.add_argument("--min-index", type=int, default=1)
    p.add_argument("--max-index", type=int, default=9999)
    p.add_argument("--hls-only", action="store_true", help="Only process HLS (.m3u8) videos (skip YouTube links).")
    p.add_argument("--download-dir", default=str(BASE_DIR / "english_spl26_downloads"))
    p.add_argument("--prefetch", type=int, default=2, help="Number of next videos to pre-download while uploading.")
    p.add_argument("--keep-local", action="store_true")
    p.add_argument("--verbose", action="store_true")
    return p.parse_args(argv)


def main() -> int:
    load_dotenv(BASE_DIR / ".env", override=True)
    args = parse_args()
    try:
        return asyncio.run(run_english_spl26(args))
    except KeyboardInterrupt:
        print("\nStopped cleanly by user.")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
