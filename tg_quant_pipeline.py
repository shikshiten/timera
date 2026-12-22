"""Continuous Telegram Quant batch downloader + multi-target uploader (no Abyss)."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession

try:
    from FastTelethonhelper import download_file as fast_download_file
    HAS_FAST_DOWNLOAD = True
except ImportError:
    HAS_FAST_DOWNLOAD = False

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
from archive_catbox_client import ArchiveOrgClient, CatboxClient
from byse_client import ByseClient
from mixdrop_client import MixDropClient
from vidara_client import VidaraClient
from vidmoly_client import VidmolyClient
from youtube_client import YouTubeClient

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_CHANNEL_ID = -1004311147240
DEFAULT_MIN_MSG_ID = 1155
DEFAULT_MAX_MSG_ID = 2199
DEFAULT_BATCH_NAME = "Quant - Arthakosh Academy"


def _safe_filename(raw_name: str, msg_id: int) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", raw_name).strip()
    if not cleaned:
        cleaned = f"lecture_{msg_id}.mp4"
    if not cleaned.lower().endswith((".mp4", ".mkv", ".webm", ".avi", ".mov")):
        cleaned += ".mp4"
    prefix = f"{msg_id:04d} - "
    if not cleaned.startswith(prefix):
        cleaned = f"{prefix}{cleaned}"
    return cleaned


async def _download_tg_video(
    client: TelegramClient,
    msg: object,
    dest_path: Path,
    logger: logging.Logger,
) -> Path:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_suffix(dest_path.suffix + ".part")

    last_pct = -1
    is_kaggle_batch = os.getenv("KAGGLE_KERNEL_RUN_TYPE", "").lower() == "batch"
    step_pct = 25 if is_kaggle_batch else 5

    def prog_cb(current: int, total: int) -> None:
        nonlocal last_pct
        if not total or total <= 0:
            return
        pct = int(current * 100 / total)
        if pct >= last_pct + step_pct or current >= total:
            last_pct = pct
            if is_kaggle_batch:
                logger.info("Downloading %s: %d%% (%s / %s)", dest_path.name, pct, format_bytes(current), format_bytes(total))
            elif "ipykernel" in sys.modules:
                from IPython.display import clear_output
                clear_output(wait=True)
                filled = max(0, min(20, pct // 5))
                bar = f"[{'█' * filled}{'░' * (20 - filled)}]"
                print(f"Downloading {dest_path.name}\n  Telegram : {bar} {pct:3d}% ({format_bytes(current)} / {format_bytes(total)})", flush=True)
            else:
                logger.info("Downloading %s: %d%% (%s / %s)", dest_path.name, pct, format_bytes(current), format_bytes(total))

    for attempt in range(1, 4):
        try:
            if HAS_FAST_DOWNLOAD:
                try:
                    downloaded = await fast_download_file(
                        client=client,
                        document=msg.document,  # type: ignore[attr-defined]
                        reply=None,
                        progress_bar_function=prog_cb,
                        file_name=str(part_path),
                    )
                    dl_path = Path(downloaded) if downloaded else part_path
                    if dl_path.exists():
                        dl_path.replace(dest_path)
                        return dest_path
                except Exception as exc:
                    logger.debug("FastTelethon download skipped (%s); using standard download.", exc)

            doc_media = getattr(msg, "document", None)
            if doc_media is not None:
                await client.download_file(
                    doc_media,
                    file=str(part_path),
                    file_size=getattr(doc_media, "size", None),
                    progress_callback=prog_cb,
                )
            else:
                await client.download_media(msg, file=str(part_path), progress_callback=prog_cb)
            part_path.replace(dest_path)
            return dest_path
        except (Exception, asyncio.CancelledError) as exc:
            err_txt = str(exc).lower()
            if "file reference has expired" in err_txt or exc.__class__.__name__ == "FileReferenceExpiredError":
                try:
                    chat_ref = getattr(msg, "chat_id", None) or getattr(msg, "peer_id", None)
                    msg_id = getattr(msg, "id", None)
                    if chat_ref is not None and msg_id is not None:
                        fresh = await client.get_messages(chat_ref, ids=msg_id)
                        if fresh is not None and getattr(fresh, "document", None) is not None:
                            msg = fresh
                            logger.info("Refreshed expired Telegram file_reference for %s (msg #%s)", dest_path.name, msg_id)
                except Exception as ref_exc:
                    logger.warning("Could not refresh file_reference for %s: %s", dest_path.name, ref_exc)
            if attempt >= 3:
                raise RuntimeError(f"Telegram download failed after 3 attempts: {exc}") from exc
            logger.warning("Telegram download interrupted (%s); retrying (%d/3)...", exc.__class__.__name__, attempt)
            await asyncio.sleep(3.0 * attempt)
            if not client.is_connected():
                await client.connect()
    return dest_path


async def run_quant_pipeline(args: argparse.Namespace) -> int:
    log_dir = BASE_DIR / "logs"
    logger, log_path = setup_logging(log_dir, verbose=args.verbose)
    logger.info("Quant Pipeline initialized | Channel: %s | Range: %d..%d | Log: %s", args.channel_id, args.min_id, args.max_id, log_path)

    folder_name = (getattr(args, "folder_name", "") or "Quant").strip() or "Quant"
    folder_slug = re.sub(r"[^a-z0-9]+", "_", folder_name.lower()).strip("_") or "quant"
    state_path = BASE_DIR / ("upload_state_quant.json" if folder_name == "Quant" else f"upload_state_{folder_slug}.json")
    report_path = BASE_DIR / ("UPLOAD_REPORT_QUANT.md" if folder_name == "Quant" else f"UPLOAD_REPORT_{folder_slug.upper()}.md")
    download_root = Path(args.download_dir) / folder_name
    download_root.mkdir(parents=True, exist_ok=True)

    tg_api_id_str = os.getenv("TG_API_ID", "").strip()
    tg_api_hash = os.getenv("TG_API_HASH", "").strip()
    tg_string_session = os.getenv("TG_STRING_SESSION", "").strip()
    tg_session_name = os.getenv("TG_SESSION_FILE", "tg_uploader.session").strip()
    tg_session_path = Path(tg_session_name) if Path(tg_session_name).is_absolute() else (BASE_DIR / tg_session_name)
    if not (tg_api_id_str.isdigit() and tg_api_hash and (tg_string_session or tg_session_path.exists())):
        logger.error("Missing Telegram read credentials (check TG_API_ID, TG_API_HASH, TG_STRING_SESSION or tg_uploader.session).")
        return 1

    if tg_string_session:
        tg_reader = TelegramClient(StringSession(tg_string_session), int(tg_api_id_str), tg_api_hash)
    else:
        tg_reader = TelegramClient(str(tg_session_path.with_suffix("")), int(tg_api_id_str), tg_api_hash)
    await tg_reader.connect()
    if not await tg_reader.is_user_authorized():
        logger.error("Telegram session is not authorized.")
        await tg_reader.disconnect()
        return 1

    archive_client: Optional[ArchiveOrgClient] = None
    if not args.no_archive:
        archive_client = ArchiveOrgClient(
            access_key=os.getenv("ARCHIVE_ACCESS_KEY", ""),
            secret_key=os.getenv("ARCHIVE_SECRET_KEY", ""),
            video_bucket=os.getenv("ARCHIVE_QUANT_BUCKET", "quant-arthakosh-lectures"),
            pdf_bucket=os.getenv("ARCHIVE_PDF_BUCKET", "stutosed-course-pdfs"),
            logger=logger,
        )
    archive_enabled = bool(archive_client and archive_client.is_configured)

    catbox_client: Optional[CatboxClient] = None
    if not args.no_catbox:
        catbox_client = CatboxClient(userhash=os.getenv("CATBOX_USERHASH", ""), logger=logger)
    catbox_enabled = bool(catbox_client and catbox_client.is_configured)

    byse_client: Optional[ByseClient] = None
    if not args.no_byse:
        byse_client = ByseClient(api_key=os.getenv("BYSE_API_KEY", ""), logger=logger)
    byse_enabled = bool(byse_client and byse_client.is_configured)

    mixdrop_client: Optional[MixDropClient] = None
    if os.getenv("UPLOAD_MIXDROP", "true").strip().lower() not in {"0", "false", "no"}:
        mixdrop_client = MixDropClient(
            email=os.getenv("MIXDROP_EMAIL", ""),
            api_key=os.getenv("MIXDROP_API_KEY", ""),
            logger=logger,
        )
    mixdrop_enabled = bool(mixdrop_client and mixdrop_client.is_configured)

    vidara_client: Optional[VidaraClient] = None
    if os.getenv("UPLOAD_VIDARA", "true").strip().lower() not in {"0", "false", "no"}:
        vidara_client = VidaraClient(api_key=os.getenv("VIDARA_API_KEY", ""), logger=logger)
    vidara_enabled = bool(vidara_client and vidara_client.is_configured)

    vidmoly_client: Optional[VidmolyClient] = None
    if os.getenv("UPLOAD_VIDMOLY", "true").strip().lower() not in {"0", "false", "no"}:
        vidmoly_client = VidmolyClient(api_key=os.getenv("VIDMOLY_API_KEY", ""), logger=logger)
    vidmoly_enabled = bool(vidmoly_client and vidmoly_client.is_configured)

    youtube_client: Optional[YouTubeClient] = None
    if not args.no_youtube:
        yt_tok = os.getenv("YT_TOKEN_FILE", "yt_token.json").strip()
        yt_tok_path = Path(yt_tok) if Path(yt_tok).is_absolute() else (BASE_DIR / yt_tok)
        youtube_client = YouTubeClient(
            token_path=yt_tok_path,
            privacy_status=os.getenv("YT_PRIVACY", "unlisted"),
            logger=logger,
        )
    youtube_enabled = bool(youtube_client and youtube_client.is_configured)

    # Dummy AbyssClient (abyss_enabled=False so Abyss is completely skipped)
    dummy_abyss = AbyssClient(api_key="", logger=logger)
    state = load_state(state_path)

    byse_remote_by_msgid: dict[int, str] = {}
    mixdrop_remote_by_msgid: dict[int, str] = {}
    vidara_remote_by_msgid: dict[int, str] = {}

    if byse_enabled and byse_client:
        try:
            async with aiohttp.ClientSession() as b_sess:
                embed_dom = await byse_client._get_embed_domain(b_sess)
                fld_id = await byse_client.get_or_create_folder(b_sess, folder_name)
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
                            m_id = re.match(r"^\s*(\d{3,5})\b", title_s)
                            if m_id and fcode:
                                byse_remote_by_msgid[int(m_id.group(1))] = f"https://{embed_dom}/e/{fcode}"
                        pages = int(res.get("pages") or 1)
                        if page_no >= pages or not files:
                            break
                        page_no += 1
            if byse_remote_by_msgid:
                logger.info("Synced %d already-uploaded video(s) from Byse.sx '%s' folder.", len(byse_remote_by_msgid), folder_name)
        except Exception as sync_exc:
            logger.warning("Byse.sx remote sync skipped: %s", sync_exc)

    if mixdrop_enabled and mixdrop_client:
        try:
            async with aiohttp.ClientSession() as m_sess:
                m_fld = await mixdrop_client.get_or_create_folder(m_sess, folder_name)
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
                            m_id = re.match(r"^\s*(\d{3,5})\b", title_s)
                            if m_id and url_s:
                                mixdrop_remote_by_msgid[int(m_id.group(1))] = url_s
                        if page_no >= int(data.get("pages") or 1) or not files:
                            break
                        page_no += 1
            if mixdrop_remote_by_msgid:
                logger.info("Synced %d already-uploaded video(s) from MixDrop '%s' folder.", len(mixdrop_remote_by_msgid), folder_name)
        except Exception as sync_exc:
            logger.warning("MixDrop remote sync skipped: %s", sync_exc)

    if vidara_enabled and vidara_client:
        try:
            async with aiohttp.ClientSession() as v_sess:
                v_fld = await vidara_client.get_or_create_folder(v_sess, folder_name)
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
                                m_id = re.match(r"^\s*(\d{3,5})\b", title_s)
                                if m_id and url_s:
                                    mid_val = int(m_id.group(1))
                                    if args.min_id <= mid_val <= args.max_id:
                                        vidara_remote_by_msgid.setdefault(mid_val, url_s)
                            if page_no >= int(res.get("total_pages") or 1) or not videos:
                                break
                            page_no += 1
            if vidara_remote_by_msgid:
                logger.info("Synced %d already-uploaded video(s) from Vidara '%s' folder.", len(vidara_remote_by_msgid), folder_name)
        except Exception as sync_exc:
            logger.warning("Vidara remote sync skipped: %s", sync_exc)

    try:
        entity = await tg_reader.get_entity(args.channel_id)
        logger.info("Connected to source channel: %s", getattr(entity, "title", args.channel_id))

        video_msgs = []
        async for msg in tg_reader.iter_messages(
            entity,
            min_id=args.min_id - 1,
            max_id=args.max_id + 1,
            reverse=True,
        ):
            if msg.video or (msg.document and (msg.document.mime_type or "").startswith("video/")):
                video_msgs.append(msg)

        logger.info("Found %d video(s) in range %d..%d.", len(video_msgs), args.min_id, args.max_id)

        all_lectures: list[LocalLecture] = []
        pending_msgs: list[tuple[object, LocalLecture]] = []
        uploads = state.get("uploads", {})

        for msg in video_msgs:
            raw_name = getattr(msg.file, "name", None) or f"lecture_{msg.id}.mp4"
            fname = _safe_filename(raw_name, msg.id)
            size = int(msg.document.size) if msg.document else 0
            rel_key = f"{folder_name}/{fname}"
            local_path = download_root / fname
            lec = LocalLecture(
                path=local_path,
                rel_key=rel_key,
                subject=folder_name,
                filename=fname,
                title=clean_lecture_title(raw_name),
                size=size,
                media_type="video",
            )
            all_lectures.append(lec)
            if msg.id in byse_remote_by_msgid or msg.id in mixdrop_remote_by_msgid or msg.id in vidara_remote_by_msgid:
                rec = uploads.setdefault(rel_key, {
                    "media_type": "video",
                    "filename": fname,
                    "subject": folder_name,
                    "size": size,
                    "remote_status": "uploaded",
                })
                if msg.id in byse_remote_by_msgid and not rec.get("byse_url"):
                    rec["byse_url"] = byse_remote_by_msgid[msg.id]
                if msg.id in mixdrop_remote_by_msgid and not rec.get("mixdrop_url"):
                    rec["mixdrop_url"] = mixdrop_remote_by_msgid[msg.id]
                if msg.id in vidara_remote_by_msgid and not rec.get("vidara_url"):
                    rec["vidara_url"] = vidara_remote_by_msgid[msg.id]
            if args.skip_existing_byse and msg.id in byse_remote_by_msgid:
                continue
            if not is_record_complete(
                uploads.get(rel_key),
                "video",
                abyss_enabled=False,
                archive_enabled=archive_enabled,
                catbox_video_enabled=catbox_enabled,
                telegram_enabled=False,
                byse_enabled=byse_enabled,
                mixdrop_enabled=mixdrop_enabled,
                vidara_enabled=vidara_enabled,
                vidmoly_enabled=vidmoly_enabled,
                youtube_enabled=youtube_enabled,
            ):
                pending_msgs.append((msg, lec))

        logger.info(
            "Quant Queue: %d total | %d already complete | %d remaining",
            len(all_lectures),
            len(all_lectures) - len(pending_msgs),
            len(pending_msgs),
        )
        write_markdown_report(report_path, state, all_lectures)

        for idx, (msg, lec) in enumerate(pending_msgs, 1):
            logger.info("[%d/%d] Processing msg #%d: %s (%s)", idx, len(pending_msgs), msg.id, lec.filename, format_bytes(lec.size))
            if not lec.path.exists() or lec.path.stat().st_size != lec.size:
                try:
                    await _download_tg_video(tg_reader, msg, lec.path, logger)
                except Exception as dl_exc:
                    logger.error("Download failed for msg #%d (%s): %s — continuing to next.", msg.id, lec.filename, dl_exc)
                    continue

            ok, failed = await upload_batch(
                client=dummy_abyss,
                pending=[lec],
                state=state,
                state_path=state_path,
                report_path=report_path,
                all_lectures=all_lectures,
                root_folder_name=DEFAULT_BATCH_NAME,
                concurrency=1,
                logger=logger,
                auto_delete=(not args.keep_local),
                abyss_enabled=False,
                archive_client=archive_client,
                catbox_client=catbox_client,
                catbox_video_split=catbox_enabled,
                telegram_client=None,
                byse_client=byse_client,
                mixdrop_client=mixdrop_client,
                vidara_client=vidara_client,
                vidmoly_client=vidmoly_client,
                youtube_client=youtube_client,
                dailymotion_client=None,
            )
            logger.info("Item #%d finished (ok=%d, failed=%d). Report updated: %s", msg.id, ok, failed, report_path)
            if not args.keep_local and lec.path.exists():
                try:
                    free_gb = shutil.disk_usage(download_root).free / (1024 ** 3)
                    if free_gb < 4.0:
                        lec.path.unlink(missing_ok=True)
                        logger.warning("Low disk (%.2f GB free) — removed local file %s.", free_gb, lec.filename)
                except OSError:
                    pass

        return 0
    finally:
        await tg_reader.disconnect()


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Continuous Telegram Quant video downloader + multi-target uploader.")
    p.add_argument("--channel-id", type=int, default=DEFAULT_CHANNEL_ID)
    p.add_argument("--min-id", type=int, default=DEFAULT_MIN_MSG_ID)
    p.add_argument("--max-id", type=int, default=DEFAULT_MAX_MSG_ID)
    p.add_argument("--download-dir", default=str(BASE_DIR / "quant_downloads"))
    p.add_argument("--folder-name", default="Quant", help="Target folder name on Byse.sx / MixDrop / Vidara.")
    p.add_argument("--keep-local", action="store_true")
    p.add_argument("--no-archive", action="store_true")
    p.add_argument("--no-catbox", action="store_true")
    p.add_argument("--no-byse", action="store_true")
    p.add_argument("--no-youtube", action="store_true")
    p.add_argument("--skip-existing-byse", action="store_true", help="Skip videos already present in Byse.sx Quant folder.")
    p.add_argument("--verbose", action="store_true")
    return p.parse_args(argv)


def main() -> int:
    load_dotenv(BASE_DIR / ".env", override=True)
    args = parse_args()
    try:
        return asyncio.run(run_quant_pipeline(args))
    except KeyboardInterrupt:
        print("\nStopped cleanly by user.")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
