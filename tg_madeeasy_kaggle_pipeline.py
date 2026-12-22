"""Organised topic-by-topic Telegram -> Byse.sx + Vidara uploader for Kaggle.

Source: 'Made Easy Electronic batch' (-1003398028021) — 26 organised subject topics.
Session: tg_uploader_3.session (Govind Raj's account) by default.
Auto-deletes each video right after upload to stay well under Kaggle's 20 GB disk limit.
"""

from __future__ import annotations

import argparse
import asyncio
import html
import json
import os
import re
import sys
from pathlib import Path
from typing import Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.messages import GetForumTopicsRequest

from abyss_client import AbyssClient
from abyss_uploader import (
    LocalLecture,
    format_bytes,
    setup_logging,
    upload_batch,
    write_markdown_report,
)
from archive_catbox_client import ArchiveOrgClient, CatboxClient
from byse_client import ByseClient
from mixdrop_client import MixDropClient
from tg_quant_pipeline import _download_tg_video
from vidara_client import VidaraClient
from vidmoly_client import VidmolyClient
from youtube_client import YouTubeClient

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_CHAT_ID = -1003398028021  # Made Easy Electronic batch
DEFAULT_SESSION = "tg_uploader_3.session"
DEFAULT_FOLDER_PREFIX = "Made Easy - "
SKIP_OLD_TOPICS = {
    "Notification",
    "General",
    "《GATE》TOPIC",
    "《ESE》Topics",
    "All Lecture《GATE》",
    "All Lecture《ESE》",
}

VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".avi", ".mov", ".m4v")
TITLE_LINE_RE = re.compile(r"Video\s*Title\s*:\s*(.+)", re.I)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _is_video_msg(msg: object) -> bool:
    doc = getattr(msg, "document", None)
    if not doc:
        return False
    mime = (getattr(doc, "mime_type", "") or "").lower()
    if mime.startswith("video/"):
        return True
    for attr in getattr(doc, "attributes", []) or []:
        fn = (getattr(attr, "file_name", "") or "").lower()
        if fn.endswith(VIDEO_EXTS):
            return True
    return False


def _extract_filename(msg: object, msg_id: int, idx: int) -> str:
    caption = (getattr(msg, "message", "") or "").strip()
    m = TITLE_LINE_RE.search(caption)
    if m:
        raw = m.group(1).strip()
    else:
        raw = ""
        doc = getattr(msg, "document", None)
        for attr in getattr(doc, "attributes", []) or []:
            if hasattr(attr, "file_name") and attr.file_name:
                raw = str(attr.file_name).strip()
                break
        if not raw:
            raw = f"lecture_{msg_id}.mp4"
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", raw)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    if not cleaned.lower().endswith(VIDEO_EXTS):
        cleaned += ".mp4"
    prefix = f"{idx:02d} - "
    if not re.match(r"^\d{2,3}\s*-\s*", cleaned):
        cleaned = f"{prefix}{cleaned}"
    return cleaned


def _load_progress(path: Path) -> dict:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}


def _norm_title(s: str) -> str:
    s = html.unescape(str(s or "")).strip().lower()
    s = re.sub(r"\.(mp4|mkv|webm|avi|mov|m4v)$", "", s, flags=re.I)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _save_progress(path: Path, data: dict) -> None:
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


async def _fetch_byse_folder_titles(
    session: aiohttp.ClientSession,
    byse: ByseClient,
    folder_name: str,
) -> set[str]:
    titles: set[str] = set()
    if not byse.is_configured:
        return titles
    fld_id = await byse.get_or_create_folder(session, folder_name)
    if not fld_id:
        return titles
    page = 1
    while True:
        try:
            async with session.get(
                f"{byse.API_BASE}/file/list",
                params={"key": byse.api_key, "fld_id": fld_id, "per_page": 200, "page": page},
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                if resp.status != 200:
                    break
                data = json.loads(await resp.text())
                res_obj = data.get("result") or {}
                files = res_obj.get("videos") or res_obj.get("files") or []
                if not files:
                    break
                for f in files:
                    t = _norm_title(f.get("title") or "")
                    if t:
                        titles.add(t)
                if len(files) < 200:
                    break
                page += 1
        except Exception:
            break
    return titles


async def _fetch_vidara_folder_titles(
    session: aiohttp.ClientSession,
    vidara: VidaraClient,
    folder_name: str,
) -> set[str]:
    titles: set[str] = set()
    if not vidara.is_configured:
        return titles
    fld_id = await vidara.get_or_create_folder(session, folder_name)
    if not fld_id:
        return titles
    page = 1
    while True:
        try:
            async with session.get(
                f"{vidara.API_BASE}/video/list",
                params={"api_key": vidara.api_key, "fld_id": fld_id, "per_page": 100, "page": page},
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                if resp.status != 200:
                    break
                data = json.loads(await resp.text())
                res_obj = data.get("result") or {}
                files = res_obj.get("videos") or res_obj.get("files") or []
                if not files:
                    break
                for f in files:
                    t = _norm_title(f.get("title") or "")
                    if t:
                        titles.add(t)
                if len(files) < 100:
                    break
                page += 1
        except Exception:
            break
    return titles


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Upload Made Easy Electronic batch topic-by-topic (Kaggle ready).")
    p.add_argument("--chat-id", type=int, default=DEFAULT_CHAT_ID)
    p.add_argument("--session", default=DEFAULT_SESSION, help="Telethon session file (default: tg_uploader_3.session)")
    p.add_argument("--download-dir", default=str(BASE_DIR / "madeeasy_dl"))
    p.add_argument("--folder-prefix", default=DEFAULT_FOLDER_PREFIX)
    p.add_argument("--topics", default="", help="Comma-separated topic names to include (empty = all 26)")
    p.add_argument("--skip-topics", default="", help="Comma-separated topic names to skip")
    p.add_argument("--state-file", default=str(BASE_DIR / "madeeasy_upload_state.json"))
    p.add_argument("--report-file", default=str(BASE_DIR / "UPLOAD_REPORT_MADEEASY_ECE.md"))
    p.add_argument("--dry-run", action="store_true", help="List topics and video counts only (no downloads/uploads)")
    p.add_argument("--keep-files", action="store_true", help="Do not delete downloaded files after upload")
    return p.parse_args(argv)


async def run_madeeasy_pipeline(args: argparse.Namespace) -> int:
    load_dotenv(BASE_DIR / ".env", override=True)
    log_dir = BASE_DIR / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logger, log_path = setup_logging(log_dir)
    logger.info("Log file: %s", log_path)

    api_id = int(os.getenv("TG_API_ID", "0").strip() or "0")
    api_hash = os.getenv("TG_API_HASH", "").strip()
    if not api_id or not api_hash:
        logger.error("TG_API_ID / TG_API_HASH missing in .env")
        return 1

    string_sess = os.getenv("TG_STRING_SESSION_3", "").strip()
    sess_file = Path(args.session)
    if not sess_file.is_absolute():
        sess_file = BASE_DIR / sess_file
    if string_sess:
        tg_client = TelegramClient(StringSession(string_sess), api_id, api_hash, receive_updates=False)
    else:
        tg_client = TelegramClient(str(sess_file.with_suffix("")), api_id, api_hash, receive_updates=False)

    await tg_client.start()
    entity = await tg_client.get_entity(args.chat_id)
    logger.info("Connected to '%s' (%s)", getattr(entity, "title", args.chat_id), args.chat_id)

    res = await tg_client(GetForumTopicsRequest(peer=entity, offset_date=None, offset_id=0, offset_topic=0, limit=100))
    include_set = {x.strip().lower() for x in args.topics.split(",") if x.strip()}
    skip_set = {x.strip().lower() for x in args.skip_topics.split(",") if x.strip()}

    topics = []
    for t in reversed(res.topics):
        name = t.title.strip()
        if name in SKIP_OLD_TOPICS:
            continue
        if include_set and name.lower() not in include_set:
            continue
        if name.lower() in skip_set:
            continue
        topics.append((t.id, name))

    logger.info("Selected %d topic(s) for processing.", len(topics))

    if args.dry_run:
        grand = 0
        for tid, tname in topics:
            cnt = 0
            async for m in tg_client.iter_messages(entity, reply_to=tid, reverse=True):
                if m.action is None and _is_video_msg(m):
                    cnt += 1
            grand += cnt
            print(f"  {tname:28s} (id={tid:5d}) -> {cnt:3d} videos | folder='{args.folder_prefix}{tname}'")
        print(f"TOTAL: {len(topics)} topics | {grand} videos")
        await tg_client.disconnect()
        return 0

    use_byse = _env_bool("UPLOAD_BYSE", True)
    use_vidara = _env_bool("UPLOAD_VIDARA", True)
    use_mixdrop = _env_bool("UPLOAD_MIXDROP", False)
    use_vidmoly = _env_bool("UPLOAD_VIDMOLY", False)

    byse = ByseClient(os.getenv("BYSE_API_KEY", ""), logger=logger)
    vidara = VidaraClient(os.getenv("VIDARA_API_KEY", ""), logger=logger)
    mixdrop = MixDropClient(os.getenv("MIXDROP_EMAIL", ""), os.getenv("MIXDROP_API_KEY", ""), logger=logger)
    vidmoly = VidmolyClient(os.getenv("VIDMOLY_API_KEY", ""), logger=logger)
    abyss = AbyssClient("", logger=logger)
    archive = ArchiveOrgClient("", "", logger=logger)
    catbox = CatboxClient("", logger=logger)
    yt = YouTubeClient(BASE_DIR / "yt_token.json", logger=logger)

    state_path = Path(args.state_file)
    report_path = Path(args.report_file)
    state = _load_progress(state_path)
    dl_root = Path(args.download_dir)
    dl_root.mkdir(parents=True, exist_ok=True)

    active_targets = []
    if use_byse and byse.is_configured:
        active_targets.append("Byse.sx")
    if use_vidara and vidara.is_configured:
        active_targets.append("Vidara")
    if use_mixdrop and mixdrop.is_configured:
        active_targets.append("MixDrop")
    if use_vidmoly and vidmoly.is_configured:
        active_targets.append("Vidmoly")
    logger.info("Active upload targets: %s | Folder prefix: '%s'", ", ".join(active_targets), args.folder_prefix)

    all_lectures: list[LocalLecture] = []
    async with aiohttp.ClientSession() as http_session:
        for t_idx, (tid, tname) in enumerate(topics, start=1):
            folder_name = f"{args.folder_prefix}{tname}"
            videos = []
            async for m in tg_client.iter_messages(entity, reply_to=tid, reverse=True):
                if m.action is None and _is_video_msg(m):
                    videos.append(m)

            if not videos:
                logger.info("[%d/%d] Topic '%s' has 0 videos — skipping.", t_idx, len(topics), tname)
                continue

            byse_existing = await _fetch_byse_folder_titles(http_session, byse, folder_name) if use_byse else set()
            vidara_existing = await _fetch_vidara_folder_titles(http_session, vidara, folder_name) if use_vidara else set()

            logger.info(
                "[%d/%d] TOPIC '%s' -> folder '%s' | %d videos (Byse synced=%d, Vidara synced=%d)",
                t_idx, len(topics), tname, folder_name, len(videos), len(byse_existing), len(vidara_existing),
            )

            for v_idx, msg in enumerate(videos, start=1):
                fname = _extract_filename(msg, msg.id, v_idx)
                key = f"{folder_name}/{fname}"
                stem_l = _norm_title(fname)
                fname_l = fname.lower()

                rec = state.get(key) or {}
                byse_done = bool(rec.get("byse_url")) or (stem_l in byse_existing or fname_l in byse_existing)
                vidara_done = bool(rec.get("vidara_url")) or (stem_l in vidara_existing or fname_l in vidara_existing)
                need_byse = use_byse and byse.is_configured and not byse_done
                need_vidara = use_vidara and vidara.is_configured and not vidara_done
                need_mixdrop = use_mixdrop and mixdrop.is_configured and not rec.get("mixdrop_url")
                need_vidmoly = use_vidmoly and vidmoly.is_configured and not rec.get("vidmoly_url")

                size = int(getattr(getattr(msg, "document", None), "size", 0) or 0)
                dest = dl_root / fname
                lec = LocalLecture(
                    path=dest,
                    filename=fname,
                    title=Path(fname).stem,
                    subject=folder_name,
                    size=size,
                    rel_key=key,
                    media_type="video",
                )
                all_lectures.append(lec)

                if not (need_byse or need_vidara or need_mixdrop or need_vidmoly):
                    logger.info("  [SKIP %d/%d] Already complete: %s", v_idx, len(videos), fname)
                    continue

                logger.info("  [%d/%d] Downloading %s (%s)", v_idx, len(videos), fname, format_bytes(size))

                try:
                    await _download_tg_video(tg_client, msg, dest, logger)
                except Exception as exc:
                    logger.error("  Download failed for %s: %s — skipping.", fname, exc)
                    continue

                lec.size = dest.stat().st_size if dest.exists() else size

                try:
                    ok, failed = await upload_batch(
                        client=abyss,
                        pending=[lec],
                        state=state,
                        state_path=state_path,
                        report_path=report_path,
                        all_lectures=all_lectures,
                        root_folder_name=folder_name,
                        concurrency=1,
                        logger=logger,
                        auto_delete=not args.keep_files,
                        abyss_enabled=False,
                        byse_client=byse if need_byse else None,
                        mixdrop_client=mixdrop if need_mixdrop else None,
                        vidara_client=vidara if need_vidara else None,
                        vidmoly_client=vidmoly if need_vidmoly else None,
                    )
                    logger.info("  [%d/%d] Finished %s (ok=%d, failed=%d)", v_idx, len(videos), fname, ok, failed)
                except Exception as up_exc:
                    logger.error("  Upload error for %s: %s", fname, up_exc)
                    if not args.keep_files and dest.exists():
                        dest.unlink(missing_ok=True)
                finally:
                    write_markdown_report(report_path, state, all_lectures)

    await tg_client.disconnect()
    logger.info("ALL SELECTED TOPICS COMPLETE! Report: %s", report_path)
    return 0


def main() -> int:
    return asyncio.run(run_madeeasy_pipeline(parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
