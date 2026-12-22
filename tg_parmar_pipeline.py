"""Topic-by-topic uploader for the 8 '9 Dec' & '12-13 Dec' Parmar topics in Stutosed backup.

Reads from Stutosed backup (-1005905232045) using the new account TG_STRING_SESSION_4
(J @shikshitens) so @Bookwormislie's speed-limited main account is NOT used.

Uploads:
  - Videos -> Byse.sx + Vidara + Archive.org (+ Catbox locally without --skip-catbox)
  - PDFs   -> Archive.org (+ Catbox locally without --skip-catbox)

Auto-deletes every file right after upload and saves full clickable Markdown link lists:
  - UPLOAD_REPORT_PARMAR_VIDEOS.md
  - PDF_LINKS_PARMAR.md
"""

from __future__ import annotations

import argparse
import asyncio
import html
import json
import os
import re
import shutil
import unicodedata
from pathlib import Path
from typing import Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession

from abyss_client import AbyssClient
from abyss_uploader import (
    LocalLecture,
    format_bytes,
    setup_logging,
    upload_batch,
)
from archive_catbox_client import ArchiveOrgClient, CatboxClient
from byse_client import ByseClient
from tg_quant_pipeline import _download_tg_video
from vidara_client import VidaraClient

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_CHAT_ID = -1005905232045  # Stutosed backup
DEFAULT_SESSION = "tg_uploader_4.session"

PARMAR_TOPICS: list[tuple[int, str, str]] = [
    (3, "Parmar's Maths Toppers Batch", "parmar-maths-toppers-2026"),
    (534, "Parmar's English Toppers Batch", "parmar-english-toppers-2026"),
    (934, "Parmar's Reasoning Toppers Batch", "parmar-reasoning-toppers-2026"),
    (1234, "Parmar's GK 5.0 Toppers Batch", "parmar-gk5-toppers-2026"),
    (1559, "Parmar English SSC CGL Mains 2026", "parmar-english-mains-2026"),
    (2107, "Parmar Reasoning SSC CGL Mains 2026", "parmar-reasoning-mains-2026"),
    (2354, "Parmar Maths SSC CGL Mains 2026", "parmar-maths-mains-2026"),
    (2693, "Parmar GK SSC CGL Mains 2026", "parmar-gk-mains-2026"),
]

VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".avi", ".mov", ".m4v")


def _norm_title(s: str) -> str:
    s = html.unescape(str(s or "")).strip().lower()
    s = re.sub(r"\.(mp4|mkv|webm|avi|mov|m4v|pdf)$", "", s, flags=re.I)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _safe_filename(raw: str, msg_id: int, idx: int, default_ext: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", str(raw or "")).strip()
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    if not cleaned:
        cleaned = f"item_{msg_id}{default_ext}"
    valid_exts = VIDEO_EXTS if default_ext != ".pdf" else (".pdf",)
    if not cleaned.lower().endswith(valid_exts):
        cleaned += default_ext
    prefix = f"{idx:03d} - "
    if not re.match(r"^\d{2,4}\s*-\s*", cleaned):
        cleaned = f"{prefix}{cleaned}"
    return cleaned


_SMALL_CAPS_MAP = str.maketrans({
    "ᴀ": "a", "ʙ": "b", "ᴄ": "c", "ᴅ": "d", "ᴇ": "e", "ꜰ": "f", "ɢ": "g",
    "ʜ": "h", "ɪ": "i", "ᴊ": "j", "ᴋ": "k", "ʟ": "l", "ᴍ": "m", "ɴ": "n",
    "ᴏ": "o", "ᴘ": "p", "ǫ": "q", "ʀ": "r", "ꜱ": "s", "ᴛ": "t", "ᴜ": "u",
    "ᴠ": "v", "ᴡ": "w", "ʏ": "y", "ᴢ": "z",
})


def _to_plain_ascii_text(s: str) -> str:
    s = unicodedata.normalize("NFKC", str(s or ""))
    return s.translate(_SMALL_CAPS_MAP).strip()


def _extract_doc_name(msg: object, msg_id: int) -> str:
    cap_raw = (getattr(msg, "message", "") or "").strip()
    cap = _to_plain_ascii_text(cap_raw)
    m_title = re.search(r"title\s*:\s*(.+)", cap, re.I)
    m_topic = re.search(r"topic\s*:\s*(.+)", cap, re.I)
    topic_line = m_topic.group(1).splitlines()[0].strip() if m_topic else ""
    if m_title:
        title_line = m_title.group(1).splitlines()[0].strip()
        if title_line:
            if topic_line and topic_line.lower() not in title_line.lower():
                return f"{topic_line} - {title_line}"[:120]
            return title_line[:120]

    doc = getattr(msg, "document", None)
    for attr in getattr(doc, "attributes", []) or []:
        if hasattr(attr, "file_name") and attr.file_name:
            fn = str(attr.file_name).strip()
            if fn.lower() not in ("output.mp4", "video.mp4", "file.mp4", "output.mkv", "video.mkv"):
                return fn

    if cap:
        return cap.splitlines()[0][:100].strip()
    return f"file_{msg_id}"


def _classify_msg(msg: object) -> Optional[str]:
    if getattr(msg, "action", None) is not None:
        return None
    doc = getattr(msg, "document", None)
    if not doc:
        return None
    mime = (getattr(doc, "mime_type", "") or "").lower()
    fn = ""
    for attr in getattr(doc, "attributes", []) or []:
        if hasattr(attr, "file_name") and attr.file_name:
            fn = str(attr.file_name).lower()
            break
    if mime.startswith("video/") or fn.endswith(VIDEO_EXTS):
        return "video"
    if mime == "application/pdf" or fn.endswith(".pdf"):
        return "pdf"
    return None


def _load_json(path: Path) -> dict:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}


def _prune_download_cache(dl_root: Path, logger, max_used_pct: float = 55.0, resume_pct: float = 50.0) -> None:
    """Keep downloaded videos until disk hits max_used_pct, then evict oldest files down to resume_pct."""
    try:
        usage = shutil.disk_usage(dl_root)
        used_pct = (usage.used / usage.total) * 100.0 if usage.total > 0 else 0.0
        if used_pct < max_used_pct:
            return
        files = sorted(
            (p for p in dl_root.iterdir() if p.is_file() and not p.name.endswith(".part")),
            key=lambda p: p.stat().st_mtime,
        )
        deleted = 0
        for fp in files:
            try:
                fp.unlink(missing_ok=True)
                deleted += 1
            except Exception:
                pass
            usage = shutil.disk_usage(dl_root)
            used_pct = (usage.used / usage.total) * 100.0 if usage.total > 0 else 0.0
            if used_pct <= resume_pct:
                break
        if deleted:
            logger.info("Disk cache pruned: deleted %d oldest file(s) (disk used=%.1f%%)", deleted, used_pct)
    except Exception as exc:
        logger.warning("Disk cache prune check failed: %s", exc)


def _save_json(path: Path, data: dict) -> None:
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


async def _fetch_archive_keys(session: aiohttp.ClientSession, bucket: str) -> set[str]:
    keys: set[str] = set()
    if not bucket:
        return keys
    try:
        async with session.get(
            f"https://archive.org/metadata/{bucket}",
            timeout=aiohttp.ClientTimeout(total=30),
        ) as resp:
            if resp.status != 200:
                return keys
            data = json.loads(await resp.text())
            for f in data.get("files") or []:
                nm = str(f.get("name") or "").strip().lstrip("/")
                if nm:
                    keys.add(nm)
    except Exception:
        pass
    return keys


async def _fetch_byse_titles(session: aiohttp.ClientSession, byse: ByseClient, folder_name: str) -> set[str]:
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
                res = data.get("result") or {}
                files = res.get("videos") or res.get("files") or []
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


async def _fetch_vidara_titles(session: aiohttp.ClientSession, vidara: VidaraClient, folder_name: str) -> set[str]:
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
                res = data.get("result") or {}
                files = res.get("videos") or res.get("files") or []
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


def _write_video_report(report_path: Path, state: dict) -> None:
    lines = [
        "# Parmar (9 Dec & 12-13 Dec) — Video Links (Byse.sx + Vidara + Archive.org + Catbox)",
        "",
        "| # | Topic | Lecture | Byse.sx | Vidara | Archive.org | Catbox |",
        "|---:|---|---|---|---|---|---|",
    ]
    idx = 0
    for key, rec in sorted(state.items()):
        if not key.startswith("vid:"):
            continue
        idx += 1
        topic = rec.get("topic", "")
        title = rec.get("title", key)
        b = f"[Watch]({rec['byse_url']})" if rec.get("byse_url") else "-"
        v = f"[Watch]({rec['vidara_url']})" if rec.get("vidara_url") else "-"
        a = f"[Archive]({rec['archive_url']})" if rec.get("archive_url") else "-"
        cb_urls = rec.get("catbox_urls") or []
        cb = ", ".join(f"[P{i+1}]({u})" for i, u in enumerate(cb_urls)) if cb_urls else "-"
        lines.append(f"| {idx} | {topic} | {title} | {b} | {v} | {a} | {cb} |")
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_pdf_report(report_path: Path, state: dict) -> None:
    lines = [
        "# Parmar (9 Dec & 12-13 Dec) — PDF Links (Archive.org + Catbox)",
        "",
        "| # | Topic | Title | Size | Archive.org | Catbox |",
        "|---:|---|---|---:|---|---|",
    ]
    idx = 0
    for key, rec in sorted(state.items()):
        if not key.startswith("pdf:"):
            continue
        idx += 1
        topic = rec.get("topic", "")
        title = rec.get("title", key)
        sz = format_bytes(int(rec.get("size", 0) or 0))
        a = f"[Archive]({rec['archive_url']})" if rec.get("archive_url") else "-"
        cb = f"[Catbox]({rec['catbox_url']})" if rec.get("catbox_url") else "-"
        lines.append(f"| {idx} | {topic} | {title} | {sz} | {a} | {cb} |")
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Upload 8 exact 9/12-13 Dec Parmar topics from Stutosed backup.")
    p.add_argument("--chat-id", type=int, default=DEFAULT_CHAT_ID)
    p.add_argument("--session", default=DEFAULT_SESSION)
    p.add_argument("--download-dir", default=str(BASE_DIR / "parmar_dl"))
    p.add_argument("--mode", choices=["both", "pdfs_only", "videos_only"], default="both")
    p.add_argument("--topic-ids", default="", help="Comma-separated topic IDs (empty = all 8 exact topics)")
    p.add_argument("--skip-catbox", action="store_true", help="Skip Catbox (useful when GitHub IP gets HTTP 412)")
    p.add_argument("--state-file", default=str(BASE_DIR / "parmar_upload_state.json"))
    p.add_argument("--video-report", default=str(BASE_DIR / "UPLOAD_REPORT_PARMAR_VIDEOS.md"))
    p.add_argument("--pdf-report", default=str(BASE_DIR / "PDF_LINKS_PARMAR.md"))
    return p.parse_args(argv)


async def run_parmar_pipeline(args: argparse.Namespace) -> int:
    load_dotenv(BASE_DIR / ".env", override=True)
    log_dir = BASE_DIR / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logger, log_path = setup_logging(log_dir)
    logger.info("Parmar Pipeline (Stutosed backup @shikshitens) | Mode=%s | Log=%s", args.mode, log_path)

    api_id = int(os.getenv("TG_API_ID", "0").strip() or "0")
    api_hash = os.getenv("TG_API_HASH", "").strip()
    if not api_id or not api_hash:
        logger.error("TG_API_ID / TG_API_HASH missing in .env")
        return 1

    string_sess = os.getenv("TG_STRING_SESSION_4", "").strip()
    sess_file = Path(args.session)
    if not sess_file.is_absolute():
        sess_file = BASE_DIR / sess_file
    if string_sess:
        tg = TelegramClient(StringSession(string_sess), api_id, api_hash, receive_updates=False)
    else:
        tg = TelegramClient(str(sess_file.with_suffix("")), api_id, api_hash, receive_updates=False)

    await tg.start()
    me = await tg.get_me()
    entity = await tg.get_entity(args.chat_id)
    logger.info("Connected as @%s (id=%s) -> '%s'", getattr(me, "username", None) or me.first_name, me.id, getattr(entity, "title", args.chat_id))

    byse = ByseClient(os.getenv("BYSE_API_KEY", ""), logger=logger)
    vidara = VidaraClient(os.getenv("VIDARA_API_KEY", ""), logger=logger)
    archive_key = os.getenv("ARCHIVE_ACCESS_KEY", "")
    archive_secret = os.getenv("ARCHIVE_SECRET_KEY", "")
    catbox = CatboxClient(os.getenv("CATBOX_USERHASH", ""), logger=logger)
    abyss = AbyssClient("", logger=logger)

    state_path = Path(args.state_file)
    state = _load_json(state_path)
    dl_root = Path(args.download_dir)
    dl_root.mkdir(parents=True, exist_ok=True)
    vid_report = Path(args.video_report)
    pdf_report = Path(args.pdf_report)

    id_filter = {int(x.strip()) for x in args.topic_ids.split(",") if x.strip().isdigit()}
    selected = [t for t in PARMAR_TOPICS if not id_filter or t[0] in id_filter]
    logger.info("Selected %d Parmar topic(s).", len(selected))

    async with aiohttp.ClientSession() as http:
        for t_idx, (tid, tname, bucket_slug) in enumerate(selected, start=1):
            archive_vid = ArchiveOrgClient(archive_key, archive_secret, video_bucket=f"{bucket_slug}-videos", pdf_bucket=f"{bucket_slug}-pdfs", logger=logger)
            videos: list = []
            pdfs: list = []
            async for m in tg.iter_messages(entity, reply_to=tid, reverse=True):
                kind = _classify_msg(m)
                if kind == "video":
                    videos.append(m)
                elif kind == "pdf":
                    pdfs.append(m)

            logger.info("[%d/%d] TOPIC '%s' | Videos=%d | PDFs=%d", t_idx, len(selected), tname, len(videos), len(pdfs))

            if args.mode in ("both", "pdfs_only") and pdfs:
                for p_idx, msg in enumerate(pdfs, start=1):
                    fname = _safe_filename(_extract_doc_name(msg, msg.id), msg.id, p_idx, ".pdf")
                    key = f"pdf:{tid}:{msg.id}"
                    rec = state.get(key) or {"topic": tname, "title": Path(fname).stem, "msg_id": msg.id, "size": int(getattr(msg.document, "size", 0) or 0)}
                    need_arch = archive_vid.is_configured and not rec.get("archive_url")
                    need_cb = (not args.skip_catbox) and catbox.is_configured and not rec.get("catbox_url")
                    if not (need_arch or need_cb):
                        continue

                    dest = dl_root / fname
                    try:
                        await _download_tg_video(tg, msg, dest, logger)
                        rec["size"] = dest.stat().st_size if dest.exists() else rec["size"]
                        if need_arch:
                            ok_a, url_a, err_a = await archive_vid.upload_file(
                                dest,
                                f"{bucket_slug}/{fname}",
                                is_video=False,
                                title=rec["title"],
                                session=http,
                            )
                            if (not ok_a) and err_a and ("BadContent" in err_a or "Syntax error" in err_a or "HTTP 400" in err_a):
                                logger.info("  Retrying PDF on Archive.org as raw data (%s)...", fname)
                                ok_a, url_a, err_a = await archive_vid.upload_file(
                                    dest,
                                    f"{bucket_slug}/{fname}",
                                    is_video=False,
                                    title=rec["title"],
                                    content_type="application/octet-stream",
                                    archive_mediatype="data",
                                    session=http,
                                )
                            if ok_a and url_a:
                                rec["archive_url"] = url_a
                            else:
                                logger.warning("  PDF Archive failed (%s): %s", fname, err_a)
                        if need_cb:
                            ok_c, url_c, err_c = await catbox.upload_pdf(dest, session=http)
                            if ok_c and url_c:
                                rec["catbox_url"] = url_c
                            else:
                                logger.warning("  PDF Catbox failed (%s): %s", fname, err_c)
                        state[key] = rec
                        _save_json(state_path, state)
                        _write_pdf_report(pdf_report, state)
                        logger.info(
                            "  [PDF %d/%d] %s | Archive=%s | Catbox=%s",
                            p_idx, len(pdfs), fname[:45],
                            "OK" if rec.get("archive_url") else "FAIL",
                            "OK" if rec.get("catbox_url") else ("SKIP" if args.skip_catbox else "FAIL"),
                        )
                    except Exception as exc:
                        logger.error("  PDF error (%s): %s", fname, exc)
                    finally:
                        dest.unlink(missing_ok=True)

            if args.mode in ("both", "videos_only") and videos:
                byse_existing = await _fetch_byse_titles(http, byse, tname)
                vidara_existing = await _fetch_vidara_titles(http, vidara, tname)
                archive_existing = await _fetch_archive_keys(http, archive_vid.video_bucket)
                logger.info(
                    "  Synced '%s' -> Byse=%d, Vidara=%d, Archive=%d",
                    tname, len(byse_existing), len(vidara_existing), len(archive_existing),
                )

                for v_idx, msg in enumerate(videos, start=1):
                    fname = _safe_filename(_extract_doc_name(msg, msg.id), msg.id, v_idx, ".mp4")
                    key = f"vid:{tid}:{msg.id}"
                    norm = _norm_title(fname)
                    arch_clean_key = re.sub(r"[^A-Za-z0-9._/\-]", "_", f"{bucket_slug}/{fname}").lstrip("/")
                    rec = state.get(key) or {"topic": tname, "title": Path(fname).stem, "msg_id": msg.id}
                    need_byse = byse.is_configured and not (rec.get("byse_url") or norm in byse_existing)
                    need_vidara = vidara.is_configured and not (rec.get("vidara_url") or norm in vidara_existing)
                    need_arch = archive_vid.is_configured and not (rec.get("archive_url") or arch_clean_key in archive_existing)
                    need_cb = (not args.skip_catbox) and catbox.is_configured and not rec.get("catbox_urls")
                    if not (need_byse or need_vidara or need_arch or need_cb):
                        logger.info("  [SKIP VID %d/%d] %s", v_idx, len(videos), fname)
                        continue

                    size = int(getattr(getattr(msg, "document", None), "size", 0) or 0)
                    dest = dl_root / fname
                    try:
                        if dest.exists() and size > 0 and dest.stat().st_size == size:
                            logger.info("  [VID %d/%d] Reusing cached %s (%s)", v_idx, len(videos), fname, format_bytes(size))
                        else:
                            _prune_download_cache(dl_root, logger)
                            logger.info("  [VID %d/%d] Downloading %s (%s)", v_idx, len(videos), fname, format_bytes(size))
                            await _download_tg_video(tg, msg, dest, logger)
                        lec = LocalLecture(
                            path=dest,
                            filename=fname,
                            title=Path(fname).stem,
                            subject=tname,
                            size=dest.stat().st_size if dest.exists() else size,
                            rel_key=key,
                            media_type="video",
                        )
                        if need_byse or need_vidara:
                            await upload_batch(
                                client=abyss,
                                pending=[lec],
                                state=state,
                                state_path=state_path,
                                report_path=vid_report,
                                all_lectures=[lec],
                                root_folder_name=tname,
                                concurrency=1,
                                logger=logger,
                                auto_delete=False,
                                abyss_enabled=False,
                                byse_client=byse if need_byse else None,
                                vidara_client=vidara if need_vidara else None,
                            )
                            rec = state.get(key) or rec
                            rec["topic"] = tname
                            rec["title"] = Path(fname).stem

                        if need_arch and dest.exists():
                            ok_a, url_a, err_a = await archive_vid.upload_file(
                                dest,
                                f"{bucket_slug}/{fname}",
                                is_video=True,
                                title=rec["title"],
                                session=http,
                            )
                            if ok_a and url_a:
                                rec["archive_url"] = url_a
                            else:
                                logger.warning("  VID Archive failed (%s): %s", fname, err_a)

                        if need_cb and dest.exists():
                            ok_c, urls_c, err_c = await catbox.upload_video_split(dest, session=http)
                            if ok_c and urls_c:
                                rec["catbox_urls"] = urls_c
                            else:
                                logger.warning("  VID Catbox failed (%s): %s", fname, err_c)

                        state[key] = rec
                        _save_json(state_path, state)
                        _write_video_report(vid_report, state)
                        logger.info(
                            "  [VID %d/%d DONE] %s | Byse=%s Vidara=%s Archive=%s",
                            v_idx, len(videos), fname[:45],
                            "OK" if (rec.get("byse_url") or norm in byse_existing) else "-",
                            "OK" if (rec.get("vidara_url") or norm in vidara_existing) else "-",
                            "OK" if rec.get("archive_url") else "-",
                        )
                    except Exception as exc:
                        logger.error("  VID error (%s): %s", fname, exc)
                    finally:
                        _prune_download_cache(dl_root, logger)

    await tg.disconnect()
    _write_pdf_report(pdf_report, state)
    _write_video_report(vid_report, state)
    logger.info("PARMAR PIPELINE COMPLETE! Video report: %s | PDF report: %s", vid_report, pdf_report)
    return 0


def main() -> int:
    return asyncio.run(run_parmar_pipeline(parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
