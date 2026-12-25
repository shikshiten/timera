"""Abyss Lecture Uploader with live progress bars, structured logs, remote deduplication, and resume state."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import logging
import os
import re
import sys
import time
import unicodedata
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Optional

from colorama import Fore, Style, init as colorama_init
from dotenv import load_dotenv
import aiohttp
from tqdm import tqdm

from abyss_client import AbyssClient, RemoteFile, normalize_filename
from archive_catbox_client import ArchiveOrgClient, CatboxClient
from archive_web_client import ArchiveWebClient
from byse_client import ByseClient
from dailymotion_client import DailymotionClient
from mixdrop_client import MixDropClient
from telegram_backup_client import TelegramBackupClient, build_telegram_caption
from vidara_client import VidaraClient
from vidmoly_client import VidmolyClient
from youtube_client import YouTubeClient


if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

colorama_init(autoreset=True)

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_SOURCE_DIR = r"C:\Users\Shikshiten\Documents\Google Antigravity\bault\downloads\PERFECTION_12"
DEFAULT_VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".avi", ".mov")
IGNORED_DIRS = {"temp_pdfs", "old_lectures_archive", "__pycache__"}

BATCH_PRESETS: dict[str, dict[str, str]] = {
    "english": {
        "source": r"C:\Users\Shikshiten\Documents\Google Antigravity\cr will down stutosed\downloads\English Language & Comprehension",
        "root_folder": "English Language & Comprehension",
        "state_file": "upload_state_english.json",
        "report_file": "UPLOAD_REPORT_ENGLISH.md",
    },
    "perfection12": {
        "source": r"C:\Users\Shikshiten\Documents\Google Antigravity\bault\downloads\PERFECTION_12",
        "root_folder": "Perfection 12.0 2026",
        "state_file": "upload_state_perfection12.json",
        "report_file": "UPLOAD_REPORT_PERFECTION_12.md",
    },
    "new_batch": {
        "source": r"C:\Users\Shikshiten\Documents\Google Antigravity\bault\downloads\NEW_BATCH",
        "root_folder": "NEW_BATCH",
        "state_file": "upload_state.json",
        "report_file": "UPLOAD_REPORT.md",
    },
}

SMALL_CAPS_CHARS = {
    "ᴀ": "a", "ʙ": "b", "ᴄ": "c", "ᴅ": "d", "ᴇ": "e", "ꜰ": "f", "ғ": "f",
    "ɢ": "g", "ʜ": "h", "ɪ": "i", "ᴊ": "j", "ᴋ": "k", "ʟ": "l", "ᴍ": "m",
    "ɴ": "n", "ᴏ": "o", "ᴘ": "p", "ǫ": "q", "ʀ": "r", "ꜱ": "s", "ᴛ": "t",
    "ᴜ": "u", "ᴠ": "v", "ᴡ": "w", "ʏ": "y", "ᴢ": "z",
}
SMALL_CAPS_MAP = str.maketrans(SMALL_CAPS_CHARS)


def format_bytes(num_bytes: int) -> str:
    """Human-readable byte formatting."""
    if num_bytes <= 0:
        return "0 B"
    val = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024.0:
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{val:.2f} PB"


def clean_subject_name(folder_name: str) -> str:
    """Normalize strikethroughs, Unicode small-caps, tree prefixes, and whitespace in subject names."""
    raw = folder_name.replace("\u0336", "")
    has_small_caps = any(ch in SMALL_CAPS_CHARS for ch in raw)
    cleaned = unicodedata.normalize("NFKC", raw).translate(SMALL_CAPS_MAP)
    cleaned = re.sub(r"^[├└│─—\-\s]+", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if has_small_caps and cleaned == cleaned.lower():
        cleaned = " ".join(w.capitalize() if w.isalpha() or "." in w else w for w in cleaned.split())
    if cleaned.lower() in {"new_batch", "perfection_12", "perfection 12", "downloads", ""}:
        return "General"
    return cleaned


def clean_lecture_title(filename: str) -> str:
    """Strip leading numbering prefix and extension for clean display titles."""
    stem = Path(filename).stem
    return re.sub(r"^\d+\s*-\s*", "", stem).strip() or stem


@dataclass
class LocalLecture:
    path: Path
    filename: str
    title: str
    subject: str
    size: int
    rel_key: str
    media_type: str = "video"


@dataclass
class ScanSummary:
    lectures: list[LocalLecture]
    skipped_partial: int = 0
    skipped_non_video: int = 0


class TqdmLoggingHandler(logging.Handler):
    """Route console log lines through tqdm.write so live progress bars stay intact."""

    LEVEL_COLORS = {
        logging.DEBUG: Fore.LIGHTBLACK_EX,
        logging.INFO: Fore.CYAN,
        logging.WARNING: Fore.YELLOW,
        logging.ERROR: Fore.RED,
        logging.CRITICAL: Fore.RED + Style.BRIGHT,
    }

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
            color = self.LEVEL_COLORS.get(record.levelno, "")
            tqdm.write(f"{color}{msg}{Style.RESET_ALL}")
        except Exception:
            self.handleError(record)


def setup_logging(log_dir: Path, verbose: bool = False) -> tuple[logging.Logger, Path]:
    """Configure both persistent file logging and tqdm-safe console logging."""
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"abyss_upload_{datetime.now().strftime('%Y%m%d')}.log"

    logger = logging.getLogger("abyss_uploader")
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    logger.propagate = False

    file_fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(file_fmt)
    logger.addHandler(fh)

    console_fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    ch = TqdmLoggingHandler()
    ch.setLevel(logging.DEBUG if verbose else logging.INFO)
    ch.setFormatter(console_fmt)
    logger.addHandler(ch)

    # Keep Telethon/FastTelethon internal reconnect chatter out of stdout/tqdm
    logging.getLogger("telethon").setLevel(logging.ERROR)
    logging.getLogger("FastTelethon").setLevel(logging.ERROR)

    return logger, log_path


def scan_lectures(
    source_dir: Path,
    video_exts: tuple[str, ...] = DEFAULT_VIDEO_EXTS,
    include_pdfs: bool = False,
) -> ScanSummary:
    """Recursively scan source_dir for completed video lectures (and optionally PDFs)."""
    if not source_dir.exists():
        raise FileNotFoundError(f"Source directory not found: {source_dir}")

    lectures: list[LocalLecture] = []
    skipped_partial = 0
    skipped_non_video = 0
    exts_lower = tuple(e.lower() for e in video_exts)

    for root, dirs, files in os.walk(source_dir):
        dirs[:] = sorted(d for d in dirs if d.lower() not in IGNORED_DIRS)
        root_path = Path(root)
        rel_dir = root_path.relative_to(source_dir)
        subject = clean_subject_name(rel_dir.parts[0]) if rel_dir.parts else "General"

        for fname in sorted(files):
            lower = fname.lower()
            if (
                lower.endswith(".part")
                or lower.endswith(".tmp")
                or lower.endswith(".crdownload")
                or ".temp." in lower
            ):
                skipped_partial += 1
                continue

            if lower.endswith(exts_lower):
                media_type = "video"
            elif include_pdfs and lower.endswith(".pdf"):
                media_type = "pdf"
            else:
                skipped_non_video += 1
                continue

            fpath = root_path / fname
            try:
                size = fpath.stat().st_size
            except OSError:
                continue
            if size <= 0:
                continue

            if len(rel_dir.parts) > 1:
                sub_rel = "/".join(rel_dir.parts[1:])
                rel_key = f"{subject}/{sub_rel}/{fname}"
            else:
                rel_key = f"{subject}/{fname}"
            lectures.append(
                LocalLecture(
                    path=fpath,
                    filename=fname,
                    title=clean_lecture_title(fname),
                    subject=subject,
                    size=size,
                    rel_key=rel_key,
                    media_type=media_type,
                )
            )

    lectures.sort(key=lambda x: (x.subject.lower(), x.filename.lower()))
    return ScanSummary(
        lectures=lectures,
        skipped_partial=skipped_partial,
        skipped_non_video=skipped_non_video,
    )


def is_file_stable(
    file_path: Path,
    settle_seconds: float = 2.0,
    recent_window: float = 5.0,
) -> bool:
    """
    Verify a local lecture is finished downloading and readable.
    If modified very recently, wait briefly and re-check size/mtime so active downloads aren't uploaded mid-write.
    """
    try:
        st1 = file_path.stat()
    except OSError:
        return False
    if st1.st_size <= 0:
        return False

    if (time.time() - st1.st_mtime) < recent_window and settle_seconds > 0:
        time.sleep(settle_seconds)
        try:
            st2 = file_path.stat()
        except OSError:
            return False
        if st2.st_size != st1.st_size or st2.st_mtime != st1.st_mtime:
            return False

    try:
        with open(file_path, "rb") as fp:
            fp.read(1)
    except OSError:
        return False
    return True


def load_state(state_path: Path) -> dict:
    """Load upload state from JSON if present."""
    if state_path.exists():
        try:
            with open(state_path, "r", encoding="utf-8") as fp:
                data = json.load(fp)
            if isinstance(data, dict):
                data.setdefault("uploads", {})
                data.setdefault("errors", {})
                return data
        except Exception:
            pass
    return {"uploads": {}, "errors": {}}


def save_state(state_path: Path, state: dict) -> None:
    """Atomically persist state JSON to avoid corruption on interruption."""
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = state_path.with_suffix(".json.tmp")
    with open(tmp_path, "w", encoding="utf-8") as fp:
        json.dump(state, fp, indent=2, ensure_ascii=False)
    os.replace(tmp_path, state_path)


def delete_local_lecture(lec: LocalLecture, record: dict, logger: logging.Logger, *, quiet: bool = False) -> bool:
    """Safely delete a local lecture file after confirmed upload."""
    if not lec.path.exists():
        record["local_deleted"] = True
        return False
    try:
        lec.path.unlink()
        record["local_deleted"] = True
        record["deleted_at"] = datetime.now().isoformat()
        if quiet:
            logger.debug("Deleted local file '%s' (freed %s)", lec.filename, format_bytes(lec.size))
        else:
            logger.info("Deleted local lecture '%s' (freed %s)", lec.filename, format_bytes(lec.size))
        return True
    except OSError as exc:
        logger.warning("Could not delete local lecture '%s': %s", lec.filename, exc)
        return False


def is_record_complete(
    rec: Optional[dict],
    media_type: str,
    *,
    abyss_enabled: bool = True,
    archive_enabled: bool = False,
    catbox_enabled: bool = False,
    catbox_video_enabled: bool = False,
    telegram_enabled: bool = False,
    byse_enabled: bool = False,
    mixdrop_enabled: bool = False,
    vidara_enabled: bool = False,
    vidmoly_enabled: bool = False,
    youtube_enabled: bool = False,
    dailymotion_enabled: bool = False,
) -> bool:
    """Return True only when all configured upload targets for this item have succeeded."""
    if not rec:
        return False
    tg_ok = (not telegram_enabled) or bool(rec.get("filestore_url"))
    if media_type == "pdf":
        arch_ok = (not archive_enabled) or bool(rec.get("archive_url"))
        cat_ok = (not catbox_enabled) or bool(rec.get("catbox_url"))
        return arch_ok and cat_ok and tg_ok and (bool(rec.get("archive_url")) or bool(rec.get("catbox_url")))

    abyss_ok = (not abyss_enabled) or bool(rec.get("slug"))
    arch_ok = (not archive_enabled) or bool(rec.get("archive_url"))
    byse_ok = (not byse_enabled) or bool(rec.get("byse_url"))
    mixdrop_ok = (not mixdrop_enabled) or bool(rec.get("mixdrop_url"))
    vidara_ok = (not vidara_enabled) or bool(rec.get("vidara_url"))
    vidmoly_ok = (not vidmoly_enabled) or bool(rec.get("vidmoly_url"))
    cat_vid_ok = (not catbox_video_enabled) or bool(rec.get("catbox_url"))
    yt_ok = (not youtube_enabled) or bool(rec.get("youtube_url"))
    dm_ok = (not dailymotion_enabled) or bool(rec.get("dailymotion_url"))
    return abyss_ok and arch_ok and tg_ok and byse_ok and mixdrop_ok and vidara_ok and vidmoly_ok and cat_vid_ok and yt_ok and dm_ok


def write_markdown_report(report_path: Path, state: dict, lectures: list[LocalLecture]) -> None:
    """Write a clean Markdown summary report including videos, PDFs, Filetosed links, and deleted local files."""
    uploads = state.get("uploads", {})
    errors = state.get("errors", {})

    pending_lectures = [
        lec for lec in lectures if lec.rel_key not in uploads and lec.filename not in uploads
    ]
    deleted_count = sum(1 for rec in uploads.values() if rec.get("local_deleted"))
    video_count = sum(1 for rec in uploads.values() if rec.get("media_type", "video") == "video")
    pdf_count = sum(1 for rec in uploads.values() if rec.get("media_type") == "pdf")

    lines = [
        "# Course Upload Report (Abyss + Archive.org + Catbox + Filetosed)",
        f"*Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}*",
        "",
        f"- **Uploaded Items:** {len(uploads)} (Videos: {video_count} | PDFs: {pdf_count})",
        f"- **Local Deleted:** {deleted_count}",
        f"- **Pending Local Items:** {len(pending_lectures)}",
        f"- **Errors:** {len(errors)}",
        "",
        "| Subject | Type | Lecture / File | Size | Status | Local File | Abyss Player | Archive.org | Catbox | Byse.sx | MixDrop | Vidara | Vidmoly | YouTube | Dailymotion | Filetosed | Sanumo Base | Folder |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]

    rows: list[tuple[str, str, str]] = []
    for rel_key, rec in uploads.items():
        subject = rec.get("subject") or (rel_key.split("/", 1)[0] if "/" in rel_key else "General")
        fname = rec.get("filename") or rel_key.split("/")[-1]
        mtype = rec.get("media_type") or ("pdf" if fname.lower().endswith(".pdf") else "video")
        type_label = "PDF" if mtype == "pdf" else "Video"
        size = int(rec.get("size") or 0)
        slug = rec.get("slug")
        iframe = rec.get("iframe_url", "")
        abyss_cell = f"[Watch]({iframe}) (`{slug}`)" if iframe and slug else (f"`{slug}`" if slug else "-")
        arch_url = rec.get("archive_url", "")
        arch_cell = f"[Archive]({arch_url})" if arch_url else "-"
        cat_urls = rec.get("catbox_urls") or []
        cat_url = rec.get("catbox_url", "")
        if isinstance(cat_urls, list) and len(cat_urls) > 1:
            cat_cell = " · ".join(f"[Part {i+1}]({u})" for i, u in enumerate(cat_urls))
        elif cat_url:
            cat_cell = f"[Catbox]({cat_url})"
        else:
            cat_cell = "-"
        byse_url = rec.get("byse_url", "")
        byse_cell = f"[Byse]({byse_url})" if byse_url else "-"
        md_url = rec.get("mixdrop_url", "")
        md_cell = f"[MixDrop]({md_url})" if md_url else "-"
        vd_url = rec.get("vidara_url", "")
        vd_cell = f"[Vidara]({vd_url})" if vd_url else "-"
        vm_url = rec.get("vidmoly_url", "")
        vm_cell = f"[Vidmoly]({vm_url})" if vm_url else "-"
        yt_url = rec.get("youtube_url", "")
        yt_cell = f"[YouTube]({yt_url})" if yt_url else "-"
        dm_url = rec.get("dailymotion_url", "")
        dm_cell = f"[Dailymotion]({dm_url})" if dm_url else "-"
        fs_url = rec.get("filestore_url", "")
        fs_cell = f"[Filetosed]({fs_url})" if fs_url else "-"
        tg_url = rec.get("tg_backup_url", "")
        tg_cell = f"[Backup]({tg_url})" if tg_url else "-"
        folder = rec.get("remote_folder", "-" if mtype == "pdf" else "Root")
        if rel_key in errors:
            status = f"Partial: {errors[rel_key].get('error', 'error')[:35]}"
        else:
            status = f"Uploaded ({rec.get('remote_status', 'ok')})"
        local_col = "Deleted" if rec.get("local_deleted") else "Present"
        rows.append((
            subject.lower(),
            fname.lower(),
            f"| {subject} | {type_label} | {fname} | {format_bytes(size)} | {status} | {local_col} | {abyss_cell} | {arch_cell} | {cat_cell} | {byse_cell} | {md_cell} | {vd_cell} | {vm_cell} | {yt_cell} | {dm_cell} | {fs_cell} | {tg_cell} | {folder} |",
        ))

    for lec in pending_lectures:
        type_label = "PDF" if lec.media_type == "pdf" else "Video"
        if lec.rel_key in errors:
            status = f"Failed: {errors[lec.rel_key].get('error', 'error')[:40]}"
        else:
            status = "Pending"
        rows.append((
            lec.subject.lower(),
            lec.filename.lower(),
            f"| {lec.subject} | {type_label} | {lec.filename} | {format_bytes(lec.size)} | {status} | Present | - | - | - | - | - | - | - | - | - | - | - | - |",
        ))

    rows.sort(key=lambda r: (r[0], r[1]))
    lines.extend(row[2] for row in rows)
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def sync_remote_files(
    client: AbyssClient,
    lectures: list[LocalLecture],
    state: dict,
    logger: logging.Logger,
    root_folder_name: Optional[str] = None,
) -> tuple[int, set[str]]:
    """
    Sync already-uploaded Abyss files into state using (normalized_name, size) matching.
    Returns (newly_matched_count, confirmed_remote_rel_keys).
    """
    remote_files = client.list_all_remote_files(target_root_folder=root_folder_name)
    remote_by_key: dict[tuple[str, int], RemoteFile] = {}
    remote_by_slug: dict[str, RemoteFile] = {}

    for rf in remote_files:
        remote_by_slug[rf.file_id] = rf
        if rf.status == "error" or rf.size <= 0:
            continue
        remote_by_key[(normalize_filename(rf.decoded_name), rf.size)] = rf

    uploads = state.setdefault("uploads", {})
    matched_new = 0
    pruned_stale = 0
    confirmed_rel_keys: set[str] = set()

    for lec in lectures:
        if lec.media_type != "video":
            continue
        key = (normalize_filename(lec.filename), lec.size)
        rf = remote_by_key.get(key)
        if not rf:
            existing = uploads.get(lec.rel_key)
            if existing and existing.get("slug") and existing.get("slug") not in remote_by_slug:
                logger.info(
                    "Remote file '%s' (slug=%s) no longer exists on Abyss; clearing stale state so it will re-upload.",
                    lec.filename,
                    existing.get("slug"),
                )
                uploads.pop(lec.rel_key, None)
                pruned_stale += 1
            continue
        confirmed_rel_keys.add(lec.rel_key)
        existing = uploads.get(lec.rel_key)
        record = {
            "media_type": "video",
            "slug": rf.file_id,
            "iframe_url": rf.iframe_url,
            "filename": lec.filename,
            "subject": lec.subject,
            "size": lec.size,
            "remote_folder": rf.folder_name,
            "remote_folder_id": rf.folder_id,
            "remote_status": rf.status,
            "archive_url": (existing or {}).get("archive_url", ""),
            "local_deleted": (existing or {}).get("local_deleted", False),
            "timestamp": (existing or {}).get("timestamp") or datetime.now().isoformat(),
        }
        if (existing or {}).get("deleted_at"):
            record["deleted_at"] = existing["deleted_at"]
        if not existing:
            matched_new += 1
        uploads[lec.rel_key] = record
        state.get("errors", {}).pop(lec.rel_key, None)

    logger.info(
        "Remote Abyss sync complete: %d remote file(s) scanned, %d newly matched, %d stale entry(s) cleared.",
        len(remote_files),
        matched_new,
        pruned_stale,
    )
    return matched_new, confirmed_rel_keys


def organize_existing_files(
    client: AbyssClient,
    lectures: list[LocalLecture],
    state: dict,
    root_folder_name: str,
    logger: logging.Logger,
) -> int:
    """Move already-uploaded lectures currently in Root into NEW_BATCH/<Subject>."""
    if not client.has_bearer:
        logger.warning("Cannot organize folders without Abyss Bearer login.")
        return 0

    root_id = client.get_or_create_folder(root_folder_name)
    if not root_id:
        return 0

    moved_count = 0
    uploads = state.get("uploads", {})
    for lec in lectures:
        rec = uploads.get(lec.rel_key)
        if not rec or not rec.get("slug"):
            continue
        remote_folder_lower = (rec.get("remote_folder") or "").lower()
        if (
            rec.get("remote_folder_id")
            and root_folder_name.lower() in remote_folder_lower
            and lec.subject.lower() in remote_folder_lower
        ):
            continue

        subject_fid = client.get_or_create_folder(lec.subject, parent_id=root_id)
        if not subject_fid:
            continue
        if client.move_file_to_folder(rec["slug"], subject_fid):
            rec["remote_folder"] = f"Root/{root_folder_name}/{lec.subject}"
            rec["remote_folder_id"] = subject_fid
            moved_count += 1
            logger.info("Moved existing video '%s' -> %s/%s", lec.filename, root_folder_name, lec.subject)
        elif getattr(client, "last_move_status", None) == 404:
            logger.info("Clearing missing Abyss file '%s' (slug=%s) from state for re-upload.", lec.filename, rec.get("slug"))
            uploads.pop(lec.rel_key, None)

    return moved_count


def format_eta(seconds: float) -> str:
    """Format ETA seconds as HH:MM:SS or MM:SS."""
    if seconds <= 0 or seconds == float("inf"):
        return "--:--"
    sec = int(seconds)
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h > 0:
        return f"{h:02d}:{m:02d}:{s:02d}"
    return f"{m:02d}:{s:02d}"


async def upload_batch(
    client: AbyssClient,
    pending: list[LocalLecture],
    state: dict,
    state_path: Path,
    report_path: Path,
    all_lectures: list[LocalLecture],
    root_folder_name: str,
    concurrency: int,
    logger: logging.Logger,
    auto_delete: bool = True,
    abyss_enabled: bool = True,
    archive_client: Optional[ArchiveOrgClient] = None,
    catbox_client: Optional[CatboxClient] = None,
    catbox_video_split: bool = False,
    telegram_client: Optional[TelegramBackupClient] = None,
    byse_client: Optional[ByseClient] = None,
    mixdrop_client: Optional[MixDropClient] = None,
    vidara_client: Optional[VidaraClient] = None,
    vidmoly_client: Optional[VidmolyClient] = None,
    youtube_client: Optional[YouTubeClient] = None,
    dailymotion_client: Optional[DailymotionClient] = None,
) -> tuple[int, int]:
    """
    Upload pending items with numeric percentage progress (no ASCII bars):
    - While PDFs are pending: 1 Video worker + PDF workers run in parallel.
    - Once all PDFs finish: scales up to 2 Video workers in parallel (when concurrency >= 2).
    - Separate live percentages for Abyss, Archive.org, and Catbox.
    """
    pending_videos = sorted(
        [l for l in pending if l.media_type == "video"],
        key=lambda l: (l.subject.lower(), l.filename.lower()),
    )
    pending_pdfs = sorted(
        [l for l in pending if l.media_type == "pdf"],
        key=lambda l: (l.subject.lower(), l.filename.lower()),
    )
    total_items = len(pending_videos) + len(pending_pdfs)
    total_bytes = sum(l.size for l in pending_videos) + sum(l.size for l in pending_pdfs)

    success_count = 0
    fail_count = 0
    processed_count = 0
    bytes_done_total = 0
    batch_start = time.monotonic()
    state_lock = asyncio.Lock()

    archive_enabled = bool(archive_client and archive_client.is_configured)
    catbox_enabled = bool(catbox_client and catbox_client.is_configured)
    catbox_video_enabled = bool(catbox_enabled and catbox_video_split)
    telegram_enabled = bool(telegram_client and telegram_client.is_configured)
    byse_enabled = bool(byse_client and byse_client.is_configured)
    mixdrop_enabled = bool(mixdrop_client and mixdrop_client.is_configured)
    vidara_enabled = bool(vidara_client and vidara_client.is_configured)
    vidmoly_enabled = bool(vidmoly_client and vidmoly_client.is_configured)
    youtube_enabled = bool(youtube_client and youtube_client.is_configured)
    dailymotion_enabled = bool(dailymotion_client and dailymotion_client.is_configured)
    if telegram_enabled and telegram_client:
        if not await telegram_client.connect():
            logger.warning("Telegram connection failed; disabling Telegram backup for this batch.")
            telegram_enabled = False

    is_kaggle_batch = os.getenv("KAGGLE_KERNEL_RUN_TYPE", "").lower() == "batch"
    is_notebook = ("ipykernel" in sys.modules) and not is_kaggle_batch
    is_tty = sys.stdout.isatty() and ("ipykernel" not in sys.modules) and not is_kaggle_batch
    last_nontty_ui = 0.0
    overall_bar = tqdm(
        total=100,
        position=0,
        bar_format="{desc}",
        leave=True,
        disable=(not is_tty),
    )

    def _make_bar(pct: float, width: int = 20) -> str:
        filled = max(0, min(width, int(round((pct / 100.0) * width))))
        return f"[{'█' * filled}{'░' * (width - filled)}]"

    def refresh_overall(inflight_bytes: int = 0) -> None:
        done_b = min(total_bytes, bytes_done_total + inflight_bytes)
        pct = (done_b / total_bytes * 100.0) if total_bytes > 0 else 100.0
        elapsed = max(time.monotonic() - batch_start, 0.001)
        speed = done_b / elapsed
        eta = ((total_bytes - done_b) / speed) if speed > 0 and total_bytes > done_b else 0.0
        overall_bar.set_description_str(
            f"Batch: {pct:5.1f}% ({success_count}/{total_items} done) | "
            f"{format_bytes(done_b)}/{format_bytes(total_bytes)} | "
            f"{format_bytes(int(speed))}/s | ETA {format_eta(eta)}"
        )

    refresh_overall(0)
    inflight_map: dict[str, int] = {}

    video_queue: asyncio.Queue[tuple[int, LocalLecture]] = asyncio.Queue()
    pdf_queue: asyncio.Queue[tuple[int, LocalLecture]] = asyncio.Queue()
    for i, lec in enumerate(pending_videos, 1):
        video_queue.put_nowait((i, lec))
    for i, lec in enumerate(pending_pdfs, 1):
        pdf_queue.put_nowait((i, lec))

    pdfs_done_event = asyncio.Event()
    if not pending_pdfs:
        pdfs_done_event.set()

    connector = aiohttp.TCPConnector(limit=16, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as shared_session:

        async def process_item(idx: int, total_kind: int, lec: LocalLecture, slot_pos: int) -> None:
            nonlocal success_count, fail_count, processed_count, bytes_done_total
            existing_rec = dict(state.get("uploads", {}).get(lec.rel_key, {}))
            record = {
                "media_type": lec.media_type,
                "filename": lec.filename,
                "subject": lec.subject,
                "size": lec.size,
                "slug": existing_rec.get("slug", ""),
                "iframe_url": existing_rec.get("iframe_url", ""),
                "remote_folder": existing_rec.get("remote_folder", "-" if lec.media_type == "pdf" else "Root"),
                "remote_folder_id": existing_rec.get("remote_folder_id"),
                "remote_status": existing_rec.get("remote_status", "uploaded" if lec.media_type == "pdf" else ""),
                "archive_url": existing_rec.get("archive_url", ""),
                "catbox_url": existing_rec.get("catbox_url", ""),
                "catbox_urls": existing_rec.get("catbox_urls", []),
                "byse_url": existing_rec.get("byse_url", ""),
                "mixdrop_url": existing_rec.get("mixdrop_url", ""),
                "vidara_url": existing_rec.get("vidara_url", ""),
                "vidmoly_url": existing_rec.get("vidmoly_url", ""),
                "youtube_url": existing_rec.get("youtube_url", ""),
                "dailymotion_url": existing_rec.get("dailymotion_url", ""),
                "filestore_url": existing_rec.get("filestore_url", ""),
                "tg_backup_url": existing_rec.get("tg_backup_url", ""),
                "local_deleted": existing_rec.get("local_deleted", False),
                "timestamp": existing_rec.get("timestamp") or datetime.now().isoformat(),
            }
            errors_list: list[str] = []
            short_name = lec.filename if len(lec.filename) <= 34 else f"{lec.filename[:31]}..."
            tag = "VID" if lec.media_type == "video" else "PDF"

            status_bar = tqdm(
                total=100,
                position=slot_pos,
                bar_format="{desc}",
                leave=False,
                disable=(not is_tty),
            )

            prog = {
                "abyss_sent": lec.size if record["slug"] else 0,
                "abyss_speed": 0.0,
                "abyss_t": time.monotonic(),
                "abyss_b": lec.size if record["slug"] else 0,
                "arch_sent": lec.size if record["archive_url"] else 0,
                "arch_speed": 0.0,
                "arch_t": time.monotonic(),
                "arch_b": lec.size if record["archive_url"] else 0,
                "cat_sent": lec.size if record["catbox_url"] else 0,
                "cat_speed": 0.0,
                "cat_t": time.monotonic(),
                "cat_b": lec.size if record["catbox_url"] else 0,
                "tg_sent": lec.size if record["filestore_url"] else 0,
                "tg_speed": 0.0,
                "tg_t": time.monotonic(),
                "tg_b": lec.size if record["filestore_url"] else 0,
                "byse_sent": lec.size if record["byse_url"] else 0,
                "byse_speed": 0.0,
                "byse_t": time.monotonic(),
                "byse_b": lec.size if record["byse_url"] else 0,
                "mixdrop_sent": lec.size if record["mixdrop_url"] else 0,
                "mixdrop_speed": 0.0,
                "mixdrop_t": time.monotonic(),
                "mixdrop_b": lec.size if record["mixdrop_url"] else 0,
                "vidara_sent": lec.size if record["vidara_url"] else 0,
                "vidara_speed": 0.0,
                "vidara_t": time.monotonic(),
                "vidara_b": lec.size if record["vidara_url"] else 0,
                "vidmoly_sent": lec.size if record["vidmoly_url"] else 0,
                "vidmoly_speed": 0.0,
                "vidmoly_t": time.monotonic(),
                "vidmoly_b": lec.size if record["vidmoly_url"] else 0,
                "yt_sent": lec.size if record["youtube_url"] else 0,
                "yt_speed": 0.0,
                "yt_t": time.monotonic(),
                "yt_b": lec.size if record["youtube_url"] else 0,
                "dm_sent": lec.size if record["dailymotion_url"] else 0,
                "dm_speed": 0.0,
                "dm_t": time.monotonic(),
                "dm_b": lec.size if record["dailymotion_url"] else 0,
                "last_ui": 0.0,
            }

            def render_status(force: bool = False) -> None:
                nonlocal last_nontty_ui
                now = time.monotonic()
                min_interval = 2.0 if not is_tty else 0.25
                if not force and (now - prog["last_ui"]) < min_interval:
                    return
                prog["last_ui"] = now

                parts = [f"[{idx}/{total_kind}] {tag} {short_name} ({format_bytes(lec.size)})"]
                if lec.media_type == "video":
                    active_vals: list[int] = []
                    if abyss_enabled:
                        ab_pct = (prog["abyss_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        ab_sp = f" {format_bytes(int(prog['abyss_speed']))}/s" if (0 < ab_pct < 100 and prog["abyss_speed"] > 0) else ""
                        parts.append(f"Abyss: {ab_pct:5.1f}%{ab_sp}")
                        active_vals.append(prog["abyss_sent"])
                    if archive_enabled:
                        ar_pct = (prog["arch_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        ar_sp = f" {format_bytes(int(prog['arch_speed']))}/s" if (0 < ar_pct < 100 and prog["arch_speed"] > 0) else ""
                        parts.append(f"Archive: {ar_pct:5.1f}%{ar_sp}")
                        active_vals.append(prog["arch_sent"])
                    if telegram_enabled:
                        tg_pct = (prog["tg_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        tg_sp = f" {format_bytes(int(prog['tg_speed']))}/s" if (0 < tg_pct < 100 and prog["tg_speed"] > 0) else ""
                        parts.append(f"TG: {tg_pct:5.1f}%{tg_sp}")
                        active_vals.append(prog["tg_sent"])
                    if byse_enabled:
                        by_pct = (prog["byse_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"Byse: {by_pct:5.1f}%")
                        active_vals.append(prog["byse_sent"])
                    if mixdrop_enabled:
                        md_pct = (prog["mixdrop_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"MixDrop: {md_pct:5.1f}%")
                        active_vals.append(prog["mixdrop_sent"])
                    if vidara_enabled:
                        vd_pct = (prog["vidara_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"Vidara: {vd_pct:5.1f}%")
                        active_vals.append(prog["vidara_sent"])
                    if vidmoly_enabled:
                        vm_pct = (prog["vidmoly_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"Vidmoly: {vm_pct:5.1f}%")
                        active_vals.append(prog["vidmoly_sent"])
                    if catbox_video_enabled:
                        ct_pct = (prog["cat_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"Catbox: {ct_pct:5.1f}%")
                        active_vals.append(prog["cat_sent"])
                    if youtube_enabled:
                        yt_pct = (prog["yt_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"YT: {yt_pct:5.1f}%")
                        active_vals.append(prog["yt_sent"])
                    if dailymotion_enabled:
                        dm_pct = (prog["dm_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"DM: {dm_pct:5.1f}%")
                        active_vals.append(prog["dm_sent"])
                    inflight_map[lec.rel_key] = (sum(active_vals) // len(active_vals)) if active_vals else 0
                else:
                    if archive_enabled:
                        ar_pct = (prog["arch_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"Archive: {ar_pct:5.1f}%")
                    if catbox_enabled:
                        ct_pct = (prog["cat_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"Catbox: {ct_pct:5.1f}%")
                    if telegram_enabled:
                        tg_pct = (prog["tg_sent"] / lec.size * 100.0) if lec.size > 0 else 100.0
                        parts.append(f"TG: {tg_pct:5.1f}%")
                    inflight_map[lec.rel_key] = max(prog["arch_sent"], prog["cat_sent"], prog["tg_sent"])

                line_str = " | ".join(parts)
                if is_tty:
                    status_bar.set_description_str(line_str)
                    refresh_overall(sum(inflight_map.values()))
                elif is_notebook:
                    if force or (now - last_nontty_ui) >= 2.0:
                        last_nontty_ui = now
                        from IPython.display import clear_output
                        clear_output(wait=True)
                        done_b = min(total_bytes, bytes_done_total + sum(inflight_map.values()))
                        b_pct = (done_b / total_bytes * 100.0) if total_bytes > 0 else 100.0
                        lines_nb = [
                            f"Batch  : {_make_bar(b_pct)} {b_pct:5.1f}% ({processed_count}/{total_items}) | {format_bytes(done_b)} / {format_bytes(total_bytes)}",
                            f"File   : [{idx}/{total_kind}] {lec.filename} ({format_bytes(lec.size)})",
                        ]
                        def _fmt_row(label: str, sent_k: str, sp_k: str) -> str:
                            s_b = prog[sent_k]
                            p = (s_b / lec.size * 100.0) if lec.size > 0 else 100.0
                            sp = f" | {format_bytes(int(prog[sp_k]))}/s" if (0 < p < 100 and prog[sp_k] > 0) else ""
                            return f"  {label:<11}: {_make_bar(p)} {p:5.1f}% ({format_bytes(s_b)} / {format_bytes(lec.size)}){sp}"
                        if abyss_enabled and lec.media_type == "video":
                            lines_nb.append(_fmt_row("Abyss", "abyss_sent", "abyss_speed"))
                        if archive_enabled:
                            lines_nb.append(_fmt_row("Archive.org", "arch_sent", "arch_speed"))
                        if byse_enabled and lec.media_type == "video":
                            lines_nb.append(_fmt_row("Byse.sx", "byse_sent", "byse_speed"))
                        if mixdrop_enabled and lec.media_type == "video":
                            lines_nb.append(_fmt_row("MixDrop", "mixdrop_sent", "mixdrop_speed"))
                        if vidara_enabled and lec.media_type == "video":
                            lines_nb.append(_fmt_row("Vidara", "vidara_sent", "vidara_speed"))
                        if vidmoly_enabled and lec.media_type == "video":
                            lines_nb.append(_fmt_row("Vidmoly", "vidmoly_sent", "vidmoly_speed"))
                        if (catbox_video_enabled and lec.media_type == "video") or (catbox_enabled and lec.media_type == "pdf"):
                            lines_nb.append(_fmt_row("Catbox", "cat_sent", "cat_speed"))
                        if telegram_enabled:
                            lines_nb.append(_fmt_row("Telegram", "tg_sent", "tg_speed"))
                        print("\n".join(lines_nb), flush=True)
                else:
                    min_nontty = 15.0 if is_kaggle_batch else 2.0
                    if force or (now - last_nontty_ui) >= min_nontty:
                        last_nontty_ui = now
                        if is_kaggle_batch:
                            print(line_str, flush=True)
                        else:
                            sys.stdout.write(f"\r{line_str:<110}")
                            sys.stdout.flush()

            def make_cb(prefix: str):
                def on_prog(sent: int, total: int) -> None:
                    now = time.monotonic()
                    prog[f"{prefix}_sent"] = sent
                    dt = now - prog[f"{prefix}_t"]
                    if sent == 0:
                        prog[f"{prefix}_b"] = 0
                        prog[f"{prefix}_t"] = now
                        prog[f"{prefix}_speed"] = 0.0
                    elif dt >= 0.5:
                        db = sent - prog[f"{prefix}_b"]
                        if db >= 0:
                            inst = db / dt
                            prev = prog[f"{prefix}_speed"]
                            prog[f"{prefix}_speed"] = inst if prev <= 0 else (0.3 * inst + 0.7 * prev)
                        prog[f"{prefix}_b"] = sent
                        prog[f"{prefix}_t"] = now
                    render_status(force=(sent >= total))
                return on_prog

            started = time.monotonic()
            render_status(force=True)

            if lec.media_type == "video":
                async def do_abyss_vid() -> None:
                    if not abyss_enabled or record["slug"]:
                        return
                    prog["abyss_t"] = time.monotonic()
                    res = await client.upload_file_streaming(
                        str(lec.path),
                        progress_cb=make_cb("abyss"),
                        session=shared_session,
                    )
                    if res.success and res.slug:
                        folder_label = "Root"
                        target_fid = None
                        if client.has_bearer:
                            root_fid = await asyncio.to_thread(client.get_or_create_folder, root_folder_name)
                            if root_fid:
                                target_fid = await asyncio.to_thread(client.get_or_create_folder, lec.subject, root_fid)
                            if target_fid:
                                moved = await asyncio.to_thread(client.move_file_to_folder, res.slug, target_fid)
                                if moved:
                                    folder_label = f"Root/{root_folder_name}/{lec.subject}"
                        logger.debug("Abyss OK '%s' -> slug=%s | folder=%s | %s", lec.filename, res.slug, folder_label, res.iframe_url)
                        record["slug"] = res.slug
                        record["iframe_url"] = res.iframe_url or ""
                        record["remote_folder"] = folder_label
                        record["remote_folder_id"] = target_fid
                        record["remote_status"] = "uploaded"
                        prog["abyss_sent"] = lec.size
                        render_status(force=True)
                        async with state_lock:
                            state.setdefault("uploads", {})[lec.rel_key] = dict(record)
                            save_state(state_path, state)
                    else:
                        errors_list.append(f"Abyss: {res.error}")
                        logger.error("Failed Abyss upload '%s': %s", lec.filename, res.error)

                async def do_archive_vid() -> None:
                    if not (archive_enabled and archive_client and not record["archive_url"]):
                        return
                    prog["arch_t"] = time.monotonic()
                    ok_arch, arch_url, arch_err = await archive_client.upload_file(
                        lec.path,
                        f"{lec.subject}/{lec.filename}",
                        is_video=True,
                        title=lec.title,
                        progress_cb=make_cb("arch"),
                        session=shared_session,
                    )
                    if ok_arch and arch_url:
                        logger.debug("Archive.org OK '%s' -> %s", lec.filename, arch_url)
                        record["archive_url"] = arch_url
                        prog["arch_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Archive: {arch_err}")
                        logger.error("Failed Archive.org upload '%s': %s", lec.filename, arch_err)

                async def do_telegram_vid() -> None:
                    if not (telegram_enabled and telegram_client and not record["filestore_url"]):
                        return
                    prog["tg_t"] = time.monotonic()
                    caption = build_telegram_caption(
                        batch_name=root_folder_name,
                        subject=lec.subject,
                        title=lec.title,
                        filename=lec.filename,
                        size_str=format_bytes(lec.size),
                        media_type=lec.media_type,
                        abyss_url=record.get("iframe_url", ""),
                        archive_url=record.get("archive_url", ""),
                    )
                    ok_tg, fs_url, tg_backup_url, tg_err = await telegram_client.upload_and_get_link(
                        lec.path,
                        caption=caption,
                        is_video=True,
                        progress_cb=make_cb("tg"),
                    )
                    if ok_tg and fs_url:
                        logger.debug("Telegram+Filetosed OK '%s' -> %s | backup=%s", lec.filename, fs_url, tg_backup_url)
                        record["filestore_url"] = fs_url
                        record["tg_backup_url"] = tg_backup_url
                        prog["tg_sent"] = lec.size
                        render_status(force=True)
                    else:
                        if tg_backup_url:
                            record["tg_backup_url"] = tg_backup_url
                        errors_list.append(f"Telegram: {tg_err}")
                        logger.error("Failed Telegram/Filetosed '%s': %s", lec.filename, tg_err)

                async def do_byse_vid() -> None:
                    if not (byse_enabled and byse_client and not record["byse_url"]):
                        return
                    prog["byse_t"] = time.monotonic()
                    ok_byse, byse_url, byse_err = await byse_client.upload_file(
                        lec.path,
                        folder_name=lec.subject,
                        progress_cb=make_cb("byse"),
                        session=shared_session,
                    )
                    if ok_byse and byse_url:
                        logger.debug("Byse.sx OK '%s' -> %s", lec.filename, byse_url)
                        record["byse_url"] = byse_url
                        prog["byse_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Byse: {byse_err}")
                        logger.error("Failed Byse.sx '%s': %s", lec.filename, byse_err)

                async def do_mixdrop_vid() -> None:
                    if not (mixdrop_enabled and mixdrop_client and not record["mixdrop_url"]):
                        return
                    prog["mixdrop_t"] = time.monotonic()
                    ok_md, md_url, md_err = await mixdrop_client.upload_file(
                        lec.path,
                        folder_name=lec.subject,
                        progress_cb=make_cb("mixdrop"),
                        session=shared_session,
                    )
                    if ok_md and md_url:
                        logger.debug("MixDrop OK '%s' -> %s", lec.filename, md_url)
                        record["mixdrop_url"] = md_url
                        prog["mixdrop_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"MixDrop: {md_err}")
                        logger.error("Failed MixDrop '%s': %s", lec.filename, md_err)

                async def do_vidara_vid() -> None:
                    if not (vidara_enabled and vidara_client and not record["vidara_url"]):
                        return
                    prog["vidara_t"] = time.monotonic()
                    ok_vd, vd_url, vd_err = await vidara_client.upload_file(
                        lec.path,
                        folder_name=lec.subject,
                        progress_cb=make_cb("vidara"),
                        session=shared_session,
                    )
                    if ok_vd and vd_url:
                        logger.debug("Vidara OK '%s' -> %s", lec.filename, vd_url)
                        record["vidara_url"] = vd_url
                        prog["vidara_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Vidara: {vd_err}")
                        logger.error("Failed Vidara '%s': %s", lec.filename, vd_err)

                async def do_vidmoly_vid() -> None:
                    if not (vidmoly_enabled and vidmoly_client and not record["vidmoly_url"]):
                        return
                    prog["vidmoly_t"] = time.monotonic()
                    ok_vm, vm_url, vm_err = await vidmoly_client.upload_file(
                        lec.path,
                        folder_name=lec.subject,
                        progress_cb=make_cb("vidmoly"),
                        session=shared_session,
                    )
                    if ok_vm and vm_url:
                        logger.debug("Vidmoly OK '%s' -> %s", lec.filename, vm_url)
                        record["vidmoly_url"] = vm_url
                        prog["vidmoly_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Vidmoly: {vm_err}")
                        logger.error("Failed Vidmoly '%s': %s", lec.filename, vm_err)

                async def do_catbox_vid() -> None:
                    if not (catbox_video_enabled and catbox_client and not record["catbox_url"]):
                        return
                    prog["cat_t"] = time.monotonic()
                    ok_cat, cat_urls, cat_err = await catbox_client.upload_video_split(
                        lec.path,
                        progress_cb=make_cb("cat"),
                        session=shared_session,
                    )
                    if ok_cat and cat_urls:
                        logger.debug("Catbox Video OK '%s' -> %d part(s)", lec.filename, len(cat_urls))
                        record["catbox_urls"] = cat_urls
                        record["catbox_url"] = " | ".join(cat_urls)
                        prog["cat_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Catbox: {cat_err}")
                        logger.error("Failed Catbox Video '%s': %s", lec.filename, cat_err)

                async def do_youtube_vid() -> None:
                    if not (youtube_enabled and youtube_client and not record["youtube_url"]):
                        return
                    prog["yt_t"] = time.monotonic()
                    ok_yt, yt_url, yt_err = await youtube_client.upload_file(
                        lec.path,
                        title=f"{lec.subject} - {lec.title}",
                        description=f"{root_folder_name} | {lec.subject} | {lec.filename}",
                        playlist_name=root_folder_name,
                        progress_cb=make_cb("yt"),
                    )
                    if ok_yt and yt_url:
                        logger.debug("YouTube OK '%s' -> %s", lec.filename, yt_url)
                        record["youtube_url"] = yt_url
                        prog["yt_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"YouTube: {yt_err}")
                        logger.error("Failed YouTube '%s': %s", lec.filename, yt_err)

                async def do_dailymotion_vid() -> None:
                    if not (dailymotion_enabled and dailymotion_client and not record["dailymotion_url"]):
                        return
                    prog["dm_t"] = time.monotonic()
                    ok_dm, dm_url, dm_err = await dailymotion_client.upload_file(
                        lec.path,
                        title=f"{lec.subject} - {lec.title}",
                        progress_cb=make_cb("dm"),
                        session=shared_session,
                    )
                    if ok_dm and dm_url:
                        logger.debug("Dailymotion OK '%s' -> %s", lec.filename, dm_url)
                        record["dailymotion_url"] = dm_url
                        prog["dm_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Dailymotion: {dm_err}")
                        logger.error("Failed Dailymotion '%s': %s", lec.filename, dm_err)

                await asyncio.gather(
                    do_abyss_vid(),
                    do_archive_vid(),
                    do_telegram_vid(),
                    do_byse_vid(),
                    do_mixdrop_vid(),
                    do_vidara_vid(),
                    do_vidmoly_vid(),
                    do_catbox_vid(),
                    do_youtube_vid(),
                    do_dailymotion_vid(),
                )
            else:
                async def do_archive_pdf() -> None:
                    if not (archive_enabled and archive_client and not record["archive_url"]):
                        return
                    ok_arch, arch_url, arch_err = await archive_client.upload_file(
                        lec.path,
                        f"{lec.subject}/{lec.filename}",
                        is_video=False,
                        title=lec.title,
                        progress_cb=make_cb("arch"),
                        session=shared_session,
                    )
                    if ok_arch and arch_url:
                        logger.debug("Archive.org PDF OK '%s' -> %s", lec.filename, arch_url)
                        record["archive_url"] = arch_url
                        prog["arch_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Archive: {arch_err}")
                        logger.error("Failed Archive.org PDF '%s': %s", lec.filename, arch_err)

                async def do_catbox_pdf() -> None:
                    if not (catbox_enabled and catbox_client and not record["catbox_url"]):
                        return
                    ok_cat, cat_url, cat_err = await catbox_client.upload_pdf(
                        lec.path,
                        progress_cb=make_cb("cat"),
                        session=shared_session,
                    )
                    if ok_cat and cat_url:
                        logger.debug("Catbox PDF OK '%s' -> %s", lec.filename, cat_url)
                        record["catbox_url"] = cat_url
                        prog["cat_sent"] = lec.size
                        render_status(force=True)
                    else:
                        errors_list.append(f"Catbox: {cat_err}")
                        logger.error("Failed Catbox PDF '%s': %s", lec.filename, cat_err)

                await asyncio.gather(do_archive_pdf(), do_catbox_pdf())

            if lec.media_type == "pdf" and telegram_enabled and telegram_client and not record["filestore_url"]:
                prog["tg_t"] = time.monotonic()
                caption = build_telegram_caption(
                    batch_name=root_folder_name,
                    subject=lec.subject,
                    title=lec.title,
                    filename=lec.filename,
                    size_str=format_bytes(lec.size),
                    media_type=lec.media_type,
                    abyss_url=record.get("iframe_url", ""),
                    archive_url=record.get("archive_url", ""),
                    catbox_url=record.get("catbox_url", ""),
                )
                ok_tg, fs_url, tg_backup_url, tg_err = await telegram_client.upload_and_get_link(
                    lec.path,
                    caption=caption,
                    is_video=(lec.media_type == "video"),
                    progress_cb=make_cb("tg"),
                )
                if ok_tg and fs_url:
                    logger.debug("Telegram+Filetosed OK '%s' -> %s | backup=%s", lec.filename, fs_url, tg_backup_url)
                    record["filestore_url"] = fs_url
                    record["tg_backup_url"] = tg_backup_url
                    prog["tg_sent"] = lec.size
                    render_status(force=True)
                else:
                    if tg_backup_url:
                        record["tg_backup_url"] = tg_backup_url
                    errors_list.append(f"Telegram: {tg_err}")
                    logger.error("Failed Telegram/Filetosed '%s': %s", lec.filename, tg_err)

            elapsed = max(time.monotonic() - started, 0.001)
            status_bar.close()

            complete = is_record_complete(
                record,
                lec.media_type,
                abyss_enabled=abyss_enabled,
                archive_enabled=archive_enabled,
                catbox_enabled=catbox_enabled,
                catbox_video_enabled=catbox_video_enabled,
                telegram_enabled=telegram_enabled,
                byse_enabled=byse_enabled,
                mixdrop_enabled=mixdrop_enabled,
                vidara_enabled=vidara_enabled,
                vidmoly_enabled=vidmoly_enabled,
                youtube_enabled=youtube_enabled,
                dailymotion_enabled=dailymotion_enabled,
            )

            async with state_lock:
                inflight_map.pop(lec.rel_key, None)
                processed_count += 1
                if (
                    record.get("slug")
                    or record.get("archive_url")
                    or record.get("catbox_url")
                    or record.get("filestore_url")
                    or record.get("byse_url")
                    or record.get("mixdrop_url")
                    or record.get("vidara_url")
                    or record.get("vidmoly_url")
                    or record.get("youtube_url")
                    or record.get("dailymotion_url")
                ):
                    state.setdefault("uploads", {})[lec.rel_key] = record

                if complete:
                    success_count += 1
                    bytes_done_total += lec.size
                    deleted_flag = False
                    if auto_delete:
                        deleted_flag = delete_local_lecture(lec, record, logger, quiet=True)
                    state.get("errors", {}).pop(lec.rel_key, None)

                    status_parts = []
                    if lec.media_type == "video":
                        if abyss_enabled:
                            status_parts.append(f"Abyss:{record['slug']}")
                        if archive_enabled:
                            status_parts.append("Archive:100%")
                        if byse_enabled:
                            status_parts.append("Byse:100%")
                        if mixdrop_enabled:
                            status_parts.append("MixDrop:100%")
                        if vidara_enabled:
                            status_parts.append("Vidara:100%")
                        if vidmoly_enabled:
                            status_parts.append("Vidmoly:100%")
                        if catbox_video_enabled:
                            status_parts.append(f"Catbox:{len(record.get('catbox_urls') or [])}p")
                        if youtube_enabled:
                            status_parts.append("YT:100%")
                        if dailymotion_enabled:
                            status_parts.append("DM:100%")
                    else:
                        if archive_enabled:
                            status_parts.append("Archive:100%")
                        if catbox_enabled:
                            status_parts.append("Catbox:100%")
                    if telegram_enabled:
                        status_parts.append("Filetosed:OK")
                    if deleted_flag:
                        status_parts.append("Deleted")

                    logger.info(
                        "[%d/%d] [%s] [%s] %s (%s, %.1fs) | %s",
                        idx,
                        total_kind,
                        tag,
                        lec.subject,
                        lec.filename,
                        format_bytes(lec.size),
                        elapsed,
                        " | ".join(status_parts),
                    )
                    refresh_overall(sum(inflight_map.values()))
                else:
                    fail_count += 1
                    state.setdefault("errors", {})[lec.rel_key] = {
                        "filename": lec.filename,
                        "subject": lec.subject,
                        "error": "; ".join(errors_list) or "Incomplete upload",
                        "timestamp": datetime.now().isoformat(),
                    }

                save_state(state_path, state)
                if processed_count % 10 == 0 or processed_count == total_items:
                    write_markdown_report(report_path, state, all_lectures)

        async def video_worker(slot_pos: int, wait_for_pdfs: bool = False) -> None:
            if wait_for_pdfs:
                await pdfs_done_event.wait()
            while True:
                try:
                    idx, lec = video_queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await process_item(idx, len(pending_videos), lec, slot_pos)
                finally:
                    video_queue.task_done()

        async def pdf_worker(slot_pos: int) -> None:
            while True:
                try:
                    idx, lec = pdf_queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await process_item(idx, len(pending_pdfs), lec, slot_pos)
                finally:
                    pdf_queue.task_done()

        async def run_pdfs_then_signal() -> None:
            if pending_pdfs:
                pdf_workers_count = max(1, min(concurrency, 2))
                await asyncio.gather(*(pdf_worker(2 + i) for i in range(pdf_workers_count)))
            pdfs_done_event.set()

        tasks = [asyncio.create_task(video_worker(slot_pos=1, wait_for_pdfs=False))]
        if pending_pdfs:
            tasks.append(asyncio.create_task(run_pdfs_then_signal()))
        extra_video_workers = min(max(0, concurrency - 1), max(0, len(pending_videos) - 1))
        for vw in range(extra_video_workers):
            tasks.append(asyncio.create_task(video_worker(slot_pos=2 + vw, wait_for_pdfs=True)))

        try:
            await asyncio.gather(*tasks)
        finally:
            overall_bar.close()
            write_markdown_report(report_path, state, all_lectures)
            if archive_enabled and archive_client and hasattr(archive_client, "close"):
                await archive_client.close()
            if telegram_enabled and telegram_client:
                await telegram_client.close()
    return success_count, fail_count


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Upload lectures to Abyss.to organized by batch and subject folders.")
    parser.add_argument(
        "--batch",
        choices=sorted(BATCH_PRESETS.keys()),
        default=os.getenv("ABYSS_BATCH", ""),
        help="Named batch preset ('perfection12' or 'new_batch'). Automatically sets source, Abyss root folder, state, and report.",
    )
    parser.add_argument("--source", default="", help="Source directory containing lecture folders (overrides batch/env).")
    parser.add_argument("--api-key", default=os.getenv("ABYSS_API_KEY", ""), help="Abyss API key.")
    parser.add_argument("--root-folder", default="", help="Target root folder name on Abyss (overrides batch/env).")
    parser.add_argument("--email", default=os.getenv("ABYSS_EMAIL", ""), help="Optional Abyss account email for folder organization.")
    parser.add_argument("--password", default=os.getenv("ABYSS_PASSWORD", ""), help="Optional Abyss account password.")
    parser.add_argument("--token", default=os.getenv("ABYSS_BEARER_TOKEN", ""), help="Optional Abyss JWT Bearer token.")
    parser.add_argument("--no-login-prompt", action="store_true", help="Skip interactive email/password prompt.")
    parser.add_argument("--concurrency", type=int, default=1, help="Number of parallel uploads (default: 1).")
    parser.add_argument("--dry-run", action="store_true", help="Scan, sync remote files, and show pending uploads without uploading.")
    parser.add_argument("--sync-only", action="store_true", help="Only sync existing Abyss files into state and report.")
    parser.add_argument("--no-remote-sync", action="store_true", help="Skip checking Abyss /v1/resources before uploading.")
    parser.add_argument("--organize-existing", action="store_true", help="Move already-uploaded matching Root files into NEW_BATCH/<Subject> (enabled automatically when logged in).")
    parser.add_argument("--no-organize-existing", action="store_true", help="Do not move already-uploaded Root files into folders.")
    parser.add_argument("--keep-local", action="store_true", help="Keep local lecture files after successful upload (by default, uploaded lectures are deleted).")
    parser.add_argument("--upload-pdfs", action="store_true", help="Also upload PDF files to Archive.org and Catbox (enabled when UPLOAD_PDFS=true).")
    parser.add_argument("--no-pdfs", action="store_true", help="Skip PDF files even if UPLOAD_PDFS=true.")
    parser.add_argument("--no-archive", action="store_true", help="Disable Archive.org uploads for this run.")
    parser.add_argument(
        "--archive-mode",
        choices=("web", "api"),
        default=os.getenv("ARCHIVE_MODE", "api").strip().lower() or "api",
        help="Archive.org upload mode: 'web' (Playwright browser at archive.org/upload) or 'api' (IAS3 PUT).",
    )
    parser.add_argument("--no-catbox", action="store_true", help="Disable Catbox.moe PDF uploads for this run.")
    parser.add_argument("--catbox-split-videos", action="store_true", help="Split videos <=195 MB and upload parts to Catbox.moe.")
    parser.add_argument("--no-abyss", action="store_true", help="Disable Abyss.to uploads for this run.")
    parser.add_argument("--no-byse", action="store_true", help="Disable Byse.sx uploads for this run.")
    parser.add_argument("--no-youtube", action="store_true", help="Disable YouTube uploads for this run.")
    parser.add_argument("--no-dailymotion", action="store_true", help="Disable Dailymotion uploads for this run.")
    parser.add_argument("--no-telegram", action="store_true", help="Disable Telegram backup + Filetosed_bot link generation.")
    parser.add_argument("--force", action="store_true", help="Re-upload even if already present in state.")
    parser.add_argument("--watch", action="store_true", help="Keep watching source directory for newly completed lectures (enabled by default).")
    parser.add_argument("--once", action="store_true", help="Run a single scan/upload pass and exit instead of continuous auto-fetch.")
    parser.add_argument("--interval", type=int, default=15, help="Polling interval in seconds while watching for new lectures (default: 15).")
    parser.add_argument("--sync-interval", type=int, default=600, help="Seconds between full Abyss remote re-syncs while idle (default: 600).")
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging on console.")
    return parser.parse_args(argv)


def prompt_masked_password(prompt: str = "Abyss Password: ") -> str:
    """Read password while echoing '*' per character on Windows consoles."""
    if sys.platform == "win32" and sys.stdin.isatty():
        try:
            import msvcrt

            sys.stdout.write(prompt)
            sys.stdout.flush()
            chars: list[str] = []
            while True:
                ch = msvcrt.getwch()
                if ch in ("\r", "\n"):
                    sys.stdout.write("\n")
                    sys.stdout.flush()
                    return "".join(chars)
                if ch == "\x03":  # Ctrl+C
                    raise KeyboardInterrupt
                if ch in ("\b", "\x7f"):
                    if chars:
                        chars.pop()
                        sys.stdout.write("\b \b")
                        sys.stdout.flush()
                elif ch in ("\x00", "\xe0"):
                    # Consume extended key scan code (arrows, F-keys)
                    msvcrt.getwch()
                else:
                    chars.append(ch)
                    sys.stdout.write("*")
                    sys.stdout.flush()
        except Exception:
            pass
    return getpass.getpass(prompt)


def resolve_batch_settings(args: argparse.Namespace) -> tuple[Path, str, Path, Path]:
    """Resolve source directory, Abyss root folder, state JSON path, and Markdown report path."""
    preset = BATCH_PRESETS.get(args.batch, {}) if args.batch else {}

    source_str = args.source or preset.get("source") or os.getenv("SOURCE_DIR", DEFAULT_SOURCE_DIR)
    root_folder = args.root_folder or preset.get("root_folder") or os.getenv("ABYSS_ROOT_FOLDER", "Perfection 12.0 2026")

    if preset and not args.root_folder:
        state_name = preset["state_file"]
        report_name = preset["report_file"]
    elif root_folder.strip().lower() == "new_batch":
        state_name = "upload_state.json"
        report_name = "UPLOAD_REPORT.md"
    else:
        slug = re.sub(r"[^a-z0-9]+", "_", root_folder.strip().lower()).strip("_") or "batch"
        state_name = f"upload_state_{slug}.json"
        report_name = f"UPLOAD_REPORT_{slug.upper()}.md"

    # Normalize Windows-style backslash paths so .name / .parent behave the
    # same on POSIX and Windows runners (Path() alone treats backslashes as
    # ordinary characters on Linux).
    return Path(source_str.replace("\\", "/")), root_folder, BASE_DIR / state_name, BASE_DIR / report_name


def main(argv: Optional[list[str]] = None) -> int:
    load_dotenv(BASE_DIR / ".env", override=True)
    args = parse_args(argv)

    source_dir, root_folder_name, state_path, report_path = resolve_batch_settings(args)
    log_dir = BASE_DIR / "logs"
    logger, log_path = setup_logging(log_dir, verbose=args.verbose)

    if not args.api_key:
        logger.error("ABYSS_API_KEY is missing. Set it in .env or pass --api-key.")
        return 1

    logger.info(
        "Abyss Uploader initialized | Source: %s | Abyss Folder: %s | Log: %s",
        source_dir,
        root_folder_name,
        log_path,
    )

    abyss_enabled = (
        not args.no_abyss
        and os.getenv("UPLOAD_ABYSS", "true").strip().lower() not in {"0", "false", "no"}
        and bool(args.api_key)
    )

    client = AbyssClient(
        api_key=args.api_key,
        api_base=os.getenv("ABYSS_API_BASE", "https://api.abyss.to"),
        upload_base=os.getenv("ABYSS_UPLOAD_BASE", "http://up.abyss.to"),
        bearer_token=args.token or None,
        logger=logger,
    )

    quota = None
    if abyss_enabled:
        # Fetch and display quota
        try:
            quota = client.get_about()
            logger.info(
                "Abyss Quota | Daily Used: %s / %s (Remaining: %s) | Storage Used: %s | Max File: %s",
                format_bytes(quota.daily_upload_used),
                format_bytes(quota.daily_upload_quota),
                format_bytes(quota.daily_upload_remaining),
                format_bytes(quota.storage_usage),
                format_bytes(quota.max_upload_size),
            )
        except Exception as exc:
            logger.warning("Could not fetch Abyss /v1/about quota: %s", exc)
            quota = None

        # Optional JWT login for folder creation & file organization
        if not client.has_bearer:
            if args.email and args.password:
                client.login(args.email, args.password)
            elif not args.no_login_prompt and not args.dry_run and not args.sync_only and sys.stdin.isatty():
                em = input("Abyss Email (Enter = skip login): ").strip()
                if em:
                    pw = prompt_masked_password("Abyss Password: ")
                    client.login(em, pw)

        if not client.has_bearer:
            logger.info("Folder organization disabled (API key mode uploads to Root; pass --email/--password or set ABYSS_EMAIL/ABYSS_PASSWORD in .env to auto-move into folders).")

    auto_delete = not args.keep_local and os.getenv("AUTO_DELETE_UPLOADED", "true").strip().lower() not in {"0", "false", "no"}
    include_pdfs = (
        (args.upload_pdfs or os.getenv("UPLOAD_PDFS", "false").strip().lower() in {"1", "true", "yes"})
        and not args.no_pdfs
    )
    archive_client: Optional[ArchiveOrgClient | ArchiveWebClient] = None
    archive_mode = (args.archive_mode or "api").strip().lower()
    if not args.no_archive and os.getenv("UPLOAD_ARCHIVE", "true").strip().lower() not in {"0", "false", "no"}:
        if archive_mode == "web":
            archive_client = ArchiveWebClient(
                profile_dir=BASE_DIR / ".archive_browser_profile",
                headless=os.getenv("ARCHIVE_WEB_HEADLESS", "false").strip().lower() in {"1", "true", "yes"},
                default_tags=os.getenv("ARCHIVE_WEB_TAGS", "education, lecture"),
                logger=logger,
            )
        else:
            archive_client = ArchiveOrgClient(
                access_key=os.getenv("ARCHIVE_ACCESS_KEY", ""),
                secret_key=os.getenv("ARCHIVE_SECRET_KEY", ""),
                video_bucket=os.getenv("ARCHIVE_VIDEO_BUCKET", "perfection-12-2026-lectures"),
                pdf_bucket=os.getenv("ARCHIVE_PDF_BUCKET", "bault-course-pdf-1615"),
                logger=logger,
            )
    catbox_client: Optional[CatboxClient] = None
    if not args.no_catbox:
        catbox_client = CatboxClient(
            userhash=os.getenv("CATBOX_USERHASH", ""),
            logger=logger,
        )
    archive_enabled = bool(archive_client and archive_client.is_configured)
    catbox_enabled = bool(catbox_client and catbox_client.is_configured)
    catbox_video_split = bool(
        catbox_enabled
        and (args.catbox_split_videos or os.getenv("UPLOAD_CATBOX_SPLIT", "false").strip().lower() in {"1", "true", "yes"})
    )
    byse_client: Optional[ByseClient] = None
    if not args.no_byse and os.getenv("UPLOAD_BYSE", "true").strip().lower() not in {"0", "false", "no"}:
        byse_client = ByseClient(api_key=os.getenv("BYSE_API_KEY", ""), logger=logger)
    byse_enabled = bool(byse_client and byse_client.is_configured)

    youtube_client: Optional[YouTubeClient] = None
    if not args.no_youtube and os.getenv("UPLOAD_YOUTUBE", "true").strip().lower() not in {"0", "false", "no"}:
        yt_tok = os.getenv("YT_TOKEN_FILE", "yt_token.json").strip()
        yt_tok_path = Path(yt_tok) if Path(yt_tok).is_absolute() else (BASE_DIR / yt_tok)
        youtube_client = YouTubeClient(
            token_path=yt_tok_path,
            privacy_status=os.getenv("YT_PRIVACY", "unlisted"),
            logger=logger,
        )
    youtube_enabled = bool(youtube_client and youtube_client.is_configured)

    dailymotion_client: Optional[DailymotionClient] = None
    if not args.no_dailymotion and os.getenv("UPLOAD_DAILYMOTION", "true").strip().lower() not in {"0", "false", "no"}:
        dailymotion_client = DailymotionClient(
            api_key=os.getenv("DM_API_KEY", ""),
            api_secret=os.getenv("DM_API_SECRET", ""),
            username=os.getenv("DM_USERNAME", ""),
            password=os.getenv("DM_PASSWORD", ""),
            private=os.getenv("DM_PRIVATE", "true").strip().lower() not in {"0", "false", "no"},
            logger=logger,
        )
    dailymotion_enabled = bool(dailymotion_client and dailymotion_client.is_configured)

    telegram_client: Optional[TelegramBackupClient] = None
    tg_env_on = os.getenv("UPLOAD_TELEGRAM", "false").strip().lower() in {"1", "true", "yes"}
    if not args.no_telegram and tg_env_on:
        tg_api_id_str = os.getenv("TG_API_ID", "").strip()
        tg_session_name = os.getenv("TG_SESSION_FILE", "tg_uploader.session").strip()
        tg_session_path = Path(tg_session_name) if Path(tg_session_name).is_absolute() else (BASE_DIR / tg_session_name)
        telegram_client = TelegramBackupClient(
            session_path=tg_session_path,
            api_id=int(tg_api_id_str) if tg_api_id_str.isdigit() else 0,
            api_hash=os.getenv("TG_API_HASH", ""),
            backup_channel_id=int(os.getenv("TG_BACKUP_CHANNEL_ID", "-1002621281153")),
            filestore_bot=os.getenv("TG_FILESTORE_BOT", "Filetosed_bot"),
            logger=logger,
        )
    telegram_enabled = bool(telegram_client and telegram_client.is_configured)

    watch_mode = not args.once and not args.dry_run and not args.sync_only
    target_names = []
    if abyss_enabled:
        target_names.append("Abyss")
    if archive_enabled:
        target_names.append(f"Archive.org({'Web' if archive_mode == 'web' else 'API'})")
    if telegram_enabled:
        target_names.append("Telegram(Sanumo Base + Filetosed)")
    if byse_enabled:
        target_names.append("Byse.sx")
    if catbox_video_split:
        target_names.append("Catbox(200MB Split)")
    elif include_pdfs and catbox_enabled:
        target_names.append("Catbox(PDFs)")
    if youtube_enabled:
        target_names.append("YouTube")
    if dailymotion_enabled:
        target_names.append("Dailymotion")

    logger.info(
        "Targets: %s | PDFs: %s | Auto-delete: %s | Watch: %s",
        " + ".join(target_names) or "NONE",
        "ENABLED" if include_pdfs else "DISABLED",
        "ENABLED" if auto_delete else "DISABLED (--keep-local)",
        f"ENABLED ({args.interval}s)" if watch_mode else "ONCE",
    )

    state = load_state(state_path)
    last_remote_sync = 0.0
    idle_announced = False
    last_partial_count = -1

    while True:
        try:
            scan = scan_lectures(source_dir, include_pdfs=include_pdfs)
        except FileNotFoundError as exc:
            logger.error("%s", exc)
            return 1

        now = time.monotonic()
        need_remote_sync = (
            abyss_enabled
            and not args.no_remote_sync
            and not args.force
            and (last_remote_sync == 0.0 or (now - last_remote_sync) >= max(30, args.sync_interval))
        )

        uploads = state.get("uploads", {})
        if args.force:
            raw_pending = list(scan.lectures)
        else:
            raw_pending = [
                lec
                for lec in scan.lectures
                if not is_record_complete(
                    uploads.get(lec.rel_key),
                    lec.media_type,
                    abyss_enabled=abyss_enabled,
                    archive_enabled=archive_enabled,
                    catbox_enabled=catbox_enabled,
                    catbox_video_enabled=catbox_video_split,
                    telegram_enabled=telegram_enabled,
                    byse_enabled=byse_enabled,
                    youtube_enabled=youtube_enabled,
                    dailymotion_enabled=dailymotion_enabled,
                )
            ]

        should_log_scan = (
            not watch_mode
            or not idle_announced
            or bool(raw_pending)
            or need_remote_sync
            or scan.skipped_partial != last_partial_count
        )
        if should_log_scan:
            vid_cnt = sum(1 for l in scan.lectures if l.media_type == "video")
            pdf_cnt = sum(1 for l in scan.lectures if l.media_type == "pdf")
            logger.info(
                "Scanned '%s': %d video(s), %d PDF(s) | %d partial (.part) | %d other skipped",
                source_dir,
                vid_cnt,
                pdf_cnt,
                scan.skipped_partial,
                scan.skipped_non_video,
            )
            last_partial_count = scan.skipped_partial

        confirmed_remote_keys: set[str] = set()
        if need_remote_sync:
            try:
                _, confirmed_remote_keys = sync_remote_files(
                    client,
                    scan.lectures,
                    state,
                    logger,
                    root_folder_name=root_folder_name,
                )
                last_remote_sync = time.monotonic()
            except Exception as exc:
                logger.warning("Remote Abyss sync failed (falling back to local state): %s", exc)

            if client.has_bearer and not args.no_organize_existing:
                moved = organize_existing_files(client, scan.lectures, state, root_folder_name, logger)
                if moved:
                    logger.info("Organized %d existing Abyss file(s) into '%s'.", moved, root_folder_name)

            if auto_delete and not args.dry_run and not args.sync_only:
                uploads_map = state.get("uploads", {})
                deleted_existing = 0
                freed_bytes = 0
                for lec in scan.lectures:
                    rec = uploads_map.get(lec.rel_key)
                    if not rec:
                        continue
                    # For videos, require remote confirmation on Abyss AND completion of Archive.org (if enabled)
                    if lec.media_type == "video" and lec.rel_key not in confirmed_remote_keys:
                        continue
                    if is_record_complete(
                        rec,
                        lec.media_type,
                        archive_enabled=archive_enabled,
                        catbox_enabled=catbox_enabled,
                        telegram_enabled=telegram_enabled,
                    ):
                        if delete_local_lecture(lec, rec, logger):
                            deleted_existing += 1
                            freed_bytes += lec.size
                if deleted_existing:
                    logger.info(
                        "Cleaned up %d already-uploaded local file(s) (freed %s).",
                        deleted_existing,
                        format_bytes(freed_bytes),
                    )

            save_state(state_path, state)
            write_markdown_report(report_path, state, scan.lectures)
            uploads = state.get("uploads", {})
            if args.force:
                raw_pending = list(scan.lectures)
            else:
                raw_pending = [
                    lec
                    for lec in scan.lectures
                    if not is_record_complete(
                        uploads.get(lec.rel_key),
                        lec.media_type,
                        abyss_enabled=abyss_enabled,
                        archive_enabled=archive_enabled,
                        catbox_enabled=catbox_enabled,
                        catbox_video_enabled=catbox_video_split,
                        telegram_enabled=telegram_enabled,
                        byse_enabled=byse_enabled,
                        youtube_enabled=youtube_enabled,
                        dailymotion_enabled=dailymotion_enabled,
                    )
                ]

        if args.dry_run or args.sync_only:
            pending_bytes = sum(lec.size for lec in raw_pending)
            logger.info(
                "Queue summary: %d already complete, %d pending (%s)",
                len(scan.lectures) - len(raw_pending),
                len(raw_pending),
                format_bytes(pending_bytes),
            )
            for i, lec in enumerate(raw_pending, 1):
                logger.info(
                    "  [PENDING %d/%d] [%s] [%s] %s (%s)",
                    i,
                    len(raw_pending),
                    lec.media_type.upper(),
                    lec.subject,
                    lec.filename,
                    format_bytes(lec.size),
                )
            logger.info("Report saved to %s", report_path)
            return 0

        pending: list[LocalLecture] = []
        downloading_active = 0
        for lec in raw_pending:
            if is_file_stable(lec.path):
                pending.append(lec)
            else:
                downloading_active += 1
                logger.info("Waiting for active download to finish writing: %s", lec.filename)

        if pending:
            idle_announced = False
            pending_bytes = sum(lec.size for lec in pending)
            logger.info(
                "Queue summary: %d ready to upload (%s)%s",
                len(pending),
                format_bytes(pending_bytes),
                f" | {downloading_active} still writing" if downloading_active else "",
            )

            if quota and pending_bytes > quota.daily_upload_remaining:
                logger.warning(
                    "Pending batch (%s) exceeds remaining daily quota (%s). Some later files may fail once quota runs out.",
                    format_bytes(pending_bytes),
                    format_bytes(quota.daily_upload_remaining),
                )

            try:
                ok, failed = asyncio.run(
                    upload_batch(
                        client=client,
                        pending=pending,
                        state=state,
                        state_path=state_path,
                        report_path=report_path,
                        all_lectures=scan.lectures,
                        root_folder_name=root_folder_name,
                        concurrency=max(1, args.concurrency),
                        logger=logger,
                        auto_delete=auto_delete,
                        abyss_enabled=abyss_enabled,
                        archive_client=archive_client,
                        catbox_client=catbox_client,
                        catbox_video_split=catbox_video_split,
                        telegram_client=telegram_client,
                        byse_client=byse_client,
                        youtube_client=youtube_client,
                        dailymotion_client=dailymotion_client,
                    )
                )
            except KeyboardInterrupt:
                save_state(state_path, state)
                write_markdown_report(report_path, state, scan.lectures)
                logger.info("Upload stopped by user (Ctrl+C). State & report saved cleanly.")
                return 0
            logger.info("Batch finished: %d succeeded, %d failed. Report: %s", ok, failed, report_path)
            if failed and not watch_mode:
                return 2
            # Immediately re-scan after finishing a batch in watch mode to pick up any files downloaded during upload
            if watch_mode:
                continue
        else:
            if not watch_mode:
                logger.info("All completed lectures are already uploaded! Report: %s", report_path)
                return 0
            if not idle_announced:
                logger.info(
                    "All completed lectures uploaded! Auto-watching '%s' every %ds for new videos (Ctrl+C to stop)...",
                    source_dir,
                    args.interval,
                )
                idle_announced = True

        if not watch_mode:
            return 0

        try:
            time.sleep(max(3, args.interval))
        except KeyboardInterrupt:
            logger.info("Auto-watch stopped by user.")
            return 0


if __name__ == "__main__":
    raise SystemExit(main())
