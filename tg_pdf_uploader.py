"""Download unique PDFs from a Telegram channel range and upload to Archive.org + Catbox."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
from pathlib import Path
from typing import Optional

import aiohttp
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession

from archive_catbox_client import ArchiveOrgClient, CatboxClient

BASE_DIR = Path(__file__).resolve().parent


def _safe_pdf_name(raw_name: str, msg_id: int) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", (raw_name or "").strip()).strip()
    if not cleaned:
        cleaned = f"doc_{msg_id}.pdf"
    if not cleaned.lower().endswith(".pdf"):
        cleaned += ".pdf"
    prefix = f"{msg_id:04d} - "
    if not cleaned.startswith(prefix):
        cleaned = f"{prefix}{cleaned}"
    return cleaned


def _write_report(
    report_path: Path,
    folder_name: str,
    rows: list[dict[str, str]],
    *,
    archive_bucket: str = "",
    catbox_album_url: str = "",
) -> None:
    done = sum(1 for r in rows if r.get("archive_url") and r.get("catbox_url"))
    lines = [
        f"# PDF Links — {folder_name}",
        "",
        f"- **Total Unique PDFs:** {len(rows)}",
        f"- **Uploaded (Archive + Catbox):** {done}/{len(rows)}",
    ]
    if archive_bucket:
        lines.append(f"- **Archive.org Item (Album):** https://archive.org/details/{archive_bucket}")
    if catbox_album_url:
        lines.append(f"- **Catbox Album:** {catbox_album_url}")
    lines.extend([
        "",
        "| # | Msg ID | Title | Size | Archive.org | Catbox |",
        "|---:|---:|---|---:|---|---|",
    ])
    for i, r in enumerate(rows, 1):
        arch = f"[Archive]({r['archive_url']})" if r.get("archive_url") else (r.get("archive_err") or "—")
        cat = f"[Catbox]({r['catbox_url']})" if r.get("catbox_url") else (r.get("catbox_err") or "—")
        lines.append(f"| {i} | {r['msg_id']} | {r['title']} | {r['size_str']} | {arch} | {cat} |")
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


async def _create_catbox_album(
    session: aiohttp.ClientSession,
    userhash: str,
    title: str,
    catbox_urls: list[str],
    logger: logging.Logger,
) -> str:
    """Create a Catbox album containing the uploaded file names and return its URL."""
    fnames = []
    for u in catbox_urls:
        name = u.rstrip("/").split("/")[-1].strip()
        if name and "." in name:
            fnames.append(name)
    if not (userhash and fnames):
        return ""

    chunk_size = 50
    album_url = ""
    short_id = ""
    try:
        first = fnames[:chunk_size]
        form = aiohttp.FormData()
        form.add_field("reqtype", "createalbum")
        form.add_field("userhash", userhash)
        form.add_field("title", title[:80])
        form.add_field("desc", f"{title} PDFs")
        form.add_field("files", " ".join(first))
        async with session.post("https://catbox.moe/user/api.php", data=form, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            txt = (await resp.text()).strip()
            if resp.status == 200 and txt.startswith("http"):
                album_url = txt
                short_id = txt.rstrip("/").split("/")[-1].strip()
                logger.info("Created Catbox album '%s': %s (%d files)", title, album_url, len(first))
            else:
                logger.warning("Catbox createalbum failed (HTTP %s): %s", resp.status, txt[:200])
                return ""

        for start in range(chunk_size, len(fnames), chunk_size):
            batch = fnames[start:start + chunk_size]
            if not batch or not short_id:
                break
            add_form = aiohttp.FormData()
            add_form.add_field("reqtype", "addtoalbum")
            add_form.add_field("userhash", userhash)
            add_form.add_field("short", short_id)
            add_form.add_field("files", " ".join(batch))
            async with session.post("https://catbox.moe/user/api.php", data=add_form, timeout=aiohttp.ClientTimeout(total=60)) as resp:
                if resp.status == 200:
                    logger.info("Added %d more PDF(s) to Catbox album %s", len(batch), short_id)
                else:
                    logger.warning("Catbox addtoalbum failed (HTTP %s): %s", resp.status, (await resp.text())[:200])
    except Exception as exc:
        logger.warning("Catbox album error: %s", exc)
    return album_url


async def run_pdf_uploader(args: argparse.Namespace) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    logger = logging.getLogger("tg_pdf_uploader")

    folder_name = args.folder_name.strip() or "perfection 12.0"
    folder_slug = re.sub(r"[^a-z0-9]+", "_", folder_name.lower()).strip("_") or "pdfs"
    report_path = BASE_DIR / f"PDF_LINKS_{folder_slug.upper()}.md"
    state_path = BASE_DIR / f"pdf_state_{folder_slug}.json"
    dl_dir = Path(args.download_dir) / folder_slug
    dl_dir.mkdir(parents=True, exist_ok=True)

    tg_api_id = int(os.getenv("TG_API_ID", "0"))
    tg_api_hash = os.getenv("TG_API_HASH", "").strip()
    tg_str = os.getenv("TG_STRING_SESSION", "").strip()
    tg_sess_name = os.getenv("TG_SESSION_FILE", "tg_uploader.session").strip()
    tg_sess_path = Path(tg_sess_name) if Path(tg_sess_name).is_absolute() else (BASE_DIR / tg_sess_name)

    if tg_sess_path.exists():
        client = TelegramClient(str(tg_sess_path.with_suffix("")), tg_api_id, tg_api_hash, receive_updates=False)
    elif tg_str:
        client = TelegramClient(StringSession(tg_str), tg_api_id, tg_api_hash, receive_updates=False)
    else:
        logger.error("No Telegram session found.")
        return 1

    archive_pdf_bucket = (getattr(args, "pdf_bucket", "") or "").strip()
    if not archive_pdf_bucket:
        archive_pdf_bucket = re.sub(r"[^a-z0-9-]+", "-", folder_name.lower()).strip("-") + "-pdfs"

    archive_client = ArchiveOrgClient(
        access_key=os.getenv("ARCHIVE_ACCESS_KEY", ""),
        secret_key=os.getenv("ARCHIVE_SECRET_KEY", ""),
        video_bucket=os.getenv("ARCHIVE_VIDEO_BUCKET", "stutosed-english-lectures"),
        pdf_bucket=archive_pdf_bucket,
        logger=logger,
    )
    catbox_client = CatboxClient(userhash=os.getenv("CATBOX_USERHASH", ""), logger=logger)

    state: dict[str, dict[str, str]] = {}
    if state_path.exists():
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            state = {}

    await client.connect()
    try:
        entity = await client.get_entity(args.channel_id)
        logger.info("Connected to channel: %s", getattr(entity, "title", args.channel_id))

        seen: set[tuple[str, int]] = set()
        pdf_msgs = []
        async for msg in client.iter_messages(entity, min_id=args.min_id - 1, max_id=args.max_id + 1, reverse=True):
            if not msg.document:
                continue
            mime = (msg.document.mime_type or "").lower()
            raw_name = (getattr(msg.file, "name", None) or "").strip()
            if mime == "application/pdf" or raw_name.lower().endswith(".pdf"):
                sz = int(msg.document.size or 0)
                dedup_key = (raw_name.lower(), sz)
                if dedup_key in seen:
                    continue
                seen.add(dedup_key)
                pdf_msgs.append((msg, raw_name or f"doc_{msg.id}.pdf", sz))

        logger.info("Found %d unique PDF(s) in range %d..%d.", len(pdf_msgs), args.min_id, args.max_id)
        rows: list[dict[str, str]] = []

        async with aiohttp.ClientSession() as session:
            # Auto-skip PDFs already uploaded to Archive.org bucket (for fresh GitHub Actions runners)
            archive_existing: set[str] = set()
            if archive_client.is_configured and archive_pdf_bucket:
                try:
                    meta_url = f"https://archive.org/metadata/{archive_pdf_bucket}"
                    async with session.get(meta_url, timeout=aiohttp.ClientTimeout(total=30)) as m_resp:
                        if m_resp.status == 200:
                            m_data = await m_resp.json()
                            for f in m_data.get("files") or []:
                                fname = str(f.get("name") or "").lstrip("/")
                                if fname.lower().endswith(".pdf"):
                                    archive_existing.add(fname)
                    if archive_existing:
                        logger.info("Synced %d already-uploaded PDF(s) from Archive.org bucket '%s'.", len(archive_existing), archive_pdf_bucket)
                except Exception as exc:
                    logger.warning("Archive.org PDF metadata sync skipped: %s", exc)

            newly_uploaded_cat_urls: list[str] = []
            for idx, (msg, raw_name, sz) in enumerate(pdf_msgs, 1):
                key = str(msg.id)
                rec = state.setdefault(key, {})
                safe_name = _safe_pdf_name(raw_name, msg.id)
                title = Path(raw_name).stem
                size_str = f"{sz / (1024 * 1024):.2f} MB" if sz >= 1024 * 1024 else f"{sz / 1024:.1f} KB"
                remote_key = f"{folder_slug}/{safe_name}"
                clean_remote_key = re.sub(r"[^A-Za-z0-9._/\-]", "_", remote_key).lstrip("/")

                if clean_remote_key in archive_existing and not rec.get("archive_url"):
                    rec["archive_url"] = f"https://archive.org/download/{archive_pdf_bucket}/{clean_remote_key}"
                    if not catbox_client.is_configured or rec.get("catbox_url"):
                        rows.append({
                            "msg_id": key,
                            "title": title,
                            "size_str": size_str,
                            "archive_url": rec["archive_url"],
                            "catbox_url": rec.get("catbox_url", ""),
                        })
                        continue

                need_arch = archive_client.is_configured and not rec.get("archive_url")
                need_cat = catbox_client.is_configured and not rec.get("catbox_url")

                if not need_arch and not need_cat:
                    rows.append({
                        "msg_id": key,
                        "title": title,
                        "size_str": size_str,
                        "archive_url": rec.get("archive_url", ""),
                        "catbox_url": rec.get("catbox_url", ""),
                    })
                    continue

                dest = dl_dir / safe_name
                if not dest.exists() or dest.stat().st_size != sz:
                    dl_ok = False
                    for dl_try in range(1, 5):
                        try:
                            if not client.is_connected():
                                await client.connect()
                            await client.download_media(msg, file=str(dest))
                            if dest.exists() and dest.stat().st_size > 0:
                                dl_ok = True
                                break
                        except BaseException as dl_exc:
                            if isinstance(dl_exc, KeyboardInterrupt):
                                raise
                            logger.warning(
                                "Telegram download interrupted for #%s (%s), retry %d/4...",
                                key, dl_exc.__class__.__name__, dl_try,
                            )
                            await asyncio.sleep(3.0 * dl_try)
                    if not dl_ok:
                        logger.error("Skipping #%s %s after 4 download retries.", key, title[:35])
                        rows.append({
                            "msg_id": key,
                            "title": title,
                            "size_str": size_str,
                            "archive_url": rec.get("archive_url", ""),
                            "catbox_url": rec.get("catbox_url", ""),
                            "archive_err": "DL failed",
                            "catbox_err": "DL failed",
                        })
                        continue

                async def _do_arch() -> tuple[bool, Optional[str], Optional[str]]:
                    if not need_arch:
                        return True, rec.get("archive_url"), None
                    return await archive_client.upload_file(
                        dest,
                        remote_key,
                        is_video=False,
                        title=title,
                        session=session,
                    )

                async def _do_cat() -> tuple[bool, Optional[str], Optional[str]]:
                    if not need_cat:
                        return True, rec.get("catbox_url"), None
                    return await catbox_client.upload_file(dest, session=session)

                (ok_a, url_a, err_a), (ok_c, url_c, err_c) = await asyncio.gather(_do_arch(), _do_cat())
                if ok_a and url_a:
                    rec["archive_url"] = url_a
                if ok_c and url_c:
                    rec["catbox_url"] = url_c
                    newly_uploaded_cat_urls.append(url_c)

                row = {
                    "msg_id": key,
                    "title": title,
                    "size_str": size_str,
                    "archive_url": rec.get("archive_url", ""),
                    "catbox_url": rec.get("catbox_url", ""),
                    "archive_err": (err_a or "")[:40] if not ok_a else "",
                    "catbox_err": (err_c or "")[:40] if not ok_c else "",
                }
                rows.append(row)
                state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
                _write_report(report_path, folder_name, rows, archive_bucket=archive_pdf_bucket)

                if ok_a and ok_c and not args.keep_local:
                    dest.unlink(missing_ok=True)

                logger.info(
                    "[%d/%d] #%s %s (%s) | Archive=%s | Catbox=%s",
                    idx, len(pdf_msgs), key, title[:35], size_str,
                    "OK" if ok_a else f"FAIL({err_a})",
                    "OK" if ok_c else f"FAIL({err_c})",
                )

            catbox_album_url = ""
            if catbox_client.is_configured and newly_uploaded_cat_urls:
                catbox_album_url = await _create_catbox_album(
                    session, catbox_client.userhash, folder_name, newly_uploaded_cat_urls, logger
                )

        _write_report(
            report_path,
            folder_name,
            rows,
            archive_bucket=archive_pdf_bucket,
            catbox_album_url=catbox_album_url,
        )
        logger.info("Done! Report saved to %s", report_path)
        return 0
    finally:
        await client.disconnect()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Upload unique PDFs from Telegram range to Archive.org + Catbox.")
    p.add_argument("--channel-id", type=int, default=-1004311147240)
    p.add_argument("--min-id", type=int, default=3912)
    p.add_argument("--max-id", type=int, default=4050)
    p.add_argument("--folder-name", default="perfection 12.0")
    p.add_argument("--pdf-bucket", default="", help="Archive.org bucket/item name for PDFs (defaults to <folder>-pdfs).")
    p.add_argument("--download-dir", default=str(BASE_DIR / "pdf_downloads"))
    p.add_argument("--keep-local", action="store_true")
    return p.parse_args()


if __name__ == "__main__":
    load_dotenv(BASE_DIR / ".env", override=True)
    raise SystemExit(asyncio.run(run_pdf_uploader(parse_args())))
