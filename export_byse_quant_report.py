"""Fetch all Quant videos from Byse.sx API and write UPLOAD_REPORT_QUANT.md locally."""

from __future__ import annotations

import os
import re
from datetime import datetime
from pathlib import Path

import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent


def main() -> None:
    load_dotenv(BASE_DIR / ".env", override=True)
    api_key = os.getenv("BYSE_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("BYSE_API_KEY not set in .env")

    dom_resp = requests.get("https://api.byse.sx/get/domain", params={"key": api_key}, timeout=20).json()
    embed_dom = str(dom_resp.get("embed_domain") or "bysejikuar.com").strip()

    fld_resp = requests.get("https://api.byse.sx/folder/list", params={"key": api_key}, timeout=20).json()
    folders = (fld_resp.get("result") or {}).get("folders") or []
    quant_fld_id = next((f.get("fld_id") for f in folders if str(f.get("name", "")).strip().lower() == "quant"), None)

    all_files: list[dict] = []
    page = 1
    while True:
        params: dict[str, object] = {"key": api_key, "per_page": 100, "page": page}
        if quant_fld_id:
            params["fld_id"] = quant_fld_id
        data = requests.get("https://api.byse.sx/file/list", params=params, timeout=30).json()
        res = data.get("result") or {}
        files = res.get("files") or []
        all_files.extend(files)
        if page >= int(res.get("pages") or 1) or not files:
            break
        page += 1

    def sort_key(f: dict) -> tuple[int, str]:
        t = str(f.get("title") or "")
        m = re.match(r"^\s*(\d+)", t)
        return (int(m.group(1)) if m else 999999, t.lower())

    all_files.sort(key=sort_key)

    lines = [
        "# Quant Batch Upload Report (Byse.sx - Arthakosh Academy)",
        f"*Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}*",
        "",
        f"- **Total Uploaded in `Quant` Folder:** {len(all_files)} / 348",
        f"- **Embed Domain:** `https://{embed_dom}`",
        "",
        "| # | Lecture | Watch Link | Download Link | Uploaded (UTC) |",
        "|---|---|---|---|---|",
    ]
    for i, f in enumerate(all_files, 1):
        title = str(f.get("title") or f.get("file_code") or "").replace("|", "-")
        code = str(f.get("file_code") or "").strip()
        watch = f"https://{embed_dom}/e/{code}"
        dl = str(f.get("link") or f"https://{embed_dom}/d/{code}")
        up_t = str(f.get("uploaded") or "-")
        lines.append(f"| {i} | {title} | [Watch]({watch}) | [Download]({dl}) | {up_t} |")

    out_path = BASE_DIR / "UPLOAD_REPORT_QUANT.md"
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Saved {len(all_files)} links to {out_path}")


if __name__ == "__main__":
    main()
