# Abyss Lecture Uploader

Automated lecture uploader for `NEW_BATCH` -> **Abyss.to**, featuring:

- **Live Upload Progress Bars (`tqdm`)**: Overall batch bar + per-file progress bar with bytes, speed (`MB/s`), percentage, and ETA.
- **Dual Logging**: Clean `tqdm`-safe colored console output + persistent daily logs in `logs/abyss_upload_YYYYMMDD.log`.
- **Smart Scanning**: Recursively reads `SOURCE_DIR` (`C:\Users\Shikshiten\Documents\Google Antigravity\bault\downloads\NEW_BATCH`), skips incomplete `.part` downloads and non-video files (`.pdf`), and strips Unicode strikethrough (`\u0336`) from subject folder names.
- **Remote Deduplication**: Queries `GET https://api.abyss.to/v1/resources?key=...` before uploading so videos already present on Abyss (including `%20` URL-encoded filenames) are automatically synced into `upload_state.json` and skipped.
- **Clean Filename Uploads**: Uses `aiohttp.FormData(quote_fields=False)` to stream uploads to `http://up.abyss.to/<apiKey>` without percent-encoding spaces.
- **Auto-Delete Uploaded Lectures**: Automatically deletes each local video file once its Abyss upload is confirmed (or verified on Abyss via remote sync), freeing disk space while keeping PDFs intact and preserving full upload history in `UPLOAD_REPORT.md` (`--keep-local` to disable).
- **Quota & Rate-Limit Handling**: Checks `/v1/about` quota on startup and retries HTTP `429` / transient network errors with backoff.
- **Optional Folder Organization**: Since Abyss folder creation (`POST /v1/folders`) and moving files (`PATCH /v1/files/:id`) require a JWT Bearer token from `POST /auth/login`, pass `--email` & `--password` (or `--token`) or set them in `.env` to auto-organize uploads into `NEW_BATCH/<Subject>`.

- **Continuous Auto-Fetch Watch Mode (Default)**: Ek baar login karke chalane par uploader background me `NEW_BATCH` ko har 15s me auto-scan karta rehta hai — dusre terminal se download complete hote hi naye lectures bina re-run aur bina re-login kiye automatically upload + organize + clean ho jate hain (`--once` se single pass chalayein).
- **Safe Parallel Download Guard**: Active `.part` downloads ko skip karta hai aur newly created video files ki stability verify karke hi upload start karta hai.
- **Session Auto-Refresh**: Long runs me agar Abyss JWT token expire ho (HTTP 401), to in-memory credentials se automatically re-login karke continue karta hai.

## Quick Start

```powershell
# 1. Stutosed English (4 batches -> Abyss 'English Language & Comprehension/<batch>' + Archive.org + Catbox PDFs)
python abyss_uploader.py --batch english --concurrency 2

# 2. Preview English pending queue without uploading
python abyss_uploader.py --batch english --dry-run

# 3. Perfection 12.0 2026
python abyss_uploader.py --batch perfection12

# 4. Switch back to NEW_BATCH anytime (keeps its own upload_state.json & UPLOAD_REPORT.md)
python abyss_uploader.py --batch new_batch
```

Or double-click [run_english.bat](run_english.bat) / [run_perfection12.bat](run_perfection12.bat) / [run_new_batch.bat](run_new_batch.bat).
