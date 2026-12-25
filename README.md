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

---

## Telegram Post Extractor (GitHub Actions, Sanumo Base only)

`extract_upload_pipeline.py` + `.github/workflows/extract_posts.yml` extract on-demand posts/albums from Telegram and upload from an ephemeral GitHub runner (nothing saved on your PC):

| Media | Destinations |
|---|---|
| **Video** | **Sanumo Base** (`-1002621281153`) + **Byse.sx** + **Vidara** + **Abyss** |
| **Non-video** (PDF / document / photo / audio) | **Sanumo Base** + **Internet Archive** + **Pone.rs** |
| Text-only / no media | Skipped (`skipped_no_media`) |

- **Pone.rs instead of Catbox for non-video**: Catbox is blocked from GitHub Actions runners (`HTTP 412`), while Pone.rs (`POST https://pone.rs/upload`, `files[]`) works from runners, needs no API key, and allows files up to 1 GiB (larger files are marked skipped).
- **@Filetosed_bot is not used** — no link generation/forwarding; files are only added to Sanumo Base.
- Temp files stay on the runner's ephemeral disk and are deleted right after upload.
- Progress is stored in two places:
  1. `state/extract_state.enc.json` — Fernet-encrypted, committed back to this repo.
  2. Telegram **Saved Messages** (`KETTER_STATE_V1`) of the logged-in account (`@Bookwormislie`).
- Reruns skip already-complete destinations and retry only missing/failed ones (`--force` to reupload).
- Successful links are indexed in [`reports/upload_links.md`](./reports/upload_links.md), one row per file with Telegram, Byse, Vidara, Abyss, Archive.org and Pone status/URLs.
- Manual runs can keep auto-resume enabled. The scheduled workflow retries unfinished/paused work every six hours and disables itself once the queue completes.

### Run from GitHub Actions

1. Repo → **Settings → Secrets and variables → Actions** already has `DOTENV_B64` (same `.env` used by existing workflows), `TG_BOOKWORM_SESSION` (@Bookwormislie StringSession, used by the extractor for fetch + Sanumo Base upload) and `ABYSS_API_KEY` (Abyss video uploads). Add one more secret:
   - `STATE_ENCRYPTION_KEY` — generate with:
     ```powershell
     python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
     ```
2. **Actions → Extract Telegram Posts → Run workflow**:
   - `specs`: links/ranges, e.g. `https://t.me/c/1234567890/100-110`, `@SomeChannel:5-8`, `channel/10,12,15-17`, `-1002621281153:50-60` (space/comma/newline/semicolon separated).
   - `batch_name`: folder/caption name (e.g. `Maths Hero Batch 1`).
   - `dry_run=true`: fetch metadata only (no download/upload/state write).
   - `force=false`: dedupe on; `true` only if intentionally reuploading.
   - `time_budget`: default `300` minutes (workflow job max ~6h; pipeline stops gracefully and saves state).
   - `auto_resume=true`: remember this run's specs and retry unfinished work every six hours; the queue turns itself off after successful completion.
3. The workflow commits the updated encrypted state file back to this repo (`contents: write`) and syncs Telegram Saved Messages.

### Local CLI (debugging)

```powershell
python extract_upload_pipeline.py --specs "https://t.me/c/1234567890/100-110" --batch-name "Test Batch" --dry-run
```

Flags: `--specs-file`, `--state-file`, `--state-plain` (local/private only), `--force`, `--report`, `--tmp-dir`, `--time-budget-minutes`, `--skip-telegram/--skip-byse/--skip-vidara/--skip-abyss/--skip-archive/--skip-pone`, `--no-telegram-state`.

Tests:

```powershell
python -B tests/test_extract_upload_pipeline.py
```

---

## L1 Revision Batches Uploader (five batches, Stutosed backup topics)

`revision_batches_pipeline.py` + `.github/workflows/revision_batches.yml` upload the five restricted L1 revision batches from their source Telegram channels into the **Stutosed backup** forum (`-1005905232045`). All five batches share one pinned Telegram topic named `CS (GATE 2027) L-1- [CS_GATE_2027] Revision_Course_Recorded`; Byse, Vidara, and Abyss retain a separate exact folder per batch:

| Batch | Byse / Vidara / Abyss folder name |
|---|---|
| `CS` | `CS (GATE 2027) L-1- [CS_GATE_2027] Revision_Course_Recorded` |
| `ME` | `ME L1 ME ESE & GATE 2026 Revision Course Mechanical Engineering` |
| `CE` | `CE L1 CE ESE & GATE 2026 Revision Course Civil Engineering` |
| `EE` | `EE L1 EE- ESE & GATE 2026 Revision Course` |
| `ECE` | `ECE L1_Electronics_Engineering_EC_ESE_+_GATE_2027_Revision_Course_Recorded` |

Routing and naming:

- **Video** -> Stutosed Telegram topic + **Byse** + **Vidara** + **Abyss** + **Pone.rs** (Pone.rs skips files >1 GiB and records them as `skipped`; still complete).
- **PDF/document** -> Stutosed Telegram topic + **Internet Archive** (exact filename key) + **Pone.rs**.
- Telegram copies preserve the source caption text and formatting entities verbatim.
- Action logs show per-file download/host progress bars with percentage, transferred bytes, speed, ETA, and batch file count.
- Source files are named `{source subtopic title} - {source filename}` (sanitized), preserving exact source message order. Duplicate source names remain separate uploads.
- Videos get an ffmpeg-generated JPEG thumbnail (`thumb=`) so Telegram previews are not black.
- Byse/Vidara/Abyss must use the exact batch folder; folder or Abyss move failures are never silently treated as root uploads. Abyss daily quota is checked before each upload; quota-deferred files stay pending and retry on the next run.
- Temp media exists only on the ephemeral GitHub runner and is deleted after every file.

Progress/state:

1. `state/revision_state.enc.json` — Fernet-encrypted, committed back to the repo by the workflow.
2. Telegram **Saved Messages** (`KETTER_REVISION_STATE_V1` / `revision_state.json`) for cross-run dedupe.
3. [`reports/revision_upload_links.md`](./reports/revision_upload_links.md) — cumulative per-file Telegram, Byse, Vidara, Abyss, Archive, and Pone links; the workflow commits it after each run.

Reruns upload only missing/failed destinations. Telegram upload order is protected: if a pending media item fails on Stutosed, that batch stops instead of posting later items out of order.

### Run from GitHub Actions

1. Add/verify the Actions secrets: existing `DOTENV_B64` (Telegram/host keys), `TG_BOOKWORM_SESSION`, `STATE_ENCRYPTION_KEY`, `ABYSS_API_KEY`. For Abyss exact-folder moves also provide `ABYSS_EMAIL` + `ABYSS_PASSWORD` (or `ABYSS_BEARER_TOKEN`) via `.env`/secrets.
2. To start one batch individually, use **Actions → Upload CS/ME/CE/EE/ECE Revision Batch → Run workflow**. The combined **Upload L1 Revision Batches** workflow also accepts `all` or a comma-separated batch selection:
   - `batches`: `all` or comma-separated `CS, ME, CE, EE, ECE`.
   - `dry_run=true`: metadata only (no uploads/topics/state).
   - `topics_only=true`: only create/reuse + pin the shared Stutosed topic.
   - `force=false`: dedupe on; `true` reuploads selected batches.
   - `skip_notion=true`: disable Notion sync.
   - `time_budget`: default `300` minutes; the job stops before the 355-minute GitHub limit and saves state.
3. The combined workflow runs automatically every six hours, resumes unfinished files across all batches, and serializes runs to protect shared state and Abyss's daily quota. Each run commits encrypted state and updated link logs.

### Optional Notion sync (one row per batch)

When all three are configured (workflow secrets or `.env`), the pipeline creates/reuses one Notion database row per batch and updates links:

- `NOTION_TOKEN` — Notion integration secret (share the database with the integration).
- `NOTION_DATABASE_URL` or `NOTION_DATABASE_ID` — database URL/ID.
- Optional: `NOTION_SYNC_HOSTS` (default `archive,pone,catbox`), `NOTION_PROPERTY_MAP` (JSON e.g. `{"archive":"Archive URL","pone":"Pone Link"}`), `NOTION_CREATE_MISSING_PROPERTIES` (default `true`).
- Existing columns are discovered by common aliases; missing `rich_text` columns can be auto-created. Single-URL columns with multiple links get a child page listing all links. Empty Catbox clears any stale link on an existing column (no new Catbox column is created). If Notion secrets are absent, sync is skipped gracefully and uploads continue.

### Local CLI (dry-run / topics only)

```powershell
python revision_batches_pipeline.py --batches all --dry-run
python revision_batches_pipeline.py --topics-only
```

Flags: `--batches`, `--dry-run`, `--topics-only`, `--force`, `--skip-notion`, `--skip-byse/--skip-vidara/--skip-abyss/--skip-archive/--skip-pone`, `--state-file`, `--state-plain` (local/private only), `--no-telegram-state`, `--report`, `--tmp-dir`, `--time-budget-minutes`.

Tests:

```powershell
python -B tests/test_revision_batches.py
python -B tests/test_extract_upload_pipeline.py
python -B tests/test_uploader.py
```
