"""Browser-automated uploader for Internet Archive (archive.org/upload) via Playwright."""

from __future__ import annotations

import asyncio
import logging
import os
import re
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import quote


class ArchiveWebClient:
    """
    Uploads videos and PDFs via the Archive.org web UI (https://archive.org/upload)
    using a persistent Chrome profile so login happens once and web upload speeds are used.
    """

    def __init__(
        self,
        profile_dir: Path,
        *,
        headless: bool = False,
        default_tags: str = "education, lecture",
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.profile_dir = Path(profile_dir)
        self.headless = headless
        self.default_tags = default_tags
        self.logger = logger or logging.getLogger(__name__)
        self._playwright: Any = None
        self._context: Any = None
        self._upload_lock = asyncio.Lock()
        self._logged_in = False

    @property
    def is_configured(self) -> bool:
        return True

    async def _launch_context(self, headless: bool) -> None:
        from playwright.async_api import async_playwright

        self.profile_dir.mkdir(parents=True, exist_ok=True)
        if self._playwright is None:
            self._playwright = await async_playwright().start()

        launch_kwargs: dict[str, Any] = {
            "user_data_dir": str(self.profile_dir),
            "headless": headless,
            "args": ["--disable-blink-features=AutomationControlled"],
        }
        try:
            self._context = await self._playwright.chromium.launch_persistent_context(
                channel="chrome",
                **launch_kwargs,
            )
        except Exception:
            self._context = await self._playwright.chromium.launch_persistent_context(
                channel="msedge",
                **launch_kwargs,
            )

    async def ensure_browser_and_login(self) -> bool:
        """Ensure Chrome persistent context is open and user is logged into archive.org."""
        if self._context is None:
            await self._launch_context(headless=self.headless)

        if self._logged_in:
            return True

        page = await self._context.new_page()
        try:
            await page.goto("https://archive.org/upload/", wait_until="domcontentloaded", timeout=45000)
            await asyncio.sleep(1.5)
            body_text = (await page.inner_text("body")).lower()
            if "you must be logged in to upload" not in body_text and "/login" not in page.url.lower():
                self._logged_in = True
                return True

            # Need interactive login: relaunch visible if currently headless
            if self.headless:
                await page.close()
                await self._context.close()
                self._context = None
                await self._launch_context(headless=False)
                page = await self._context.new_page()

            await page.goto("https://archive.org/account/login", wait_until="domcontentloaded", timeout=45000)
            self.logger.warning(
                "Archive.org Web Login required! Chrome window me Archive.org login karein "
                "(ek hi baar karna hai, session '%s' me save ho jayega)...",
                self.profile_dir,
            )

            deadline = asyncio.get_running_loop().time() + 300.0
            while asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(2.5)
                cur_url = page.url.lower()
                if "/login" not in cur_url and "/account/login" not in cur_url:
                    await page.goto("https://archive.org/upload/", wait_until="domcontentloaded", timeout=45000)
                    await asyncio.sleep(1.5)
                    txt = (await page.inner_text("body")).lower()
                    if "you must be logged in to upload" not in txt:
                        self._logged_in = True
                        self.logger.info("Archive.org Web Login successful! Session saved.")
                        return True
            return False
        finally:
            try:
                await page.close()
            except Exception:
                pass

    async def _fill_required_fields(
        self,
        page: Any,
        *,
        title: str,
        filename: str,
        is_video: bool,
    ) -> Optional[str]:
        """Fill Description ('english lecture') and Subject Tags ('english') on archive.org/upload."""
        del title, filename, is_video

        # 1. Description: click #description_row -> fill WYSIWYG iframe body with "english lecture"
        desc_row = page.locator("#description_row").first
        if await desc_row.count() > 0:
            await desc_row.click()
            await asyncio.sleep(0.4)
            try:
                desc_body = page.frame_locator("#description_editor-wysiwyg-iframe").locator("body")
                await desc_body.click()
                await desc_body.fill("english lecture")
            except Exception:
                desc_ta = page.locator("#description_editor").first
                if await desc_ta.count() > 0:
                    await desc_ta.fill("english lecture")
            await asyncio.sleep(0.3)

        # 2. Subject Tags: click #subjects -> fill #subject_row input with "english" + Enter
        subj_span = page.locator("#subjects").first
        if await subj_span.count() > 0:
            await subj_span.click()
            await asyncio.sleep(0.4)
            subj_input = page.locator("#subject_row input").first
            if await subj_input.count() > 0:
                await subj_input.fill("english")
                await subj_input.press("Enter")
                await asyncio.sleep(0.4)

        # 3. Read auto-generated Page URL identifier (#item_id)
        try:
            item_id = await page.evaluate(
                """() => {
                    const el = document.querySelector('#item_id');
                    return el ? (el.innerText || el.textContent || '').trim() : null;
                }"""
            )
            return item_id or None
        except Exception:
            return None

    async def upload_file(
        self,
        file_path: Path,
        remote_key: str,
        *,
        is_video: bool = True,
        title: str = "",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        max_retries: int = 3,
        session: Any = None,
    ) -> tuple[bool, Optional[str], Optional[str]]:
        """Upload a local video or PDF via archive.org/upload in Chrome and return (ok, download_url, err)."""
        del remote_key, session
        if not file_path.exists():
            return False, None, f"File not found: {file_path}"

        file_size = os.path.getsize(file_path)
        timeout_total = 7200.0 if is_video else 900.0
        last_err = "Unknown Archive.org web upload error"

        async with self._upload_lock:
            for attempt in range(1, max_retries + 1):
                logged_in = await self.ensure_browser_and_login()
                if not logged_in:
                    return False, None, "Archive.org web login timed out"

                page = await self._context.new_page()
                try:
                    await page.goto("https://archive.org/upload/", wait_until="domcontentloaded", timeout=45000)
                    await asyncio.sleep(1.0)

                    # Some views show an initial "Upload Files" button before the dropzone
                    file_input = page.locator('input[type="file"]').first
                    if await file_input.count() == 0:
                        upload_entry_btn = page.locator(
                            'a:has-text("Upload Files"), button:has-text("Upload Files")'
                        ).first
                        if await upload_entry_btn.count() > 0:
                            await upload_entry_btn.click()
                            await asyncio.sleep(1.5)
                            file_input = page.locator('input[type="file"]').first

                    await file_input.wait_for(state="attached", timeout=30000)
                    await file_input.set_input_files(str(file_path))

                    # Wait for the submit button ("Upload and Create Your Item") to appear
                    submit_btn = page.locator(
                        'button:has-text("Upload and Create Your Item"), '
                        'input[type="submit"][value*="Upload and Create"], '
                        '#upload_button'
                    ).first
                    await submit_btn.wait_for(state="visible", timeout=30000)

                    guessed_id = await self._fill_required_fields(
                        page,
                        title=title,
                        filename=file_path.name,
                        is_video=is_video,
                    )

                    # Wait briefly for any async identifier validation, then click submit
                    await asyncio.sleep(0.8)
                    await submit_btn.click()

                    # Monitor upload progress until redirect to /details/<identifier>
                    start_t = asyncio.get_running_loop().time()
                    last_pct = 0.0
                    if progress_cb:
                        progress_cb(0, file_size)

                    item_identifier: Optional[str] = None
                    while asyncio.get_running_loop().time() - start_t < timeout_total:
                        cur_url = page.url
                        m_url = re.search(r"archive\.org/details/([A-Za-z0-9._-]+)", cur_url)
                        if m_url:
                            item_identifier = m_url.group(1)
                            break

                        try:
                            state_info = await page.evaluate(
                                """() => {
                                    const bodyTxt = document.body ? document.body.innerText : '';
                                    const detailsLink = document.querySelector('a[href*="/details/"]');
                                    const progBar = document.querySelector('.progress-bar, [role="progressbar"]');
                                    let pct = null;
                                    if (progBar) {
                                        const aria = progBar.getAttribute('aria-valuenow');
                                        if (aria && !isNaN(parseFloat(aria))) pct = parseFloat(aria);
                                        else if (progBar.style && progBar.style.width && progBar.style.width.endsWith('%')) {
                                            const w = parseFloat(progBar.style.width);
                                            if (!isNaN(w)) pct = w;
                                        }
                                    }
                                    if (pct === null) {
                                        const m = bodyTxt.match(/(\\d{1,3}(?:\\.\\d+)?)\\s*%/);
                                        if (m) pct = parseFloat(m[1]);
                                    }
                                    const errEl = document.querySelector('.alert-danger, .error-message, [class*="error" i]');
                                    const errTxt = errEl && errEl.offsetParent !== null ? errEl.innerText.trim() : '';
                                    return {
                                        pct,
                                        detailsHref: detailsLink ? detailsLink.getAttribute('href') : null,
                                        complete: /upload is complete|item has been created|successfully uploaded/i.test(bodyTxt),
                                        errTxt,
                                    };
                                }"""
                            )
                        except Exception as eval_exc:
                            if "execution context was destroyed" in str(eval_exc).lower() or "navigation" in str(eval_exc).lower():
                                await asyncio.sleep(0.5)
                                continue
                            raise

                        pct = state_info.get("pct")
                        if isinstance(pct, (int, float)) and 0 <= pct <= 100:
                            if pct > last_pct:
                                last_pct = float(pct)
                                if progress_cb:
                                    progress_cb(min(file_size, int(file_size * (last_pct / 100.0))), file_size)

                        details_href = state_info.get("detailsHref")
                        if details_href and state_info.get("complete"):
                            m_href = re.search(r"/details/([A-Za-z0-9._-]+)", details_href)
                            if m_href:
                                item_identifier = m_href.group(1)
                                break

                        err_txt = (state_info.get("errTxt") or "").strip()
                        if err_txt and ("already exists" in err_txt.lower() or "failed" in err_txt.lower()):
                            raise RuntimeError(err_txt[:200])

                        await asyncio.sleep(0.5)

                    if not item_identifier and guessed_id:
                        # Check if item exists via details link or fallback
                        raise TimeoutError("Timed out waiting for Archive.org item URL after upload")

                    if not item_identifier:
                        raise TimeoutError("Could not extract Archive.org item identifier after upload")

                    if progress_cb:
                        progress_cb(file_size, file_size)

                    download_url = f"https://archive.org/download/{item_identifier}/{quote(file_path.name)}"
                    self.logger.debug("Archive.org Web OK '%s' -> %s", file_path.name, download_url)
                    return True, download_url, None
                except Exception as exc:
                    last_err = str(exc) or exc.__class__.__name__
                    self.logger.warning(
                        "Archive.org Web upload error for %s: %s (%d/%d)",
                        file_path.name,
                        last_err,
                        attempt,
                        max_retries,
                    )
                    if attempt < max_retries:
                        if progress_cb:
                            progress_cb(0, file_size)
                        await asyncio.sleep(3.0 * attempt)
                finally:
                    try:
                        await page.close()
                    except Exception:
                        pass

        return False, None, last_err

    async def close(self) -> None:
        if self._context is not None:
            try:
                await self._context.close()
            except Exception:
                pass
            self._context = None
        if self._playwright is not None:
            try:
                await self._playwright.stop()
            except Exception:
                pass
            self._playwright = None
