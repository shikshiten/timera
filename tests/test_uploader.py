"""Unit tests for abyss_uploader and abyss_client."""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path, PureWindowsPath
from unittest.mock import patch

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from abyss_client import AbyssClient, RemoteFile, UploadResult, normalize_filename
from archive_catbox_client import ArchiveOrgClient, CatboxClient, parse_curl_progress_bytes
from telegram_backup_client import TelegramBackupClient, build_telegram_caption
from abyss_uploader import (
    clean_lecture_title,
    clean_subject_name,
    delete_local_lecture,
    is_file_stable,
    is_record_complete,
    load_state,
    parse_args,
    resolve_batch_settings,
    save_state,
    scan_lectures,
    sync_remote_files,
    upload_batch,
    write_markdown_report,
)
import logging


class TestAbyssUploader(unittest.TestCase):
    def test_clean_subject_strips_strikethrough(self) -> None:
        raw = "S\u0336i\u0336m\u0336p\u0336l\u0336i\u0336f\u0336i\u0336c\u0336a\u0336t\u0336i\u0336o\u0336n\u0336"
        self.assertEqual(clean_subject_name(raw), "Simplification")
        self.assertEqual(clean_subject_name("NEW_BATCH"), "General")
        self.assertEqual(clean_subject_name("PERFECTION_12"), "General")
        self.assertEqual(
            clean_subject_name("├ ᴘᴇʀғᴇᴄᴛɪᴏɴ 12.0 - ᴘʀᴇʟɪᴍꜱ + ᴍᴀɪɴꜱ"),
            "Perfection 12.0 - Prelims + Mains",
        )
        self.assertEqual(clean_subject_name("└ ɢʀᴀᴍᴍᴀʀ ɢʀᴀɴᴛʜ"), "Grammar Granth")

    def test_clean_lecture_title(self) -> None:
        self.assertEqual(
            clean_lecture_title("043 - Number Series Basic and Types.mp4"),
            "Number Series Basic and Types",
        )

    def test_normalize_filename_decodes_percent_encoding(self) -> None:
        encoded = "023%20-%20Simplification%20%26%20Approximation%20Part%20-%203.mp4"
        plain = "023 - Simplification & Approximation Part - 3.mp4"
        self.assertEqual(normalize_filename(encoded), normalize_filename(plain))

    def test_scan_lectures_filters_part_and_pdf(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            subj = root / "S\u0336p\u0336e\u0336e\u0336d\u0336"
            subj.mkdir()
            (root / "temp_pdfs").mkdir()
            (root / "temp_pdfs" / "ignore.mp4").write_bytes(b"1234")
            (subj / "001 - Intro.mp4").write_bytes(b"video-data")
            (subj / "002 - Notes.pdf").write_bytes(b"pdf-data")
            (subj / "003 - Next.mp4.part").write_bytes(b"partial-data")

            summary = scan_lectures(root)
            self.assertEqual(len(summary.lectures), 1)
            self.assertEqual(summary.lectures[0].subject, "Speed")
            self.assertEqual(summary.lectures[0].filename, "001 - Intro.mp4")
            self.assertEqual(summary.skipped_partial, 1)
            self.assertEqual(summary.skipped_non_video, 1)

    def test_sync_remote_files_matches_encoded_and_skips_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            subj = root / "Number Series"
            subj.mkdir()
            vid1 = subj / "043 - Number Series & Types.mp4"
            vid1.write_bytes(b"x" * 100)
            vid2 = subj / "045 - Next.mp4"
            vid2.write_bytes(b"y" * 200)

            summary = scan_lectures(root)
            client = AbyssClient(api_key="dummy")
            fake_remote = [
                RemoteFile(
                    file_id="slugOK",
                    name="043%20-%20Number%20Series%20%26%20Types.mp4",
                    decoded_name="043 - Number Series & Types.mp4",
                    size=100,
                    status="ready",
                    folder_id=None,
                    folder_name="Root",
                ),
                RemoteFile(
                    file_id="slugERR",
                    name="045 - Next.mp4",
                    decoded_name="045 - Next.mp4",
                    size=200,
                    status="error",
                    folder_id=None,
                    folder_name="Root",
                ),
            ]

            state = {"uploads": {}, "errors": {}}
            logger = logging.getLogger("test")
            with patch.object(client, "list_all_remote_files", return_value=fake_remote):
                matched, confirmed_keys = sync_remote_files(client, summary.lectures, state, logger)

            self.assertEqual(matched, 1)
            self.assertEqual(confirmed_keys, {"Number Series/043 - Number Series & Types.mp4"})
            self.assertIn("Number Series/043 - Number Series & Types.mp4", state["uploads"])
            self.assertNotIn("Number Series/045 - Next.mp4", state["uploads"])

    def test_state_and_markdown_report_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            src = tmp_dir / "src"
            (src / "Math").mkdir(parents=True)
            f = src / "Math" / "001 - Lesson.mp4"
            f.write_bytes(b"abc")

            summary = scan_lectures(src)
            state_path = tmp_dir / "state.json"
            report_path = tmp_dir / "REPORT.md"

            state = {
                "uploads": {
                    "Math/001 - Lesson.mp4": {
                        "slug": "abc123",
                        "iframe_url": "https://player.abyssplayer.com/abc123",
                        "remote_folder": "Root",
                        "remote_status": "ready",
                    }
                },
                "errors": {},
            }
            save_state(state_path, state)
            loaded = load_state(state_path)
            self.assertEqual(loaded["uploads"]["Math/001 - Lesson.mp4"]["slug"], "abc123")

            write_markdown_report(report_path, loaded, summary.lectures)
            text = report_path.read_text(encoding="utf-8")
            self.assertIn("abc123", text)
            self.assertIn("001 - Lesson.mp4", text)

    def test_streaming_upload_success_mocked(self) -> None:
        class FakeResp:
            status = 200
            headers = {}

            def __init__(self, payload: dict) -> None:
                self._payload = payload

            async def text(self) -> str:
                return json.dumps(self._payload)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class FakeSession:
            def __init__(self, *args, **kwargs) -> None:
                pass

            def post(self, url, data=None, **kwargs):
                async def drain():
                    async for _ in data():
                        pass

                self._data = data
                return FakeRespWithDrain(data)

            async def close(self):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class FakeRespWithDrain(FakeResp):
            def __init__(self, form) -> None:
                super().__init__({"status": True, "slug": "xyz999", "urlIframe": "https://player.abyssplayer.com/xyz999"})
                self._form = form

            async def __aenter__(self):
                # Consume the FormData stream so progress_cb fires
                mp = self._form()
                for part in mp._parts:
                    val = part[0]
                    if hasattr(val, "write"):
                        pass
                # Directly iterate field value if it's an async generator
                for field_opts, _, val in self._form._fields:
                    if hasattr(val, "__aiter__"):
                        async for _ in val:
                            pass
                return self

        with tempfile.TemporaryDirectory() as tmp:
            fp = Path(tmp) / "001 - Test Video.mp4"
            fp.write_bytes(b"hello world" * 100)
            client = AbyssClient(api_key="testkey")
            progress_events = []

            with patch("abyss_client.aiohttp.ClientSession", FakeSession):
                res = asyncio.run(
                    client.upload_file_streaming(
                        str(fp),
                        progress_cb=lambda s, t: progress_events.append((s, t)),
                    )
                )

            self.assertTrue(res.success)
            self.assertEqual(res.slug, "xyz999")
            self.assertTrue(any(s == t for s, t in progress_events))

    def test_move_file_uses_parent_id_query_param(self) -> None:
        client = AbyssClient(api_key="testkey", bearer_token="jwt123")
        captured = {}

        class FakeResp:
            status_code = 200
            text = "{}"
            headers = {}

        def fake_request(method, url, **kwargs):
            captured["method"] = method
            captured["url"] = url
            captured["params"] = kwargs.get("params")
            captured["headers"] = kwargs.get("headers")
            return FakeResp()

        with patch("abyss_client.requests.request", side_effect=fake_request):
            ok = client.move_file_to_folder("slug123", "folder456")

        self.assertTrue(ok)
        self.assertEqual(captured["method"], "PATCH")
        self.assertEqual(captured["url"], "https://api.abyss.to/v1/files/slug123")
        self.assertEqual(captured["params"], {"parentId": "folder456"})
        self.assertEqual(captured["headers"], {"Authorization": "Bearer jwt123"})

    def test_upload_batch_auto_deletes_only_on_success_and_keeps_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            src = tmp_dir / "src"
            subj = src / "Math"
            subj.mkdir(parents=True)
            vid_ok = subj / "001 - Success.mp4"
            vid_ok.write_bytes(b"good-video")
            vid_fail = subj / "002 - Fail.mp4"
            vid_fail.write_bytes(b"bad-video")
            pdf_keep = subj / "003 - Notes.pdf"
            pdf_keep.write_bytes(b"pdf-data")

            summary = scan_lectures(src)
            state_path = tmp_dir / "state.json"
            report_path = tmp_dir / "REPORT.md"
            state = {"uploads": {}, "errors": {}}
            logger = logging.getLogger("test_delete")
            client = AbyssClient(api_key="dummy")

            async def fake_upload(file_path, progress_cb=None, max_retries=3, **kwargs):
                if file_path.endswith("001 - Success.mp4"):
                    return UploadResult(success=True, slug="ok123", iframe_url="https://player.abyssplayer.com/ok123")
                return UploadResult(success=False, error="network failure")

            with patch.object(client, "upload_file_streaming", side_effect=fake_upload):
                ok, failed = asyncio.run(
                    upload_batch(
                        client=client,
                        pending=summary.lectures,
                        state=state,
                        state_path=state_path,
                        report_path=report_path,
                        all_lectures=summary.lectures,
                        root_folder_name="NEW_BATCH",
                        concurrency=1,
                        logger=logger,
                        auto_delete=True,
                    )
                )

            self.assertEqual((ok, failed), (1, 1))
            self.assertFalse(vid_ok.exists())
            self.assertTrue(vid_fail.exists())
            self.assertTrue(pdf_keep.exists())
            self.assertTrue(state["uploads"]["Math/001 - Success.mp4"]["local_deleted"])

            # Verify report still lists deleted uploaded lecture even after rescanning empty folder
            rescan = scan_lectures(src)
            write_markdown_report(report_path, state, rescan.lectures)
            report_text = report_path.read_text(encoding="utf-8")
            self.assertIn("001 - Success.mp4", report_text)
            self.assertIn("Deleted", report_text)
            self.assertIn("002 - Fail.mp4", report_text)

    def test_delete_local_lecture_respects_keep_local_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "Math"
            src.mkdir()
            vid = src / "001 - Keep.mp4"
            vid.write_bytes(b"keep-me")
            lec = scan_lectures(Path(tmp)).lectures[0]
            rec = {"slug": "s1"}
            logger = logging.getLogger("test_keep")
            self.assertTrue(delete_local_lecture(lec, rec, logger))
            self.assertFalse(vid.exists())
            self.assertTrue(rec["local_deleted"])

    def test_is_file_stable_checks_non_empty_and_readable(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "video.mp4"
            p.write_bytes(b"")
            self.assertFalse(is_file_stable(p, settle_seconds=0.05, recent_window=0))
            p.write_bytes(b"valid-bytes")
            self.assertTrue(is_file_stable(p, settle_seconds=0.05, recent_window=0))

    def test_bearer_auto_relogin_on_401(self) -> None:
        client = AbyssClient(api_key="testkey")
        calls = []

        class Resp:
            def __init__(self, status_code, payload=None):
                self.status_code = status_code
                self._payload = payload or {}
                self.text = json.dumps(self._payload)
                self.headers = {}

            def json(self):
                return self._payload

        def fake_request(method, url, **kwargs):
            calls.append((method, url, kwargs.get("headers")))
            if url.endswith("/auth/login"):
                return Resp(200, {"token": f"tok_{len(calls)}"})
            # First PATCH returns 401, retry after auto-relogin returns 200
            if len([c for c in calls if "/v1/files/" in c[1]]) == 1:
                return Resp(401, {"message": "Expired"})
            return Resp(200, {"id": "slug123"})

        with patch("abyss_client.requests.request", side_effect=fake_request):
            self.assertTrue(client.login("u@example.com", "secret"))
            self.assertTrue(client.move_file_to_folder("slug123", "folder456"))

        patch_calls = [c for c in calls if "/v1/files/" in c[1]]
        self.assertEqual(len(patch_calls), 2)
        self.assertEqual(patch_calls[1][2]["Authorization"], "Bearer tok_3")

    def test_sync_remote_files_prunes_stale_missing_remote_entries(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            subj = root / "Math"
            subj.mkdir()
            vid = subj / "001 - Deleted Remotely.mp4"
            vid.write_bytes(b"video-bytes")

            summary = scan_lectures(root)
            client = AbyssClient(api_key="dummy")
            state = {
                "uploads": {
                    "Math/001 - Deleted Remotely.mp4": {
                        "slug": "stale404",
                        "filename": "001 - Deleted Remotely.mp4",
                        "subject": "Math",
                        "size": 11,
                        "remote_folder": "Root",
                        "remote_folder_id": None,
                    }
                },
                "errors": {},
            }
            logger = logging.getLogger("test_prune")
            with patch.object(client, "list_all_remote_files", return_value=[]):
                matched, confirmed = sync_remote_files(client, summary.lectures, state, logger)

            self.assertEqual(matched, 0)
            self.assertEqual(confirmed, set())
            self.assertNotIn("Math/001 - Deleted Remotely.mp4", state["uploads"])

    def test_resolve_batch_settings_isolates_perfection12_and_new_batch(self) -> None:
        p12_args = parse_args(["--batch", "perfection12"])
        src, root_f, st_p, rep_p = resolve_batch_settings(p12_args)
        self.assertEqual(PureWindowsPath(str(src)).name, "PERFECTION_12")
        self.assertEqual(root_f, "Perfection 12.0 2026")
        self.assertEqual(st_p.name, "upload_state_perfection12.json")
        self.assertEqual(rep_p.name, "UPLOAD_REPORT_PERFECTION_12.md")

        nb_args = parse_args(["--batch", "new_batch"])
        src2, root_f2, st_p2, rep_p2 = resolve_batch_settings(nb_args)
        self.assertEqual(PureWindowsPath(str(src2)).name, "NEW_BATCH")
        self.assertEqual(root_f2, "NEW_BATCH")
        self.assertEqual(st_p2.name, "upload_state.json")
        self.assertEqual(rep_p2.name, "UPLOAD_REPORT.md")

        en_args = parse_args(["--batch", "english"])
        src3, root_f3, st_p3, rep_p3 = resolve_batch_settings(en_args)
        self.assertEqual(PureWindowsPath(str(src3)).name, "English Language & Comprehension")
        self.assertEqual(root_f3, "English Language & Comprehension")
        self.assertEqual(st_p3.name, "upload_state_english.json")
        self.assertEqual(rep_p3.name, "UPLOAD_REPORT_ENGLISH.md")

    def test_list_all_remote_files_scopes_to_target_root_folder(self) -> None:
        client = AbyssClient(api_key="dummy")
        visited = []

        def fake_list(folder_id=None, max_results=100):
            visited.append(folder_id)
            if folder_id is None:
                return {
                    "items": [
                        {"isDir": True, "id": "f_other", "name": "NEW_BATCH"},
                        {"isDir": True, "id": "f_p12", "name": "Perfection 12.0 2026"},
                        {"isDir": False, "id": "root_vid", "name": "root.mp4", "size": 100, "status": "ready"},
                    ]
                }
            if folder_id == "f_p12":
                return {
                    "items": [
                        {"isDir": False, "id": "p12_vid", "name": "001.mp4", "size": 200, "status": "ready"},
                    ]
                }
            raise AssertionError(f"Should not have traversed {folder_id}")

        with patch.object(client, "list_resources", side_effect=fake_list):
            files = client.list_all_remote_files(target_root_folder="Perfection 12.0 2026")

        self.assertEqual(visited, [None, "f_p12"])
        self.assertEqual([f.file_id for f in files] if False else {f.file_id for f in files}, {"root_vid", "p12_vid"})

    def test_parse_curl_progress_bytes(self) -> None:
        line = " 42  516M    0     0   42  217M      0  1234k  0:07:08  0:03:00  0:04:08 1450k"
        self.assertEqual(parse_curl_progress_bytes(line, 1000), 420)
        self.assertIsNone(parse_curl_progress_bytes("  % Total    % Received", 1000))

    def test_telegram_backup_and_filetosed_link_integration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            src = tmp_dir / "src"
            subj = src / "english-spl"
            subj.mkdir(parents=True)
            vid = subj / "010 - Noun.mp4"
            vid.write_bytes(b"video-bytes")
            sess = tmp_dir / "tg.session"
            sess.write_bytes(b"dummy")

            summary = scan_lectures(src)
            state_path = tmp_dir / "state.json"
            report_path = tmp_dir / "REPORT.md"
            state = {"uploads": {}, "errors": {}}
            logger = logging.getLogger("test_tg")
            abyss = AbyssClient(api_key="dummy")
            tg = TelegramBackupClient(sess, 12345, "hash", backup_channel_id=-1002621281153, logger=logger)

            async def fake_abyss(file_path, progress_cb=None, max_retries=3, **kwargs):
                return UploadResult(success=True, slug="tgslug", iframe_url="https://player.abyssplayer.com/tgslug")

            async def fake_tg_connect():
                return True

            async def fake_tg_close():
                return None

            async def fake_tg_upload(file_path, *, caption, is_video, progress_cb=None, max_retries=3):
                self.assertIn("english-spl", caption)
                self.assertTrue(is_video)
                return True, "https://t.me/Filetosed_bot?start=abc123", "https://t.me/c/2621281153/99", None

            with patch.object(abyss, "upload_file_streaming", side_effect=fake_abyss), \
                 patch.object(tg, "connect", side_effect=fake_tg_connect), \
                 patch.object(tg, "close", side_effect=fake_tg_close), \
                 patch.object(tg, "upload_and_get_link", side_effect=fake_tg_upload):
                ok, failed = asyncio.run(
                    upload_batch(
                        client=abyss,
                        pending=summary.lectures,
                        state=state,
                        state_path=state_path,
                        report_path=report_path,
                        all_lectures=summary.lectures,
                        root_folder_name="English Language & Comprehension",
                        concurrency=1,
                        logger=logger,
                        auto_delete=True,
                        telegram_client=tg,
                    )
                )

            self.assertEqual((ok, failed), (1, 0))
            self.assertFalse(vid.exists())
            rec = state["uploads"]["english-spl/010 - Noun.mp4"]
            self.assertEqual(rec["filestore_url"], "https://t.me/Filetosed_bot?start=abc123")
            self.assertEqual(rec["tg_backup_url"], "https://t.me/c/2621281153/99")
            report_text = report_path.read_text(encoding="utf-8")
            self.assertIn("https://t.me/Filetosed_bot?start=abc123", report_text)
            self.assertIn("https://t.me/c/2621281153/99", report_text)

    def test_multi_target_video_and_pdf_upload_and_auto_delete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            src = tmp_dir / "src"
            subj = src / "Grammar Granth"
            subj.mkdir(parents=True)
            vid = subj / "028 - Active.mp4"
            vid.write_bytes(b"video-bytes")
            pdf = subj / "029 - Notes.pdf"
            pdf.write_bytes(b"pdf-bytes")

            summary = scan_lectures(src, include_pdfs=True)
            self.assertEqual(len(summary.lectures), 2)

            state_path = tmp_dir / "state.json"
            report_path = tmp_dir / "REPORT.md"
            state = {"uploads": {}, "errors": {}}
            logger = logging.getLogger("test_multi")
            abyss = AbyssClient(api_key="dummy")
            archive = ArchiveOrgClient("ak", "sk", video_bucket="v_bkt", pdf_bucket="p_bkt", logger=logger)
            catbox = CatboxClient("uhash", logger=logger)

            async def fake_abyss(file_path, progress_cb=None, max_retries=3, **kwargs):
                return UploadResult(success=True, slug="ab123", iframe_url="https://player.abyssplayer.com/ab123")

            async def fake_arch(file_path, remote_key, *, is_video=True, title="", progress_cb=None, max_retries=5, **kwargs):
                bkt = "v_bkt" if is_video else "p_bkt"
                return True, f"https://archive.org/download/{bkt}/{remote_key}", None

            async def fake_catbox(file_path, progress_cb=None, max_retries=3, **kwargs):
                return True, "https://files.catbox.moe/test.pdf", None

            with patch.object(abyss, "upload_file_streaming", side_effect=fake_abyss), \
                 patch.object(archive, "upload_file", side_effect=fake_arch), \
                 patch.object(catbox, "upload_pdf", side_effect=fake_catbox):
                ok, failed = asyncio.run(
                    upload_batch(
                        client=abyss,
                        pending=summary.lectures,
                        state=state,
                        state_path=state_path,
                        report_path=report_path,
                        all_lectures=summary.lectures,
                        root_folder_name="Perfection 12.0 2026",
                        concurrency=1,
                        logger=logger,
                        auto_delete=True,
                        archive_client=archive,
                        catbox_client=catbox,
                    )
                )

            self.assertEqual((ok, failed), (2, 0))
            self.assertFalse(vid.exists())
            self.assertFalse(pdf.exists())
            self.assertTrue(is_record_complete(state["uploads"]["Grammar Granth/028 - Active.mp4"], "video", archive_enabled=True))
            self.assertTrue(is_record_complete(state["uploads"]["Grammar Granth/029 - Notes.pdf"], "pdf", archive_enabled=True, catbox_enabled=True))
            report_text = report_path.read_text(encoding="utf-8")
            self.assertIn("https://archive.org/download/v_bkt/", report_text)
            self.assertIn("https://archive.org/download/p_bkt/", report_text)
            self.assertIn("https://files.catbox.moe/test.pdf", report_text)

    def test_archive_web_client_uploads_and_returns_download_url(self) -> None:
        from archive_web_client import ArchiveWebClient

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            vid = root / "007 - Class-07 Noun.mp4"
            vid.write_bytes(b"video-content-bytes")

            class FakeLocator:
                def __init__(self, count_val: int = 1):
                    self._count = count_val

                @property
                def first(self):
                    return self

                async def count(self) -> int:
                    return self._count

                async def wait_for(self, **kwargs) -> None:
                    return None

                async def set_input_files(self, path: str) -> None:
                    return None

                async def click(self) -> None:
                    page.url = "https://archive.org/details/class-07-noun-test"

                async def is_visible(self) -> bool:
                    return True

                async def input_value(self) -> str:
                    return "education, lecture"

                async def fill(self, value: str) -> None:
                    return None

                async def press(self, key: str) -> None:
                    return None

            class FakeFrameLocator:
                def locator(self, sel: str) -> FakeLocator:
                    return FakeLocator(1)

            class FakePage:
                def __init__(self):
                    self.url = "https://archive.org/upload/"
                    self.frames = []
                    self.main_frame = self

                async def goto(self, url: str, **kwargs) -> None:
                    self.url = url

                async def inner_text(self, sel: str) -> str:
                    return "Choose files to upload"

                def locator(self, sel: str) -> FakeLocator:
                    return FakeLocator(1)

                def frame_locator(self, sel: str) -> FakeFrameLocator:
                    return FakeFrameLocator()

                async def evaluate(self, script: str, arg=None):
                    if "#item_id" in script:
                        return "class-07-noun-test"
                    return {"pct": 100, "detailsHref": "/details/class-07-noun-test", "complete": True, "errTxt": ""}

                async def close(self) -> None:
                    return None

            page = FakePage()

            class FakeContext:
                async def new_page(self) -> FakePage:
                    return page

                async def close(self) -> None:
                    return None

            client = ArchiveWebClient(profile_dir=root / "profile", headless=True)
            client._context = FakeContext()

            seen_progress: list[tuple[int, int]] = []
            ok, url, err = asyncio.run(
                client.upload_file(
                    vid,
                    "Noun/007 - Class-07 Noun.mp4",
                    is_video=True,
                    title="Class-07 Noun",
                    progress_cb=lambda s, t: seen_progress.append((s, t)),
                )
            )

            self.assertTrue(ok)
            self.assertIsNone(err)
            self.assertEqual(url, "https://archive.org/download/class-07-noun-test/007%20-%20Class-07%20Noun.mp4")
            self.assertTrue(any(s == len(b"video-content-bytes") for s, _ in seen_progress))

    def test_byse_client_and_catbox_split_and_no_abyss_complete(self) -> None:
        from byse_client import ByseClient
        from archive_catbox_client import CatboxClient

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            vid = root / "008 - Class-08.mp4"
            vid.write_bytes(b"0123456789" * 10)
            p1 = root / "part1.mp4"
            p2 = root / "part2.mp4"
            p1.write_bytes(b"11111")
            p2.write_bytes(b"22222")

            # 1. Test ByseClient mocked upload
            class FakeResp:
                def __init__(self, status: int, text: str) -> None:
                    self.status = status
                    self._text = text

                async def text(self) -> str:
                    return self._text

                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    return None

            class FakeSession:
                def get(self, url: str, **kwargs):
                    if "/get/domain" in url:
                        return FakeResp(200, '{"status": 200, "embed_domain": "bysejikuar.com"}')
                    return FakeResp(200, '{"status": 200, "result": "https://up.byse.sx/upload/01"}')

                def post(self, url: str, **kwargs):
                    return FakeResp(200, '{"status": 200, "files": [{"file_code": "abc123xyz"}]}')

            byse = ByseClient(api_key="1751464wc3242wqwu6p8ze")
            ok_b, byse_url, byse_err = asyncio.run(byse.upload_file(vid, session=FakeSession()))
            self.assertTrue(ok_b)
            self.assertIsNone(byse_err)
            self.assertEqual(byse_url, "https://bysejikuar.com/e/abc123xyz")

            # 2. Test CatboxClient.upload_video_split
            cat = CatboxClient(userhash="dummy_hash")
            with patch("archive_catbox_client.split_video_for_catbox", return_value=[p1, p2]), \
                 patch.object(cat, "upload_file", side_effect=[(True, "https://files.catbox.moe/p1.mp4", None), (True, "https://files.catbox.moe/p2.mp4", None)]):
                ok_c, urls, c_err = asyncio.run(cat.upload_video_split(vid))
            self.assertTrue(ok_c)
            self.assertIsNone(c_err)
            self.assertEqual(urls, ["https://files.catbox.moe/p1.mp4", "https://files.catbox.moe/p2.mp4"])

            # 3. Test is_record_complete with abyss_enabled=False
            rec = {
                "archive_url": "https://archive.org/download/b/v.mp4",
                "filestore_url": "https://t.me/Filetosed_bot?start=x",
                "byse_url": byse_url,
                "catbox_url": " | ".join(urls),
            }
            self.assertTrue(
                is_record_complete(
                    rec,
                    "video",
                    abyss_enabled=False,
                    archive_enabled=True,
                    telegram_enabled=True,
                    byse_enabled=True,
                    catbox_video_enabled=True,
                )
            )

    def test_mixdrop_vidara_vidmoly_clients_mocked(self) -> None:
        from mixdrop_client import MixDropClient
        from vidara_client import VidaraClient
        from vidmoly_client import VidmolyClient

        with tempfile.TemporaryDirectory() as tmp:
            vid = Path(tmp) / "test_vid.mp4"
            vid.write_bytes(b"video-bytes")

            class FakeResp:
                def __init__(self, status: int, text: str) -> None:
                    self.status = status
                    self._text = text

                async def text(self) -> str:
                    return self._text

                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    return None

            class FakeSession:
                def get(self, url: str, **kwargs):
                    if "mixdrop.ag/folderlist" in url:
                        return FakeResp(200, '{"success": true, "result": {"folders": [{"id": "5", "title": "Quant"}]}}')
                    if "vidara.so/v1/upload/server" in url:
                        return FakeResp(200, '{"status": 200, "result": {"upload_server": "https://s1.vidara.so/api/upload"}}')
                    if "vidara.so/v1/folder/list" in url:
                        return FakeResp(200, '{"status": 200, "result": {"folders": [{"fld_id": 9, "name": "Quant"}]}}')
                    if "vidara.so/v1/video/move" in url:
                        return FakeResp(200, '{"status": 200}')
                    if "vidmoly.me/api/upload/server" in url:
                        return FakeResp(200, '{"status": 200, "result": "https://s1.vidmoly.me/upload"}')
                    if "vidmoly.me/api/folder/list" in url:
                        return FakeResp(200, '{"status": 200, "result": {"folders": [{"fld_id": 7, "name": "Quant"}]}}')
                    if "vidmoly.me/api/file/set_folder" in url:
                        return FakeResp(200, '{"status": 200}')
                    return FakeResp(404, "{}")

                def post(self, url: str, **kwargs):
                    if "ul.mixdrop.ag" in url:
                        return FakeResp(200, '{"success": true, "result": {"fileref": "md123", "embedurl": "https://mixdrop.ag/e/md123"}}')
                    if "vidara.so" in url:
                        return FakeResp(200, '{"url": "https://vidara.so/v/vd123", "filecode": "vd123"}')
                    if "vidmoly.me" in url:
                        return FakeResp(200, '{"status": 200, "files": [{"file_code": "vm123"}]}')
                    return FakeResp(400, "{}")

            sess = FakeSession()
            md = MixDropClient(email="a@b.com", api_key="k1")
            ok1, u1, e1 = asyncio.run(md.upload_file(vid, folder_name="Quant", session=sess))
            self.assertEqual((ok1, u1, e1), (True, "https://mixdrop.ag/e/md123", None))

            vd = VidaraClient(api_key="k2")
            ok2, u2, e2 = asyncio.run(vd.upload_file(vid, folder_name="Quant", session=sess))
            self.assertEqual((ok2, u2, e2), (True, "https://vidara.so/v/vd123", None))

            vm = VidmolyClient(api_key="k3")
            ok3, u3, e3 = asyncio.run(vm.upload_file(vid, folder_name="Quant", session=sess))
            self.assertEqual((ok3, u3, e3), (True, "https://vidmoly.me/embed-vm123.html", None))


if __name__ == "__main__":
    unittest.main(verbosity=2)
