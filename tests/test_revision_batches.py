"""Unit tests for the five L1 revision batches pipeline, Notion sync and Stutosed client."""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from telethon.tl.functions.messages import (
    CreateForumTopicRequest,
    GetForumTopicsRequest,
    UpdatePinnedForumTopicRequest,
)
from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

import revision_batches_pipeline as rb
from abyss_client import AbyssQuota, UploadResult
from archive_catbox_client import build_archive_remote_key
from extract_upload_pipeline import ConfigError, StateManager, file_is_complete, merge_states
from notion_sync import (
    NotionSyncClient,
    NotionSyncError,
    format_link_lines,
    load_notion_config_from_env,
    parse_notion_database_id,
)
from stutosed_backup_client import StutosedBackupClient, generate_video_thumbnail


def make_media_message(
    msg_id: int,
    topic_id: int,
    filename: str,
    *,
    size: int = 10,
    is_video: bool = True,
    mime: str = "",
    caption: str = "",
    entities=None,
):
    attrs = [DocumentAttributeFilename(filename)]
    if is_video:
        attrs.append(
            DocumentAttributeVideo(
                duration=12.5,
                w=640,
                h=360,
                supports_streaming=True,
            )
        )
    if not mime:
        mime = "video/mp4" if is_video else "application/pdf"
    doc = SimpleNamespace(attributes=attrs, size=size, mime_type=mime)
    reply_to = SimpleNamespace(reply_to_msg_id=topic_id, reply_to_top_id=topic_id)
    return SimpleNamespace(
        id=msg_id,
        document=doc,
        photo=None,
        reply_to=reply_to,
        message=caption,
        entities=entities,
    )


class FakeSourceTelegram:
    """Telegram client fake that serves source history and downloads."""

    def __init__(self, messages, topics=None):
        self.messages = list(messages)
        self.topics = list(
            topics
            or [
                SimpleNamespace(id=1, title="General"),
                SimpleNamespace(id=7, title="Machine Design"),
                SimpleNamespace(id=8, title="Power Plant"),
            ]
        )
        self.downloads = []
        self.call_types = []

    async def get_entity(self, channel_id):
        return SimpleNamespace(id=channel_id, title="Source channel")

    async def __call__(self, request):
        self.call_types.append(type(request).__name__)
        if isinstance(request, GetForumTopicsRequest):
            return SimpleNamespace(topics=self.topics, count=len(self.topics))
        raise AssertionError(f"Unexpected request: {type(request).__name__}")

    async def iter_messages(self, entity, reverse=False, **kwargs):
        for msg in self.messages:
            yield msg

    async def download_media(self, msg, file=None, **kwargs):
        assert file is not None
        p = Path(file)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x" * int(getattr(msg.document, "size", 10) or 10))
        self.downloads.append(p.name)
        return str(file)


class FakeStutosedUploader:
    def __init__(self, fail_filenames=()):
        self.fail_filenames = set(fail_filenames)
        self.ensure_calls = []
        self.uploaded = []
        self.attempts = []
        self.upload_args = []

    async def ensure_topic(self, name, *, pin=True):
        self.ensure_calls.append((name, pin))
        return True, 777, True, None

    async def upload_file(self, path, *, caption, topic_id, is_video, **kwargs):
        fname = Path(path).name
        self.attempts.append((fname, is_video, topic_id))
        self.upload_args.append({"caption": caption, **kwargs})
        if fname in self.fail_filenames:
            return False, "", "simulated telegram failure"
        self.uploaded.append(fname)
        return True, f"https://t.me/c/5905232045/{len(self.uploaded)}", None


class FakeByse:
    def __init__(self, folder_ok=True):
        self.folder_ok = folder_ok
        self.created_folders = []
        self.uploads = []

    async def get_or_create_folder(self, session, folder_name):
        self.created_folders.append(folder_name)
        return "byse_fld" if self.folder_ok else None

    async def upload_file(self, path, *, folder_name="", session=None, **kwargs):
        self.uploads.append((folder_name, Path(path).name))
        return True, f"https://byse.sx/e/{len(self.uploads)}", None


class FakeVidara:
    def __init__(self):
        self.created_folders = []
        self.uploads = []

    async def get_or_create_folder(self, session, folder_name):
        self.created_folders.append(folder_name)
        return "vidara_fld"

    async def upload_file(self, path, *, folder_name="", session=None, **kwargs):
        self.uploads.append((folder_name, Path(path).name))
        return True, f"https://vidara.so/v/{len(self.uploads)}", None


class FakeAbyss:
    def __init__(self, remaining=1_000_000, max_size=10_000_000, move_ok=True):
        self.remaining = remaining
        self.max_size = max_size
        self.move_ok = move_ok
        self.created_folders = []
        self.uploads = []
        self.moves = []

    def get_about(self):
        return AbyssQuota(
            storage_limit=1_000_000,
            storage_usage=0,
            daily_upload_quota=100 * 1024**3,
            daily_upload_used=0,
            daily_upload_remaining=self.remaining,
            max_upload_size=self.max_size,
        )

    def get_or_create_folder(self, folder_name, parent_id=None):
        self.created_folders.append(folder_name)
        return "abyss_fld"

    async def upload_file_streaming(self, file_path, *, session=None, **kwargs):
        fname = Path(file_path).name
        size = Path(file_path).stat().st_size
        self.uploads.append(fname)
        if self.move_ok:
            self.remaining = max(0, self.remaining - size)
        return UploadResult(
            success=True,
            slug=f"slug{len(self.uploads)}",
            iframe_url=f"https://player.abyssplayer.com/slug{len(self.uploads)}",
        )

    def move_file_to_folder(self, slug, folder_id):
        self.moves.append((slug, folder_id))
        return self.move_ok


class FakeArchive:
    def __init__(self):
        self.uploads = []

    async def upload_file(self, path, remote_key, **kwargs):
        self.uploads.append(
            {
                "remote_key": remote_key,
                "filename": Path(path).name,
                "preserve_key": kwargs.get("preserve_key"),
                "is_video": kwargs.get("is_video"),
            }
        )
        return True, f"https://archive.org/download/bucket/{remote_key}", None


class FakePone:
    def __init__(self):
        self.uploads = []

    async def upload_file(self, path, *, content_type="", session=None, **kwargs):
        self.uploads.append((Path(path).name, content_type))
        return True, f"https://u.pone.rs/{len(self.uploads)}", None


class FakeNotionPipeline:
    hosts = ["archive", "pone", "catbox", "byse", "vidara", "abyss"]

    def __init__(self):
        self.calls = []

    async def sync_batch(self, batch_title, links_by_host):
        self.calls.append((batch_title, links_by_host))
        return {"ok": True, "page_id": "p1", "updated_hosts": ["archive", "pone"]}


class FakePlainTelegramForState:
    async def get_messages(self, entity, limit=15):
        return []

    async def send_file(self, entity, path, **kwargs):
        return SimpleNamespace(id=1)


def make_state_manager(tmpdir: Path, client=None):
    return StateManager(
        client or FakePlainTelegramForState(),
        tmpdir / "revision_state.enc.json",
        "",
        state_plain=True,
        sync_telegram=False,
    )


def make_pipeline(
    tmpdir: Path,
    tg_client: FakeSourceTelegram,
    state_mgr: StateManager,
    tg_backup,
    *,
    byse=None,
    vidara=None,
    abyss=None,
    archive=None,
    pone=None,
    notion=None,
    batches=None,
    topics_only=False,
    time_budget_minutes=5,
):
    enabled = {
        "telegram": True,
        "byse": byse is not None,
        "vidara": vidara is not None,
        "abyss": abyss is not None,
        "archive": archive is not None,
        "pone": pone is not None,
    }
    return rb.RevisionBatchesPipeline(
        tg_client,
        batches=list(batches or [rb.REVISION_BATCHES[0]]),
        state=state_mgr,
        enabled=enabled,
        tg_backup=tg_backup,
        byse=byse,
        vidara=vidara,
        abyss=abyss,
        archive=archive,
        pone=pone,
        http_session=object(),
        tmp_root=tmpdir,
        topics_only=topics_only,
        time_budget_minutes=time_budget_minutes,
        notion=notion,
    )


class TestBatchConfig(unittest.TestCase):
    def test_exact_combined_names_and_source_ids(self):
        self.assertEqual(
            {b.code: b.exact_name for b in rb.REVISION_BATCHES},
            {
                "CS": "CS (GATE 2027) L-1- [CS_GATE_2027] Revision_Course_Recorded",
                "ME": "ME L1 ME ESE & GATE 2026 Revision Course Mechanical Engineering",
                "CE": "CE L1 CE ESE & GATE 2026 Revision Course Civil Engineering",
                "EE": "EE L1 EE- ESE & GATE 2026 Revision Course",
                "ECE": "ECE L1_Electronics_Engineering_EC_ESE_+_GATE_2027_Revision_Course_Recorded",
            },
        )
        self.assertEqual(
            {b.code: b.source_channel_id for b in rb.REVISION_BATCHES},
            {
                "CS": -1003777030310,
                "ME": -1004466683349,
                "CE": -1004335838416,
                "EE": -1004452497470,
                "ECE": -1004465686254,
            },
        )
        for b in rb.REVISION_BATCHES:
            self.assertEqual(b.exact_name, f"{b.label} {b.source_title}")
            self.assertLessEqual(len(b.exact_name), 128)

    def test_select_batches(self):
        self.assertEqual([b.code for b in rb.select_batches("all")], ["CS", "ME", "CE", "EE", "ECE"])
        self.assertEqual([b.code for b in rb.select_batches("")], ["CS", "ME", "CE", "EE", "ECE"])
        self.assertEqual(
            [b.code for b in rb.select_batches("me, CS, me, ece")],
            ["ME", "CS", "ECE"],
        )
        self.assertEqual(
            [b.code for b in rb.select_batches("CS (GATE 2027)")],
            ["CS"],
        )
        with self.assertRaises(ConfigError):
            rb.select_batches("CS, UNKNOWN")

    def test_routing(self):
        all_on = {
            "telegram": True,
            "byse": True,
            "vidara": True,
            "abyss": True,
            "archive": True,
            "pone": True,
        }
        self.assertEqual(
            rb.compute_revision_required(True, all_on),
            ["telegram", "byse", "vidara", "abyss", "pone"],
        )
        self.assertEqual(
            rb.compute_revision_required(False, all_on),
            ["telegram", "archive", "pone"],
        )
        self.assertEqual(
            rb.compute_revision_required(True, {**all_on, "byse": False, "abyss": False}),
            ["telegram", "vidara", "pone"],
        )
        self.assertEqual(
            rb.compute_revision_required(False, {**all_on, "archive": False}),
            ["telegram", "pone"],
        )

    def test_prefixed_filename(self):
        self.assertEqual(
            rb.prefixed_filename("Machine Design", "Lecture 1.mp4"),
            "Machine Design - Lecture 1.mp4",
        )
        self.assertEqual(
            rb.prefixed_filename("Chapter: Intro?", "a/b\\c.pdf"),
            "Chapter_ Intro_ - c.pdf",
        )
        long_name = "X" * 250 + ".mp4"
        out = rb.prefixed_filename("Strength of Materials", long_name, max_len=120)
        self.assertTrue(out.startswith("Strength of Materials - "))
        self.assertTrue(out.endswith(".mp4"))
        self.assertLessEqual(len(out), 120)

    def test_build_revision_caption_preserves_source_caption_verbatim(self):
        source_caption = "  Original caption\nwith formatting  "
        self.assertEqual(
            rb.build_revision_caption(
                batch=rb.REVISION_BATCHES[0],
                topic_title="Machine Design",
                filename="Lecture 1.mp4",
                size=10,
                is_video=True,
                source_caption=source_caption,
            ),
            source_caption,
        )

    def test_upload_progress_logs_bar_percent_and_transfer_rate(self):
        progress_logger = mock.Mock()
        progress = rb.UploadProgress("[CS 1/2] download", log=progress_logger)
        progress(500, 1000)
        progress(1000, 1000)

        self.assertEqual(progress_logger.info.call_count, 2)
        fmt, *args = progress_logger.info.call_args.args
        line = fmt % tuple(args)
        self.assertIn("[####################]", line)
        self.assertIn("100.0%", line)
        self.assertIn("ETA 00:00", line)

    def test_revision_link_log_is_cumulative_and_source_ordered(self):
        tmpdir = Path(tempfile.mkdtemp())
        try:
            path = tmpdir / "reports" / "revision_upload_links.md"
            state = {
                "targets": {
                    "revision:cs": {
                        "files": {
                            "2": {
                                "seq": 2,
                                "filename": "Chapter - Lecture 2.mp4",
                                "uploads": {"telegram": {"ok": True, "url": "https://t.me/c/1/2"}},
                            },
                            "1": {
                                "seq": 1,
                                "filename": "Chapter - Lecture 1.mp4",
                                "uploads": {
                                    "telegram": {"ok": True, "url": "https://t.me/c/1/1"},
                                    "pone": {"skipped": True, "error": "over 1 GiB"},
                                },
                            },
                        }
                    }
                }
            }
            rb.write_revision_link_log(state, path)
            content = path.read_text(encoding="utf-8")
            self.assertLess(content.index("Lecture 1.mp4"), content.index("Lecture 2.mp4"))
            self.assertIn("[open](<https://t.me/c/1/1>)", content)
            self.assertIn("Skipped: over 1 GiB", content)
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_archive_remote_key_preserves_exact_name_when_requested(self):
        key = "CE L1 CE ESE & GATE 2026 Revision Course Civil Engineering/Environmental - @BIJZLI_[Handout - Lecture 1] [Hinglish] [Civil Engineering].pdf"
        self.assertEqual(build_archive_remote_key(key, preserve=True), key)
        legacy = build_archive_remote_key(key)
        self.assertNotIn(" ", legacy)
        self.assertNotIn("&", legacy)
        self.assertNotIn("+", legacy)
        self.assertEqual(
            build_archive_remote_key("../a/./b\\c.pdf", preserve=True),
            "a/b/c.pdf",
        )
        self.assertEqual(build_archive_remote_key("/a/b.pdf", preserve=True), "a/b.pdf")


class TestStutosedClient(unittest.TestCase):
    def _topic(self, tid, title, pinned=False):
        return SimpleNamespace(
            id=tid,
            title=title,
            date=datetime.now(timezone.utc),
            peer=None,
            icon_color=0,
            top_message=tid,
            pinned=pinned,
        )

    def test_create_exact_topic_and_pin(self):
        class FakeTG:
            def __init__(self):
                self.topics = [self._topic(1, "General", pinned=True)]
                self.requests = []

            async def get_entity(self, cid):
                return SimpleNamespace(id=cid, title="Stutosed backup")

            async def __call__(self, req):
                self.requests.append(req)
                if isinstance(req, GetForumTopicsRequest):
                    return SimpleNamespace(topics=list(self.topics), count=len(self.topics))
                if isinstance(req, CreateForumTopicRequest):
                    t = self._topic(900, req.title, pinned=False)
                    self.topics.append(t)
                    return SimpleNamespace(
                        updates=[SimpleNamespace(message=SimpleNamespace(id=900))]
                    )
                if isinstance(req, UpdatePinnedForumTopicRequest):
                    for t in self.topics:
                        if t.id == req.topic_id:
                            t.pinned = bool(req.pinned)
                    return SimpleNamespace()
                raise AssertionError(type(req))

            def _topic(self, tid, title, pinned=False):
                return SimpleNamespace(
                    id=tid,
                    title=title,
                    date=datetime.now(timezone.utc),
                    peer=None,
                    icon_color=0,
                    top_message=tid,
                    pinned=pinned,
                )

        fake = FakeTG()
        client = StutosedBackupClient(fake, backup_channel_id=-1005905232045)
        name = "ECE L1_Electronics_Engineering_EC_ESE_+_GATE_2027_Revision_Course_Recorded"
        ok, topic_id, pinned, err = asyncio.run(client.ensure_topic(name, pin=True))
        self.assertTrue(ok)
        self.assertEqual(topic_id, 900)
        self.assertTrue(pinned)
        self.assertIsNone(err)
        create_reqs = [r for r in fake.requests if isinstance(r, CreateForumTopicRequest)]
        self.assertEqual([r.title for r in create_reqs], [name])
        pin_reqs = [r for r in fake.requests if isinstance(r, UpdatePinnedForumTopicRequest)]
        self.assertEqual([(r.topic_id, r.pinned) for r in pin_reqs], [(900, True)])

    def test_reuses_existing_exact_topic_and_pins_if_needed(self):
        class FakeTG:
            def __init__(self):
                self.topics = [
                    SimpleNamespace(id=1, title="General", pinned=True),
                    SimpleNamespace(id=42, title="ME L1 ME ESE & GATE 2026 Revision Course Mechanical Engineering", pinned=False),
                ]
                self.requests = []

            async def get_entity(self, cid):
                return SimpleNamespace(id=cid, title="Stutosed backup")

            async def __call__(self, req):
                self.requests.append(req)
                if isinstance(req, GetForumTopicsRequest):
                    return SimpleNamespace(topics=list(self.topics), count=len(self.topics))
                if isinstance(req, UpdatePinnedForumTopicRequest):
                    for t in self.topics:
                        if t.id == req.topic_id:
                            t.pinned = bool(req.pinned)
                    return SimpleNamespace()
                raise AssertionError(type(req))

        fake = FakeTG()
        client = StutosedBackupClient(fake, backup_channel_id=-1005905232045)
        ok, topic_id, pinned, err = asyncio.run(
            client.ensure_topic("ME L1 ME ESE & GATE 2026 Revision Course Mechanical Engineering", pin=True)
        )
        self.assertTrue(ok)
        self.assertEqual(topic_id, 42)
        self.assertTrue(pinned)
        self.assertIsNone(err)
        self.assertFalse(any(isinstance(r, CreateForumTopicRequest) for r in fake.requests))
        self.assertTrue(any(isinstance(r, UpdatePinnedForumTopicRequest) for r in fake.requests))

    def test_list_failure_does_not_create_duplicate_topic(self):
        class FakeTG:
            def __init__(self):
                self.requests = []

            async def get_entity(self, cid):
                return SimpleNamespace(id=cid, title="Stutosed backup")

            async def __call__(self, req):
                self.requests.append(req)
                if isinstance(req, GetForumTopicsRequest):
                    raise RuntimeError("temporary list failure")
                raise AssertionError("must not create on list failure")

        fake = FakeTG()
        client = StutosedBackupClient(fake, backup_channel_id=-1005905232045)
        ok, topic_id, pinned, err = asyncio.run(client.ensure_topic("Some exact batch", pin=True))
        self.assertFalse(ok)
        self.assertIsNone(topic_id)
        self.assertFalse(pinned)
        self.assertIn("Topics list failed", err or "")

    def test_list_topics_paginates(self):
        class FakeTG:
            def __init__(self):
                self.pages = 0

            async def get_entity(self, cid):
                return SimpleNamespace(id=cid, title="Stutosed backup")

            async def __call__(self, req):
                self.pages += 1
                if self.pages == 1:
                    topics = [
                        SimpleNamespace(id=i + 1, title=f"T{i}")
                        for i in range(100)
                    ]
                    return SimpleNamespace(topics=topics, count=101)
                return SimpleNamespace(
                    topics=[SimpleNamespace(id=101, title="T100")], count=101
                )

        client = StutosedBackupClient(FakeTG(), backup_channel_id=-1005905232045)
        topics = asyncio.run(client.list_topics(refresh=True))
        self.assertEqual(len(topics), 101)
        self.assertEqual(topics[-1].id, 101)

    def test_upload_video_uses_topic_reply_and_thumbnail(self):
        import stutosed_backup_client as sbc

        captured = {}

        class FakeTG:
            async def get_entity(self, cid):
                return SimpleNamespace(id=cid, title="Stutosed backup")

            async def send_file(self, entity, file, **kwargs):
                captured.update(kwargs)
                captured["file"] = file
                captured["entity"] = entity
                return SimpleNamespace(id=555)

        tmpdir = Path(tempfile.mkdtemp())
        try:
            video = tmpdir / "Machine Design - Lecture 1.mp4"
            video.write_bytes(b"videobytes")
            thumb = tmpdir / ".thumb.jpg"
            thumb.write_bytes(b"jpegbytes")
            source_caption = "x" * 1100
            source_entities = [SimpleNamespace(offset=0, length=5)]
            with mock.patch.object(sbc, "HAS_FAST_UPLOAD", False), mock.patch.object(
                sbc, "generate_video_thumbnail", return_value=thumb
            ) as thumb_mock:
                client = StutosedBackupClient(
                    FakeTG(), backup_channel_id=-1005905232045
                )
                ok, url, err = asyncio.run(
                    client.upload_file(
                        video,
                        caption=source_caption,
                        caption_entities=source_entities,
                        topic_id=42,
                        is_video=True,
                        mime_type="video/mp4",
                        video_duration=10.0,
                        video_width=640,
                        video_height=360,
                    )
                )
            self.assertTrue(ok)
            self.assertIsNone(err)
            self.assertEqual(url, "https://t.me/c/5905232045/555")
            self.assertEqual(captured["reply_to"], 42)
            self.assertEqual(captured["force_document"], False)
            self.assertTrue(captured["supports_streaming"])
            self.assertEqual(captured["thumb"], str(thumb))
            self.assertEqual(captured["caption"], source_caption)
            self.assertIsNone(captured["parse_mode"])
            self.assertIs(captured["formatting_entities"], source_entities)
            attrs = captured["attributes"]
            fname_attrs = [a for a in attrs if isinstance(a, DocumentAttributeFilename)]
            self.assertEqual(fnames := [a.file_name for a in fname_attrs], [video.name])
            self.assertTrue(any(isinstance(a, DocumentAttributeVideo) for a in attrs))
            thumb_mock.assert_called_once()
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_fast_upload_failure_falls_back_to_native_upload(self):
        import stutosed_backup_client as sbc

        calls = []

        class FakeTG:
            async def get_entity(self, cid):
                return SimpleNamespace(id=cid, title="Stutosed backup")

            async def send_file(self, entity, file, **kwargs):
                calls.append({"file": file, **kwargs})
                return SimpleNamespace(id=777)

        async def broken_fast_upload(**kwargs):
            raise RuntimeError("accelerator incompatible")

        tmpdir = Path(tempfile.mkdtemp())
        try:
            video = tmpdir / "Machine Design - Lecture 2.mp4"
            video.write_bytes(b"videobytes")
            client = StutosedBackupClient(FakeTG(), backup_channel_id=-1005905232045)
            with mock.patch.object(sbc, "HAS_FAST_UPLOAD", True), mock.patch.object(
                sbc, "fast_upload_file", create=True, side_effect=broken_fast_upload
            ), mock.patch.object(sbc, "generate_video_thumbnail", return_value=None):
                ok, url, err = asyncio.run(
                    client.upload_file(
                        video,
                        caption="hello",
                        topic_id=42,
                        is_video=True,
                        mime_type="video/mp4",
                    )
                )
            self.assertTrue(ok)
            self.assertIsNone(err)
            self.assertEqual(url, "https://t.me/c/5905232045/777")
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0]["file"], str(video))
            self.assertEqual(calls[0]["reply_to"], 42)
            self.assertNotIn("thumb", calls[0])
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_generate_video_thumbnail_with_ffmpeg(self):
        if not shutil.which("ffmpeg"):
            self.skipTest("ffmpeg not installed")
        tmpdir = Path(tempfile.mkdtemp())
        try:
            video = tmpdir / "sample.mp4"
            subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-loglevel",
                    "error",
                    "-f",
                    "lavfi",
                    "-i",
                    "color=c=blue:s=64x64:d=1",
                    "-pix_fmt",
                    "yuv420p",
                    str(video),
                ],
                check=True,
                timeout=60,
            )
            thumb = generate_video_thumbnail(video, duration=1.0, output_dir=tmpdir)
            self.assertIsNotNone(thumb)
            self.assertTrue(Path(thumb).exists())
            self.assertGreater(Path(thumb).stat().st_size, 0)
            Path(thumb).unlink(missing_ok=True)
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)


class TestStateCustomization(unittest.TestCase):
    def test_merge_states_preserves_revision_metadata(self):
        a = {
            "version": 1,
            "updated_at": "2026-01-01T00:00:00+00:00",
            "targets": {
                "revision:cs": {
                    "batch": "CS batch",
                    "source_channel_id": -1003777030310,
                    "tg_topic_id": 77,
                    "tg_topic_pinned": True,
                    "updated_at": "2026-01-01T00:00:00+00:00",
                    "files": {
                        "10": {
                            "msg_id": 10,
                            "seq": 1,
                            "filename": "Topic - f.mp4",
                            "source_filename": "f.mp4",
                            "topic_id": 7,
                            "topic_title": "Topic",
                            "required": ["telegram", "byse"],
                            "updated_at": "2026-01-01T00:00:00+00:00",
                            "uploads": {},
                        }
                    },
                }
            },
            "message_index": {},
        }
        b = {
            "version": 1,
            "updated_at": "2026-01-02T00:00:00+00:00",
            "targets": {
                "revision:cs": {
                    "batch": "CS batch",
                    "source_channel_id": -1003777030310,
                    "tg_topic_id": 77,
                    "tg_topic_pinned": True,
                    "updated_at": "2026-01-02T00:00:00+00:00",
                    "files": {
                        "10": {
                            "msg_id": 10,
                            "seq": 1,
                            "filename": "Topic - f.mp4",
                            "source_filename": "f.mp4",
                            "topic_id": 7,
                            "topic_title": "Topic",
                            "required": ["telegram", "byse"],
                            "updated_at": "2026-01-02T00:00:00+00:00",
                            "uploads": {
                                "telegram": {"ok": True, "url": "https://t.me/c/1/2"},
                                "byse": {"ok": True, "url": "https://byse/e/1"},
                            },
                        }
                    },
                }
            },
            "message_index": {},
        }
        merged = merge_states(a, b)
        rec = merged["targets"]["revision:cs"]
        self.assertEqual(rec["tg_topic_id"], 77)
        self.assertEqual(rec["source_channel_id"], -1003777030310)
        fr = rec["files"]["10"]
        self.assertEqual(fr["topic_title"], "Topic")
        self.assertEqual(fr["topic_id"], 7)
        self.assertEqual(fr["seq"], 1)
        self.assertEqual(fr["source_filename"], "f.mp4")
        self.assertTrue(file_is_complete(fr))
        self.assertEqual(rec["status"], "done")

    def test_state_manager_custom_marker_and_filename(self):
        sent = {}

        class FakeClient:
            async def get_messages(self, entity, limit=15):
                return [
                    SimpleNamespace(
                        id=1,
                        message="KETTER_STATE_V1",
                        document=SimpleNamespace(
                            attributes=[DocumentAttributeFilename("ketter_state.json")]
                        ),
                    )
                ]

            async def send_file(self, entity, path, **kwargs):
                sent["path"] = Path(path)
                sent["kwargs"] = kwargs
                sent["payload"] = Path(path).read_bytes()
                return SimpleNamespace(id=99)

            async def delete_messages(self, entity, ids):
                return None

            async def download_media(self, msg, file=None):
                raise AssertionError("default marker must be ignored")

        tmpdir = Path(tempfile.mkdtemp())
        try:
            key = "test-key"
            mgr = StateManager(
                FakeClient(),
                tmpdir / "rev.enc.json",
                key,
                state_plain=True,
                sync_telegram=True,
                tg_marker=rb.REVISION_STATE_MARKER,
                tg_filename=rb.REVISION_STATE_FILENAME,
            )
            async def _run():
                await mgr.load()
                self.assertEqual(mgr.state.get("targets"), {})
                mgr.state["targets"]["revision:cs"] = {"batch": "x"}
                mgr.mark_dirty()
                await mgr.flush()

            asyncio.run(_run())
            self.assertEqual(sent["path"].name, "revision_state.json")
            self.assertEqual(sent["kwargs"]["caption"], rb.REVISION_STATE_MARKER)
            attrs = sent["kwargs"]["attributes"]
            self.assertEqual(attrs[0].file_name, "revision_state.json")
            loaded = json.loads(sent["payload"].decode("utf-8"))
            self.assertIn("revision:cs", loaded["targets"])
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)


class TestRevisionPipeline(unittest.TestCase):
    def setUp(self):
        self.tmpdir = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_telegram_order_stop_on_failure_and_resume(self):
        batch = rb.REVISION_BATCHES[0]
        source_entities = [SimpleNamespace(offset=2, length=8)]
        source_caption = "  Original caption\nwith formatting  "
        messages = [
            make_media_message(
                10,
                7,
                "Lecture A.mp4",
                size=10,
                caption=source_caption,
                entities=source_entities,
            ),
            make_media_message(20, 8, "Lecture B.mp4", size=10),
            make_media_message(30, 7, "Lecture C.mp4", size=10),
        ]
        src = FakeSourceTelegram(messages)
        tg = FakeStutosedUploader(
            fail_filenames={f"{batch.source_title.split('] ')[0]}"}  # placeholder, replaced below
        )
        fname_a = rb.prefixed_filename("General", "Lecture A.mp4")
        # Topic titles come from source topics (General / Machine Design / Power Plant).
        fname_a = rb.prefixed_filename("Machine Design", "Lecture A.mp4")
        fname_b = rb.prefixed_filename("Power Plant", "Lecture B.mp4")
        fname_c = rb.prefixed_filename("Machine Design", "Lecture C.mp4")
        tg.fail_filenames = {fname_b}

        state_mgr = make_state_manager(self.tmpdir)
        byse, vidara, abyss = FakeByse(), FakeVidara(), FakeAbyss()
        archive, pone = FakeArchive(), FakePone()
        notion = FakeNotionPipeline()
        pipe = make_pipeline(
            self.tmpdir,
            src,
            state_mgr,
            tg,
            byse=byse,
            vidara=vidara,
            abyss=abyss,
            archive=archive,
            pone=pone,
            notion=notion,
        )
        rc = asyncio.run(pipe.run())
        self.assertEqual(rc, 1)  # hard failure must fail the run
        self.assertEqual(tg.uploaded, [fname_a])
        self.assertEqual(tg.upload_args[0]["caption"], source_caption)
        self.assertIs(tg.upload_args[0]["caption_entities"], source_entities)
        self.assertEqual(tg.attempts[-1][0], fname_b)
        self.assertNotIn(fname_c, [a[0] for a in tg.attempts])
        # Later msg 30 must not have been uploaded anywhere.
        self.assertNotIn((batch.exact_name, fname_c), byse.uploads)
        self.assertEqual(len(byse.uploads), 2)
        self.assertEqual(len(vidara.uploads), 2)
        self.assertEqual(len(abyss.uploads), 2)
        self.assertEqual(len(pone.uploads), 2)
        self.assertEqual(tg.ensure_calls, [(batch.exact_name, True)])
        self.assertEqual(byse.created_folders, [batch.exact_name])
        self.assertEqual(vidara.created_folders, [batch.exact_name])
        self.assertEqual(abyss.created_folders, [batch.exact_name])

        rec = state_mgr.state["targets"]["revision:cs"]
        self.assertEqual(rec["status"], "partial")
        self.assertEqual(rec["tg_topic_id"], 777)
        self.assertEqual(rec["files"]["10"]["topic_title"], "Machine Design")
        self.assertEqual(rec["files"]["10"]["seq"], 1)
        self.assertEqual(rec["files"]["20"]["seq"], 2)
        self.assertTrue(file_is_complete(rec["files"]["10"]))
        self.assertFalse(file_is_complete(rec["files"]["20"]))
        self.assertFalse(rec["files"]["20"]["uploads"]["telegram"]["ok"])
        self.assertEqual(rec["files"]["30"]["uploads"], {})
        self.assertEqual(len(notion.calls), 1)
        self.assertEqual(len(notion.calls[0][1]["byse"]), 2)

        # Rerun from persisted state: msg 20 telegram retried, then msg 30 full;
        # successful msg 10 destinations and msg 20 hosts are NOT reuploaded.
        state2 = StateManager(
            FakePlainTelegramForState(),
            self.tmpdir / "revision_state.enc.json",
            "",
            state_plain=True,
            sync_telegram=False,
        )
        asyncio.run(state2.load())
        tg2 = FakeStutosedUploader()
        byse2, vidara2, abyss2 = FakeByse(), FakeVidara(), FakeAbyss()
        archive2, pone2 = FakeArchive(), FakePone()
        notion2 = FakeNotionPipeline()
        pipe2 = make_pipeline(
            self.tmpdir,
            src,
            state2,
            tg2,
            byse=byse2,
            vidara=vidara2,
            abyss=abyss2,
            archive=archive2,
            pone=pone2,
            notion=notion2,
        )
        rc2 = asyncio.run(pipe2.run())
        self.assertEqual(rc2, 0)
        self.assertEqual(tg2.uploaded, [fname_b, fname_c])
        self.assertEqual([n for _, n in byse2.uploads], [fname_c])
        self.assertEqual([n for _, n in vidara2.uploads], [fname_c])
        self.assertEqual(abyss2.uploads, [fname_c])
        self.assertEqual([n for n, _ in pone2.uploads], [fname_c])
        rec2 = state2.state["targets"]["revision:cs"]
        self.assertEqual(rec2["status"], "done")
        self.assertTrue(all(file_is_complete(fr) for fr in rec2["files"].values()))
        self.assertEqual(len(notion2.calls), 1)
        for host in ("byse", "vidara", "abyss", "pone"):
            self.assertEqual(len(notion2.calls[0][1][host]), 3)

    def test_pone_skips_large_video_and_abyss_quota_defers_then_resumes(self):
        batch = rb.REVISION_BATCHES[0]
        messages = [make_media_message(5, 7, "Big Lecture.mp4", size=10)]
        src = FakeSourceTelegram(messages)
        fname = rb.prefixed_filename("Machine Design", "Big Lecture.mp4")

        with mock.patch.object(rb, "PONE_SAFE_MAX_BYTES", 5):
            tg = FakeStutosedUploader()
            byse, vidara = FakeByse(), FakeVidara()
            abyss = FakeAbyss(remaining=3, max_size=10_000)
            pone = FakePone()
            notion = FakeNotionPipeline()
            state_mgr = make_state_manager(self.tmpdir)
            pipe = make_pipeline(
                self.tmpdir,
                src,
                state_mgr,
                tg,
                byse=byse,
                vidara=vidara,
                abyss=abyss,
                pone=pone,
                notion=notion,
            )
            # No archive client -> PDF destination disabled, video routing intact.
            rc = asyncio.run(pipe.run())
            self.assertEqual(rc, 0)  # quota deferral is soft, not a hard failure
            self.assertEqual(tg.uploaded, [fname])
            self.assertEqual(byse.uploads[0][1], fname)
            self.assertEqual(vidara.uploads[0][1], fname)
            self.assertEqual(pone.uploads, [])  # skipped BEFORE upload
            self.assertEqual(abyss.uploads, [])  # quota-deferred
            self.assertEqual(pipe.deferred_count, 1)
            rec = state_mgr.state["targets"]["revision:cs"]
            fr = rec["files"]["5"]
            self.assertTrue(fr["uploads"]["pone"]["skipped"])
            self.assertFalse(fr["uploads"]["pone"]["ok"])
            self.assertTrue(fr["uploads"]["abyss"]["deferred"])
            self.assertFalse(fr["uploads"]["abyss"]["ok"])
            self.assertFalse(file_is_complete(fr))
            self.assertEqual(rec["status"], "partial")
            self.assertEqual(notion.calls[0][1]["abyss"], [])
            self.assertEqual(notion.calls[0][1]["pone"], [])

        # Next day / next run: quota available -> only Abyss is retried.
        state2 = StateManager(
            FakePlainTelegramForState(),
            self.tmpdir / "revision_state.enc.json",
            "",
            state_plain=True,
            sync_telegram=False,
        )
        asyncio.run(state2.load())
        tg2 = FakeStutosedUploader()
        byse2, vidara2 = FakeByse(), FakeVidara()
        abyss2 = FakeAbyss(remaining=10_000, max_size=10_000)
        pone2 = FakePone()
        notion2 = FakeNotionPipeline()
        pipe2 = make_pipeline(
            self.tmpdir,
            src,
            state2,
            tg2,
            byse=byse2,
            vidara=vidara2,
            abyss=abyss2,
            pone=pone2,
            notion=notion2,
        )
        with mock.patch.object(rb, "PONE_SAFE_MAX_BYTES", 5):
            rc2 = asyncio.run(pipe2.run())
        self.assertEqual(rc2, 0)
        self.assertEqual(tg2.uploaded, [])
        self.assertEqual(byse2.uploads, [])
        self.assertEqual(vidara2.uploads, [])
        self.assertEqual(pone2.uploads, [])
        self.assertEqual(abyss2.uploads, [fname])
        self.assertEqual(abyss2.moves, [("slug1", "abyss_fld")])
        self.assertEqual(abyss2.created_folders, [batch.exact_name])
        rec2 = state2.state["targets"]["revision:cs"]
        self.assertEqual(rec2["status"], "done")
        self.assertTrue(file_is_complete(rec2["files"]["5"]))
        self.assertEqual(len(notion2.calls[0][1]["abyss"]), 1)

    def test_pdf_routes_archive_pone_and_archive_preserves_exact_key(self):
        messages = [
            make_media_message(
                9,
                1,
                "@BIJZLI_[Handout - Lecture 1] [Hinglish] [Civil Engineering].pdf",
                size=12,
                is_video=False,
            )
        ]
        src = FakeSourceTelegram(messages)
        tg = FakeStutosedUploader()
        archive, pone = FakeArchive(), FakePone()
        notion = FakeNotionPipeline()
        state_mgr = make_state_manager(self.tmpdir)
        pipe = make_pipeline(
            self.tmpdir,
            src,
            state_mgr,
            tg,
            archive=archive,
            pone=pone,
            notion=notion,
        )
        rc = asyncio.run(pipe.run())
        self.assertEqual(rc, 0)
        expected = (
            "General - @BIJZLI_[Handout - Lecture 1] [Hinglish] "
            "[Civil Engineering].pdf"
        )
        self.assertEqual(tg.uploaded, [expected])
        self.assertEqual(len(archive.uploads), 1)
        self.assertEqual(
            archive.uploads[0]["remote_key"],
            f"{rb.REVISION_BATCHES[0].exact_name}/{expected}",
        )
        self.assertTrue(archive.uploads[0]["preserve_key"])
        self.assertFalse(archive.uploads[0]["is_video"])
        self.assertEqual([n for n, _ in pone.uploads], [expected])
        rec = state_mgr.state["targets"]["revision:cs"]
        self.assertEqual(
            rec["files"]["9"]["required"], ["telegram", "archive", "pone"]
        )
        self.assertTrue(file_is_complete(rec["files"]["9"]))
        self.assertEqual(rec["status"], "done")
        links = notion.calls[0][1]
        self.assertEqual(len(links["archive"]), 1)
        self.assertEqual(len(links["pone"]), 1)
        self.assertEqual(len(links["catbox"]), 0)
        self.assertEqual(len(links["byse"]), 0)

    def test_video_folder_failure_does_not_fall_back_to_root(self):
        messages = [make_media_message(5, 7, "Lecture.mp4", size=10)]
        src = FakeSourceTelegram(messages)
        tg = FakeStutosedUploader()
        byse = FakeByse(folder_ok=False)
        vidara, abyss, pone = FakeVidara(), FakeAbyss(), FakePone()
        state_mgr = make_state_manager(self.tmpdir)
        pipe = make_pipeline(
            self.tmpdir,
            src,
            state_mgr,
            tg,
            byse=byse,
            vidara=vidara,
            abyss=abyss,
            pone=pone,
        )
        rc = asyncio.run(pipe.run())
        self.assertEqual(rc, 1)
        self.assertEqual(byse.uploads, [])  # never uploaded to root
        self.assertEqual(len(vidara.uploads), 1)
        self.assertEqual(len(abyss.uploads), 1)
        rec = state_mgr.state["targets"]["revision:cs"]
        fr = rec["files"]["5"]
        self.assertFalse(fr["uploads"]["byse"]["ok"])
        self.assertIn("Byse exact batch folder create/find failed", fr["uploads"]["byse"]["error"])
        self.assertFalse(file_is_complete(fr))
        self.assertEqual(rec["status"], "partial")

    def test_abyss_max_upload_size_is_hard_failure_not_quota_deferral(self):
        messages = [make_media_message(5, 7, "Lecture.mp4", size=10)]
        src = FakeSourceTelegram(messages)
        tg = FakeStutosedUploader()
        byse, vidara = FakeByse(), FakeVidara()
        abyss = FakeAbyss(remaining=10_000, max_size=5)
        pone = FakePone()
        state_mgr = make_state_manager(self.tmpdir)
        pipe = make_pipeline(
            self.tmpdir,
            src,
            state_mgr,
            tg,
            byse=byse,
            vidara=vidara,
            abyss=abyss,
            pone=pone,
        )
        rc = asyncio.run(pipe.run())
        self.assertEqual(rc, 1)
        self.assertEqual(abyss.uploads, [])
        self.assertEqual(pipe.deferred_count, 0)
        fr = state_mgr.state["targets"]["revision:cs"]["files"]["5"]
        self.assertFalse(fr["uploads"]["abyss"].get("deferred", False))
        self.assertIn("max upload size", fr["uploads"]["abyss"]["error"])

    def test_abyss_folder_move_failure_is_not_marked_complete(self):
        messages = [make_media_message(5, 7, "Lecture.mp4", size=10)]
        src = FakeSourceTelegram(messages)
        tg = FakeStutosedUploader()
        byse, vidara = FakeByse(), FakeVidara()
        abyss = FakeAbyss(remaining=10_000, max_size=10_000, move_ok=False)
        pone = FakePone()
        state_mgr = make_state_manager(self.tmpdir)
        pipe = make_pipeline(
            self.tmpdir,
            src,
            state_mgr,
            tg,
            byse=byse,
            vidara=vidara,
            abyss=abyss,
            pone=pone,
        )
        rc = asyncio.run(pipe.run())
        self.assertEqual(rc, 1)  # root-folder fallback is never silent/complete
        self.assertEqual(abyss.uploads, [rb.prefixed_filename("Machine Design", "Lecture.mp4")])
        fr = state_mgr.state["targets"]["revision:cs"]["files"]["5"]
        self.assertFalse(fr["uploads"]["abyss"]["ok"])
        self.assertFalse(fr["uploads"]["abyss"].get("deferred", False))
        self.assertFalse(fr["uploads"]["abyss"]["folder_moved"])
        self.assertIn("exact batch folder move failed", fr["uploads"]["abyss"]["error"])
        self.assertFalse(file_is_complete(fr))
        self.assertEqual(state_mgr.state["targets"]["revision:cs"]["status"], "partial")

    def test_topics_only_success_and_pin_failure_exit_codes(self):
        class FakeOnly:
            def __init__(self, result):
                self.result = result
                self.calls = []

            async def ensure_topic(self, name, *, pin=True):
                self.calls.append((name, pin))
                return self.result

        tmpdir = Path(tempfile.mkdtemp())
        try:
            batch = rb.REVISION_BATCHES[4]
            tg = FakeOnly((True, 555, True, None))
            pipe = rb.RevisionBatchesPipeline(
                object(),
                batches=rb.REVISION_BATCHES,
                state=None,
                enabled={"telegram": True},
                tg_backup=tg,
                byse=None,
                vidara=None,
                abyss=None,
                archive=None,
                pone=None,
                http_session=None,
                tmp_root=tmpdir,
                topics_only=True,
            )
            rc = asyncio.run(pipe.run())
            self.assertEqual(rc, 0)
            self.assertEqual(
                tg.calls,
                [(rb.STUTOSED_REVISION_TOPIC_NAME, True)] * len(rb.REVISION_BATCHES),
            )
            self.assertEqual(pipe.report_rows[0]["topic_id"], 555)
            self.assertTrue(pipe.report_rows[0]["pinned"])

            tg_fail = FakeOnly((True, 556, False, "pin rejected"))
            pipe_fail = rb.RevisionBatchesPipeline(
                object(),
                batches=[batch],
                state=None,
                enabled={"telegram": True},
                tg_backup=tg_fail,
                byse=None,
                vidara=None,
                abyss=None,
                archive=None,
                pone=None,
                http_session=None,
                tmp_root=tmpdir,
                topics_only=True,
            )
            self.assertEqual(asyncio.run(pipe_fail.run()), 1)
            self.assertEqual(pipe_fail.report_rows[0]["status"], "topic_pinned_failed")
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)


class FakeNotionClient(NotionSyncClient):
    """NotionSyncClient with an in-memory API instead of aiohttp."""

    def __init__(self, properties, pages=None, *, hosts=None, property_map=None):
        super().__init__(
            token="secret_test",
            database_id="a" * 32,
            hosts=hosts or ["archive", "pone", "catbox"],
            property_map=property_map,
            create_missing_properties=True,
        )
        self.properties = dict(properties)
        self.pages = list(pages or [])
        self.calls = []
        self.patches = []
        self.created_pages = []
        self._next_id = 0

    async def _request(self, method, path, payload=None):
        self.calls.append((method, path, payload))
        if method == "GET" and path.startswith("/databases/"):
            return {"properties": dict(self.properties)}
        if method == "POST" and path.endswith("/query"):
            return {"results": list(self.pages)}
        if method == "PATCH" and path.startswith("/databases/"):
            for name, cfg in (payload or {}).get("properties", {}).items():
                if "rich_text" in cfg:
                    ptype = "rich_text"
                elif "url" in cfg:
                    ptype = "url"
                else:
                    ptype = next(iter(cfg), "")
                self.properties[name] = {"type": ptype, **cfg}
            return {"properties": dict(self.properties)}
        if method == "POST" and path == "/pages":
            self._next_id += 1
            parent = (payload or {}).get("parent") or {}
            props = (payload or {}).get("properties") or {}
            if "database_id" in parent:
                page = {
                    "id": f"page{self._next_id}",
                    "url": f"https://notion.so/page{self._next_id}",
                    "properties": props,
                }
                self.pages.append(page)
                self.created_pages.append(payload)
                return page
            child = {
                "id": f"child{self._next_id}",
                "url": f"https://notion.so/child{self._next_id}",
                "properties": props,
            }
            self.created_pages.append(payload)
            self.children = getattr(self, "children", {})
            self.children[child["id"]] = []
            return child
        if method == "PATCH" and path.startswith("/pages/"):
            self.patches.append((path.rsplit("/", 1)[-1], payload))
            return {"id": path.rsplit("/", 1)[-1]}
        if method == "GET" and "/children" in path:
            block_id = path.split("/blocks/")[1].split("/children")[0]
            children = getattr(self, "children", {}).get(block_id, [])
            if block_id.startswith("page"):
                children = [b for b in getattr(self, "page_children", {}).get(block_id, [])]
            return {"results": children, "has_more": False}
        if method == "PATCH" and "/children" in path:
            block_id = path.split("/blocks/")[1].split("/children")[0]
            children = getattr(self, "children", {})
            children.setdefault(block_id, []).extend((payload or {}).get("children", []))
            return {"results": []}
        if method == "GET" and path.startswith("/pages/"):
            pid = path.rsplit("/", 1)[-1]
            return {
                "id": pid,
                "url": f"https://notion.so/{pid}",
                "properties": {},
            }
        raise AssertionError((method, path, payload))


class TestNotionSync(unittest.TestCase):
    def test_parse_database_id(self):
        raw = "0123456789abcdef0123456789abcdef"
        dashed = "01234567-89ab-cdef-0123-456789abcdef"
        self.assertEqual(parse_notion_database_id(raw), raw)
        self.assertEqual(parse_notion_database_id(dashed), raw)
        self.assertEqual(
            parse_notion_database_id(
                "https://www.notion.so/workspace/Batch-Tracker-0123456789abcdef0123456789abcdef?v=11112222333344445555666677778888"
            ),
            raw,
        )
        with self.assertRaises(ValueError):
            parse_notion_database_id("not-a-database")

    def test_config_from_env(self):
        with mock.patch.dict(
            "os.environ",
            {
                "NOTION_TOKEN": "tok",
                "NOTION_DATABASE_URL": "https://notion.so/x/" + "b" * 32,
                "NOTION_SYNC_HOSTS": "archive,pone,catbox",
                "NOTION_PROPERTY_MAP": '{"archive":"Archive URL","pone":"Pone Link"}',
            },
            clear=True,
        ):
            cfg = load_notion_config_from_env()
            self.assertEqual(cfg["token"], "tok")
            self.assertEqual(cfg["database_id"], "b" * 32)
            self.assertEqual(cfg["hosts"], ["archive", "pone", "catbox"])
            self.assertEqual(
                cfg["property_map"], {"archive": "Archive URL", "pone": "Pone Link"}
            )
        with mock.patch.dict("os.environ", {}, clear=True):
            self.assertIsNone(load_notion_config_from_env())

    def test_sync_existing_row_maps_aliases_and_updates_rich_text(self):
        props = {
            "Batch Name": {"type": "title"},
            "Archive Links": {"type": "rich_text"},
            "Pone": {"type": "rich_text"},
            "Catbox": {"type": "url"},
        }
        fake = FakeNotionClient(
            props,
            pages=[{"id": "page-existing", "url": "https://notion.so/p", "archived": False}],
        )
        links = {
            "archive": [
                {"seq": 2, "filename": "Topic - b.pdf", "url": "https://archive.org/b"},
                {"seq": 1, "filename": "Topic - a.pdf", "url": "https://archive.org/a"},
            ],
            "pone": [
                {"seq": 1, "filename": "Topic - a.pdf", "url": "https://u.pone.rs/a"},
            ],
            "catbox": [],
        }
        res = asyncio.run(fake.sync_batch("CS batch", links))
        self.assertTrue(res["ok"])
        self.assertEqual(res["page_id"], "page-existing")
        self.assertEqual(res["updated_hosts"], ["archive", "pone", "catbox"])
        self.assertEqual(res["skipped_hosts"], [])
        self.assertEqual(fake.created_pages, [])  # existing row reused
        self.assertEqual(len(fake.patches), 1)
        page_id, payload = fake.patches[0]
        self.assertEqual(page_id, "page-existing")
        up = payload["properties"]
        self.assertIn("Archive Links", up)
        self.assertIn("Pone", up)
        self.assertEqual(up["Catbox"], {"url": None})  # stale Catbox link cleared
        arch_chunks = up["Archive Links"]["rich_text"]
        arch_text = "".join(c["text"]["content"] for c in arch_chunks)
        self.assertIn("1. Topic - a.pdf - https://archive.org/a", arch_text)
        self.assertIn("2. Topic - b.pdf - https://archive.org/b", arch_text)
        # sorted by seq: a before b
        self.assertLess(
            "".join(c["text"]["content"] for c in arch_chunks).index("archive.org/a"),
            "".join(c["text"]["content"] for c in arch_chunks).index("archive.org/b"),
        )

    def test_sync_creates_row_and_missing_rich_text_columns(self):
        props = {"Name": {"type": "title"}}
        fake = FakeNotionClient(props)
        res = asyncio.run(
            fake.sync_batch(
                "ECE batch",
                {
                    "archive": [
                        {"seq": 1, "filename": "ECE - x.pdf", "url": "https://archive.org/x"}
                    ],
                    "pone": [
                        {"seq": 1, "filename": "ECE - x.pdf", "url": "https://u.pone.rs/x"}
                    ],
                    "catbox": [],
                },
            )
        )
        self.assertTrue(res["ok"])
        self.assertEqual(len(fake.created_pages), 1)
        created = fake.created_pages[0]
        self.assertIn("database_id", created["parent"])
        title_prop = [v for k, v in created["properties"].items()][0]["title"][0]["text"]["content"]
        self.assertEqual(title_prop, "ECE batch")
        # Missing Archive/Pone columns were created as rich_text. Catbox is
        # retired for these batches and has no links, so no empty Catbox
        # column is created in the schema.
        self.assertEqual(fake.properties["Archive"]["type"], "rich_text")
        self.assertEqual(fake.properties["Pone"]["type"], "rich_text")
        self.assertNotIn("Catbox", fake.properties)
        self.assertEqual(len(fake.patches), 1)
        up = fake.patches[0][1]["properties"]
        self.assertIn("Archive", up)
        self.assertIn("Pone", up)
        self.assertNotIn("Catbox", up)

    def test_url_property_with_multiple_links_uses_child_page(self):
        props = {
            "Name": {"type": "title"},
            "Archive": {"type": "url"},
            "Pone": {"type": "rich_text"},
            "Catbox": {"type": "rich_text"},
        }
        fake = FakeNotionClient(
            props,
            pages=[{"id": "page1", "url": "https://notion.so/p", "properties": {}}],
        )
        links = {
            "archive": [
                {"seq": 1, "filename": "a.pdf", "url": "https://archive.org/a"},
                {"seq": 2, "filename": "b.pdf", "url": "https://archive.org/b"},
            ]
        }
        res = asyncio.run(fake.sync_batch("ME batch", links))
        self.assertTrue(res["ok"])
        self.assertEqual(len(res["child_page_urls"]), 1)
        self.assertTrue(res["child_page_urls"][0].startswith("https://notion.so/"))
        up = fake.patches[0][1]["properties"]
        self.assertEqual(up["Archive"]["url"], res["child_page_urls"][0])

    def test_empty_links_creates_row_only(self):
        props = {
            "Name": {"type": "title"},
            "Archive": {"type": "rich_text"},
            "Pone": {"type": "rich_text"},
            "Catbox": {"type": "rich_text"},
        }
        fake = FakeNotionClient(props)
        res = asyncio.run(fake.sync_batch("CS batch", {"archive": [], "pone": [], "catbox": []}))
        self.assertTrue(res["ok"])
        self.assertEqual(len(fake.created_pages), 1)
        self.assertEqual(
            fake.patches[0][1]["properties"], {"Catbox": {"rich_text": []}}
        )
        self.assertEqual(res["skipped_hosts"], ["archive", "pone"])

    def test_format_link_lines(self):
        lines = format_link_lines(
            [
                {"seq": 2, "filename": "b.pdf", "url": "https://u/b"},
                {"seq": 1, "filename": "a.pdf", "url": "https://u/a"},
            ]
        )
        self.assertEqual(
            lines, ["1. a.pdf - https://u/a", "2. b.pdf - https://u/b"]
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
