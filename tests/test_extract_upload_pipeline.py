"""Unit tests for extract_upload_pipeline helpers (no Telegram/network needed)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from extract_upload_pipeline import (
    ExtractUploadPipeline,
    PostTarget,
    SpecError,
    classify_message_media,
    compute_required_destinations,
    decrypt_state_bytes,
    empty_state,
    encrypt_state_bytes,
    file_is_complete,
    load_state_file,
    make_caption,
    merge_required_destinations,
    merge_states,
    parse_specs,
    save_state_file,
    target_is_complete,
    target_is_complete_for_enabled,
    write_upload_links_index,
)
from abyss_client import UploadResult
from pone_client import PoneClient, parse_pone_upload_response
from sanumo_base_client import build_media_attributes


class TestParseSpecs(unittest.TestCase):
    def test_public_and_private_links(self) -> None:
        targets = parse_specs(
            "https://t.me/SomeChannel/123\n"
            "t.me/c/1234567890/55?single\n"
            "https://t.me/s/SomeChannel/9\n"
            "https://t.me/SomeChannel/2/77\n"
        )
        self.assertEqual(
            targets,
            [
                PostTarget("SomeChannel", 123, "https://t.me/SomeChannel/123"),
                PostTarget(1234567890, 55, "t.me/c/1234567890/55?single"),
                PostTarget("SomeChannel", 9, "https://t.me/s/SomeChannel/9"),
                PostTarget("SomeChannel", 77, "https://t.me/SomeChannel/2/77"),
            ],
        )

    def test_private_range_and_id_lists(self) -> None:
        targets = parse_specs(
            "https://t.me/c/1234567890/100-102\n"
            "https://t.me/SomeChannel/10,12,15-16\n"
        )
        self.assertEqual(
            [(t.chat, t.msg_id) for t in targets],
            [
                (1234567890, 100), (1234567890, 101), (1234567890, 102),
                ("SomeChannel", 10), ("SomeChannel", 12), ("SomeChannel", 15), ("SomeChannel", 16),
            ],
        )

    def test_chat_range_forms(self) -> None:
        targets = parse_specs("@SomeChannel:5-6; SomeChannel:9; -1002621281153:20-21")
        self.assertEqual(
            [(t.chat, t.msg_id) for t in targets],
            [
                ("SomeChannel", 5), ("SomeChannel", 6),
                ("SomeChannel", 9),
                (-1002621281153, 20), (-1002621281153, 21),
            ],
        )

    def test_dedupe_comments_and_commas_between_links(self) -> None:
        targets = parse_specs(
            "# heading comment\n"
            "https://t.me/SomeChannel/1, https://t.me/SomeChannel/1, https://t.me/c/555/2"
        )
        self.assertEqual(
            [(t.chat, t.msg_id) for t in targets],
            [("SomeChannel", 1), (555, 2)],
        )

    def test_invalid_specs_raise(self) -> None:
        for bad in (
            "https://t.me/c/123/abc",
            "https://t.me/c/123/20-10",
            "https://t.me/+InviteHash",
            "hello-world",
            "@SomeChannel:abc",
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(SpecError):
                    parse_specs(bad)

    def test_range_limit(self) -> None:
        with self.assertRaises(SpecError):
            parse_specs("https://t.me/c/123/1-100", max_range=50)


class TestMediaAndDestinations(unittest.TestCase):
    def test_required_destinations(self) -> None:
        enabled = {"telegram": True, "byse": True, "vidara": True, "abyss": True, "archive": True, "pone": True}
        self.assertEqual(compute_required_destinations(True, enabled), ["telegram", "byse", "vidara", "abyss"])
        self.assertEqual(compute_required_destinations(False, enabled), ["telegram", "archive", "pone"])
        enabled["byse"] = False
        self.assertEqual(compute_required_destinations(True, enabled), ["telegram", "vidara", "abyss"])
        enabled["abyss"] = False
        self.assertEqual(compute_required_destinations(True, enabled), ["telegram", "vidara"])

    def test_pone_upload_result_mapping(self) -> None:
        import asyncio

        class FakePone:
            async def upload_file(self, path, *, content_type="", session=None):
                return True, "https://u.pone.rs/abc.pdf", None

        pipeline = object.__new__(ExtractUploadPipeline)
        pipeline.pone = FakePone()
        pipeline.http = None
        with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as tmp:
            tmp.write(b"%PDF-1.4 test")
            tmp_path = Path(tmp.name)
        try:
            res = asyncio.run(
                pipeline._upload_one(
                    "pone", tmp_path, {"is_video": False, "mime_type": "application/pdf"}, "cap"
                )
            )
        finally:
            tmp_path.unlink(missing_ok=True)
        self.assertTrue(res["ok"])
        self.assertEqual(res["url"], "https://u.pone.rs/abc.pdf")

    def test_pone_response_parser(self) -> None:
        ok, url, err = parse_pone_upload_response(
            200, json.dumps({"success": True, "files": [{"url": "https://u.pone.rs/abc.pdf"}]})
        )
        self.assertTrue(ok)
        self.assertEqual(url, "https://u.pone.rs/abc.pdf")
        self.assertIsNone(err)

        ok, url, err = parse_pone_upload_response(
            200, json.dumps({"success": False, "message": "nope"})
        )
        self.assertFalse(ok)
        self.assertIsNone(url)
        self.assertIn("nope", err or "")

        ok, url, err = parse_pone_upload_response(412, "blocked")
        self.assertFalse(ok)
        self.assertIn("412", err or "")

    def test_abyss_upload_result_mapping(self) -> None:
        import asyncio

        class FakeAbyss:
            async def upload_file_streaming(self, path: str):
                return UploadResult(success=True, slug="abc123", iframe_url="https://player.abyssplayer.com/abc123")

        pipeline = object.__new__(ExtractUploadPipeline)
        pipeline.abyss = FakeAbyss()
        res = asyncio.run(pipeline._upload_one("abyss", Path("x.mp4"), {"is_video": True}, "cap"))
        self.assertTrue(res["ok"])
        self.assertEqual(res["url"], "https://player.abyssplayer.com/abc123")
        self.assertEqual(res["slug"], "abc123")

    def test_classify_document_and_photo(self) -> None:
        fake_doc = SimpleNamespace(
            attributes=[SimpleNamespace()],
            mime_type="application/pdf",
            size=1234,
        )
        # Use real Telethon attribute classes via import
        from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

        fake_doc.attributes = [DocumentAttributeFilename("Lecture 1.pdf")]
        msg = SimpleNamespace(id=5, document=fake_doc, photo=None, file=None)
        info = classify_message_media(msg)
        assert info is not None
        self.assertEqual(info["filename"], "Lecture 1.pdf")
        self.assertFalse(info["is_video"])
        self.assertEqual(info["size"], 1234)

        vid_doc = SimpleNamespace(
            attributes=[DocumentAttributeFilename("v.mp4"), DocumentAttributeVideo(0, 10, 20)],
            mime_type="video/mp4",
            size=999,
        )
        info_v = classify_message_media(SimpleNamespace(id=6, document=vid_doc, photo=None, file=None))
        assert info_v is not None
        self.assertTrue(info_v["is_video"])
        self.assertEqual(info_v["video_width"], 10)
        self.assertEqual(info_v["video_height"], 20)

        attrs = build_media_attributes("v.mkv", is_video=True, duration=170, width=1280, height=720)
        v_attrs = [a for a in attrs if isinstance(a, DocumentAttributeVideo)]
        self.assertEqual(len(v_attrs), 1)
        self.assertTrue(v_attrs[0].supports_streaming)
        self.assertEqual((v_attrs[0].duration, v_attrs[0].w, v_attrs[0].h), (170.0, 1280, 720))
        non_video_attrs = build_media_attributes("d.pdf", is_video=False)
        self.assertFalse(any(isinstance(a, DocumentAttributeVideo) for a in non_video_attrs))

        photo_msg = SimpleNamespace(id=7, document=None, photo=object(), file=SimpleNamespace(size=55))
        info_p = classify_message_media(photo_msg)
        assert info_p is not None
        self.assertEqual(info_p["filename"], "photo_7.jpg")
        self.assertFalse(info_p["is_video"])
        self.assertIsNone(classify_message_media(SimpleNamespace(id=8, document=None, photo=None)))

    def test_caption_within_limit(self) -> None:
        cap = make_caption(
            batch_name="My Batch " * 30,
            chat_title="Channel " * 30,
            title="Title " * 100,
            filename="a" * 200 + ".mp4",
            size=123456789,
            is_video=True,
        )
        self.assertLess(len(cap), 760)


class TestStateHelpers(unittest.TestCase):
    def _done_file(self, mid: int = 1) -> dict:
        return {
            "msg_id": mid,
            "filename": "x.pdf",
            "size": 10,
            "is_video": False,
            "mime_type": "application/pdf",
            "required": ["telegram", "archive", "pone"],
            "uploads": {
                "telegram": {"ok": True, "url": "https://t.me/c/2621281153/1"},
                "archive": {"ok": True, "url": "https://archive.org/download/b/x.pdf"},
                "pone": {"ok": True, "url": "https://u.pone.rs/x.pdf"},
            },
            "updated_at": "2026-01-01T00:00:00+00:00",
        }

    def test_file_and_target_completion(self) -> None:
        f = self._done_file()
        self.assertTrue(file_is_complete(f))
        f2 = json.loads(json.dumps(f))
        del f2["uploads"]["pone"]
        self.assertFalse(file_is_complete(f2))
        f2["uploads"]["pone"] = {"ok": False, "skipped": True, "error": "too big"}
        self.assertTrue(file_is_complete(f2))

        rec = {"status": "done", "files": {"1": f}}
        self.assertTrue(target_is_complete(rec))
        self.assertTrue(target_is_complete({"status": "skipped_no_media", "files": {}}))

    def test_legacy_catbox_requirement_migrates_to_pone(self) -> None:
        self.assertEqual(
            merge_required_destinations(
                ["telegram", "archive", "catbox"], ["telegram", "archive", "pone"]
            ),
            ["telegram", "archive", "pone"],
        )
        legacy = self._done_file()
        legacy["required"] = ["telegram", "archive", "catbox"]
        legacy["uploads"].pop("pone")
        legacy["uploads"]["catbox"] = {"ok": True, "url": "https://files.catbox.moe/x.pdf"}
        migrated_required = merge_required_destinations(
            legacy["required"], ["telegram", "archive", "pone"]
        )
        self.assertEqual(migrated_required, ["telegram", "archive", "pone"])
        self.assertFalse(file_is_complete({**legacy, "required": migrated_required}))

    def test_required_expands_when_more_destinations_enabled(self) -> None:
        self.assertEqual(
            merge_required_destinations(["telegram"], ["telegram", "byse", "vidara", "abyss"]),
            ["telegram", "byse", "vidara", "abyss"],
        )
        self.assertEqual(
            merge_required_destinations(["telegram", "byse"], ["telegram", "vidara"], force=True),
            ["telegram", "vidara"],
        )
        rec = {
            "status": "done",
            "files": {
                "1": {
                    "msg_id": 1,
                    "filename": "v.mkv",
                    "is_video": True,
                    "required": ["telegram"],
                    "uploads": {"telegram": {"ok": True, "url": "https://t.me/c/2621281153/1"}},
                }
            },
        }
        only_tg = {"telegram": True, "byse": False, "vidara": False, "abyss": False, "archive": False, "pone": False}
        all_on = {"telegram": True, "byse": True, "vidara": True, "abyss": True, "archive": True, "pone": True}
        self.assertTrue(target_is_complete_for_enabled(rec, only_tg))
        self.assertFalse(target_is_complete_for_enabled(rec, all_on))

    def test_upload_links_index_contains_destination_urls_and_statuses(self) -> None:
        state = {
            "targets": {
                "source:53": {
                    "batch": "CS GATE Sample",
                    "source": "https://t.me/c/3777030310/53",
                    "status": "partial",
                    "files": {
                        "53": {
                            "filename": "DBMS Lecture 1.pdf",
                            "size": 1_600_000_000,
                            "uploads": {
                                "telegram": {"ok": True, "url": "https://t.me/c/2621281153/888"},
                                "byse": {"ok": True, "url": "https://byse.example/vid/123"},
                                "vidara": {"ok": True, "url": "https://vidara.example/v/456"},
                                "abyss": {"ok": True, "url": "https://abyss.example/watch/abc"},
                                "archive": {"ok": True, "url": "https://archive.org/download/b/file.pdf"},
                                "pone": {"ok": True, "url": "https://u.pone.rs/test.pdf"},
                            },
                        }
                    },
                }
            }
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "reports" / "upload_links.md"
            write_upload_links_index(state, path)
            content = path.read_text(encoding="utf-8")

        self.assertIn("[Post](https://t.me/c/3777030310/53)", content)
        self.assertIn("[Open](https://t.me/c/2621281153/888)", content)
        self.assertIn("[Open](https://byse.example/vid/123)", content)
        self.assertIn("[Open](https://vidara.example/v/456)", content)
        self.assertIn("[Open](https://abyss.example/watch/abc)", content)
        self.assertIn("[Open](https://archive.org/download/b/file.pdf)", content)
        self.assertIn("[Open](https://u.pone.rs/test.pdf)", content)
        self.assertIn("DBMS Lecture 1.pdf", content)

    def test_merge_preserves_success_when_other_side_missing(self) -> None:
        state_a = empty_state()
        state_a["targets"]["-100123:1"] = {
            "key": "-100123:1",
            "status": "partial",
            "updated_at": "2026-01-01T00:00:00+00:00",
            "files": {"1": self._done_file()},
        }
        state_a["message_index"]["-100123:1"] = "-100123:1"

        state_b = empty_state()
        partial_file = self._done_file()
        del partial_file["uploads"]["pone"]
        partial_file["updated_at"] = "2026-01-02T00:00:00+00:00"
        state_b["targets"]["-100123:1"] = {
            "key": "-100123:1",
            "status": "partial",
            "updated_at": "2026-01-02T00:00:00+00:00",
            "files": {"1": partial_file},
        }
        merged = merge_states(state_a, state_b)
        rec = merged["targets"]["-100123:1"]
        self.assertEqual(rec["status"], "done")
        self.assertEqual(rec["files"]["1"]["uploads"]["pone"]["url"], "https://u.pone.rs/x.pdf")

    def test_encrypt_decrypt_and_state_file(self) -> None:
        from cryptography.fernet import Fernet

        key = Fernet.generate_key().decode()
        raw = json.dumps({"hello": "world"}).encode()
        enc = encrypt_state_bytes(raw, key)
        self.assertEqual(decrypt_state_bytes(enc, key), raw)
        self.assertNotIn(b"world", enc)

        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "state" / "extract_state.enc.json"
            state = empty_state()
            state["targets"]["x"] = {"status": "done", "files": {}}
            save_state_file(path, state, key)
            loaded = load_state_file(path, key)
            self.assertEqual(loaded["targets"]["x"]["status"], "done")
            # plain file
            plain_path = Path(td) / "plain.json"
            save_state_file(plain_path, state, key, state_plain=True)
            loaded_plain = load_state_file(plain_path, "", state_plain=True)
            self.assertEqual(loaded_plain["targets"]["x"]["status"], "done")


if __name__ == "__main__":
    unittest.main()
