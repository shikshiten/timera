"""GitHub Actions FloodWait-safe forwarder into 'Stutosed backup' (-1005905232045).

- Account: @Bookwormislie (via TG_BOOKWORM_SESSION env var or local tg_uploader.session)
- Creates clean forum topics automatically (reuses existing topics if already created)
- Forwards with drop_author=True (zero forwarding tag, zero download/re-upload)
- Gentle FloodWait-safe pacing + automatic FloodWaitError sleep/retry
- Resumable JSON state saved after every batch
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
from pathlib import Path

from dotenv import load_dotenv
from telethon import TelegramClient, errors
from telethon.sessions import StringSession
from telethon.tl.functions.messages import (
    CreateForumTopicRequest,
    ForwardMessagesRequest,
    GetForumTopicsRequest,
)
from telethon.utils import get_input_peer

load_dotenv(".env")

SANUMO_ID = -1002621281153
DST_ID = -1005905232045  # Stutosed backup (forum=True)
STATE_FILE = Path("stutosed_backup_master_state.json")

# 16 pending batches from Sanumo Base (range inclusive)
SANUMO_BATCHES = [
    ("PC BATCH 2.0 (Parmar Computer)", 1693, 1724),
    ("SSC MAINS MATHS BATCH", 651, 663),
    ("PARMAR TOPPER BATCH", 14754, 14781),
    ("Dhruv Rathee ChatGPT & AI", 49, 102),
    ("PARMAR CGL MAINS 2025 (+ Practice)", 3414, 3800),
    ("SUPER 100 CGL MAINS 2025", 1594, 1821),
    ("Reasoning Spl-60", 689, 780),
    ("English Spl-25 (Live+VOD)", 3627, 3749),
    ("893_2 Years GATE 2025 Recorded", 14993, 15171),
    ("Super 1500 GATE 2026 - Electrical", 5495, 5676),
    ("Maths Spl-53", 1366, 1591),
    ("The Maths Hero 2026 (Bank & Insurance)", 10377, 10816),
    ("Maths Spl. (Recorded) B-42", 815, 1365),
    ("STATIC GK 2026 (SSC + RAILWAY)", 11623, 12273),
    ("Selection Batch 1", 5682, 6914),
    ("ACHIEVERS BATCH 6.0 (3 in 1 Batch)", 1826, 3276),
]

# Separate channels / groups
CHANNEL_SOURCES = [
    (-1004241972448, "Vishal Soni - Engineering Maths GATE & ESE", False),
    (-1004363131062, "PARMAR GK BATCH 3.0", False),
    (-1003902509927, "RRB JE 2025 Foundation - Electronics", False),
    (-1003728203064, "EE GATE 2026 HINGLISH", False),
    (-1004382347588, "Govinsh Backup", True),  # forum: keep its 9 content topics separate
    (-1002341747283, "Free batches here", False),
]

SKIP_GOVINSH_TOPICS = {"General"}

NOISE_PATTERNS = [
    re.compile(r"^/"),
    re.compile(r"^\.?$"),
    re.compile(r"switched app", re.I),
    re.compile(r"^saved for\b", re.I),
    re.compile(r"structure ready\b", re.I),
    re.compile(r"uploading\s*[·\.]", re.I),
    re.compile(r"batch complete", re.I),
    re.compile(r"batch started:", re.I),
]


def is_noise(msg) -> bool:
    if msg.action is not None:
        return True
    if msg.media is not None:
        return False
    txt = (msg.message or "").strip()
    if not txt:
        return True
    return any(p.search(txt) for p in NOISE_PATTERNS)


def load_state(path: Path) -> dict:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"topics": {}, "sent": {}}


def save_state(path: Path, state: dict) -> None:
    path.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")


async def get_or_create_topic(c: TelegramClient, dst, existing: dict[str, int], state: dict, title: str) -> int:
    clean = title.strip()[:128]
    tid = state.get("topics", {}).get(clean) or existing.get(clean.lower())
    if tid:
        state.setdefault("topics", {})[clean] = tid
        return tid
    while True:
        try:
            upd = await c(CreateForumTopicRequest(peer=dst, title=clean))
            for u in getattr(upd, "updates", []) or []:
                mo = getattr(u, "message", None)
                if mo is not None and hasattr(mo, "id"):
                    tid = mo.id
                    break
            if tid:
                state.setdefault("topics", {})[clean] = tid
                existing[clean.lower()] = tid
                print(f"[CREATED TOPIC] '{clean}' -> topic_id={tid}")
                await asyncio.sleep(2.5)
                return tid
            raise RuntimeError(f"Could not extract topic_id for '{clean}'")
        except errors.FloodWaitError as e:
            print(f"FloodWait {e.seconds}s creating topic '{clean}' — sleeping...")
            await asyncio.sleep(e.seconds + 5)


async def forward_ids(
    c: TelegramClient,
    src_peer,
    dst_peer,
    topic_id: int,
    state_key: str,
    msg_ids: list[int],
    state: dict,
    state_path: Path,
    batch_size: int,
    batch_delay: float,
    cooldown_every: int,
    cooldown_secs: float,
    counter: dict,
) -> None:
    already = set(state.get("sent", {}).get(state_key, []))
    pending = [mid for mid in msg_ids if mid not in already]
    print(f"[JOB] '{state_key}' (topic_id={topic_id}) | total={len(msg_ids)} | pending={len(pending)}")
    if not pending:
        return

    for i in range(0, len(pending), batch_size):
        chunk = pending[i : i + batch_size]
        while True:
            try:
                await c(
                    ForwardMessagesRequest(
                        from_peer=src_peer,
                        id=chunk,
                        to_peer=dst_peer,
                        random_id=[int.from_bytes(os.urandom(8), "big", signed=True) for _ in chunk],
                        top_msg_id=topic_id,
                        drop_author=True,
                    )
                )
                already.update(chunk)
                state.setdefault("sent", {})[state_key] = sorted(already)
                save_state(state_path, state)
                counter["sent"] += len(chunk)
                counter["since_cd"] += len(chunk)
                print(f"  -> {len(already)}/{len(msg_ids)} in '{state_key}' (run_total={counter['sent']})")
                break
            except errors.FloodWaitError as e:
                print(f"FloodWait {e.seconds}s — sleeping {e.seconds + 5}s...")
                await asyncio.sleep(e.seconds + 5)
            except Exception as exc:
                print(f"  Batch error in '{state_key}': {exc} — retrying 1-by-1")
                for mid in chunk:
                    try:
                        await c(
                            ForwardMessagesRequest(
                                from_peer=src_peer,
                                id=[mid],
                                to_peer=dst_peer,
                                random_id=[int.from_bytes(os.urandom(8), "big", signed=True)],
                                top_msg_id=topic_id,
                                drop_author=True,
                            )
                        )
                        already.add(mid)
                        counter["sent"] += 1
                        counter["since_cd"] += 1
                    except errors.FloodWaitError as fe:
                        print(f"FloodWait {fe.seconds}s — sleeping {fe.seconds + 5}s...")
                        await asyncio.sleep(fe.seconds + 5)
                    except Exception as me:
                        print(f"    Skip #{mid}: {me}")
                    await asyncio.sleep(1.5)
                state.setdefault("sent", {})[state_key] = sorted(already)
                save_state(state_path, state)
                break

        if counter["since_cd"] >= cooldown_every:
            print(f"Cooldown pause ({int(cooldown_secs)}s) after {counter['sent']} msgs...")
            counter["since_cd"] = 0
            await asyncio.sleep(cooldown_secs)
        else:
            await asyncio.sleep(batch_delay)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Forward all pending batches into Stutosed backup topics.")
    p.add_argument("--mode", choices=["all", "sanumo", "channels"], default="all")
    p.add_argument("--batch-size", type=int, default=25)
    p.add_argument("--batch-delay", type=float, default=5.0)
    p.add_argument("--cooldown-every", type=int, default=250)
    p.add_argument("--cooldown-secs", type=float, default=35.0)
    p.add_argument("--state-file", default=str(STATE_FILE))
    return p.parse_args()


async def main() -> int:
    args = parse_args()
    api_id = int(os.getenv("TG_API_ID", "0").strip() or "0")
    api_hash = os.getenv("TG_API_HASH", "").strip()
    if not api_id or not api_hash:
        print("ERROR: TG_API_ID / TG_API_HASH missing.")
        return 1

    bookworm_str = os.getenv("TG_BOOKWORM_SESSION", "").strip()
    if bookworm_str:
        c = TelegramClient(StringSession(bookworm_str), api_id, api_hash, receive_updates=False)
    else:
        c = TelegramClient("tg_uploader", api_id, api_hash, receive_updates=False)

    await c.start()
    me = await c.get_me()
    print(f"Logged in as: {me.first_name} @{me.username} (id={me.id})")

    dst = await c.get_entity(DST_ID)
    dst_peer = get_input_peer(dst)
    existing_res = await c(GetForumTopicsRequest(peer=dst, offset_date=None, offset_id=0, offset_topic=0, limit=100))
    existing_topics = {t.title.strip().lower(): t.id for t in existing_res.topics}

    state_path = Path(args.state_file)
    state = load_state(state_path)
    counter = {"sent": 0, "since_cd": 0}

    if args.mode in ("all", "sanumo"):
        sb = await c.get_entity(SANUMO_ID)
        sb_peer = get_input_peer(sb)
        for title, min_id, max_id in SANUMO_BATCHES:
            ids = []
            async for m in c.iter_messages(sb, min_id=min_id - 1, max_id=max_id + 1, reverse=True):
                if not is_noise(m):
                    ids.append(m.id)
            if not ids:
                continue
            tid = await get_or_create_topic(c, dst, existing_topics, state, title)
            save_state(state_path, state)
            await forward_ids(
                c, sb_peer, dst_peer, tid, f"sanumo:{title}", ids, state, state_path,
                args.batch_size, args.batch_delay, args.cooldown_every, args.cooldown_secs, counter,
            )

    if args.mode in ("all", "channels"):
        for cid, label, is_forum in CHANNEL_SOURCES:
            try:
                src = await c.get_entity(cid)
                src_peer = get_input_peer(src)
            except Exception as exc:
                print(f"ERROR accessing {label} ({cid}): {exc} — skipping.")
                continue

            if is_forum:
                res = await c(GetForumTopicsRequest(peer=src, offset_date=None, offset_id=0, offset_topic=0, limit=100))
                for t in reversed(res.topics):
                    tname = t.title.strip()
                    if tname in SKIP_GOVINSH_TOPICS:
                        continue
                    ids = []
                    async for m in c.iter_messages(src, reply_to=t.id, reverse=True):
                        if not is_noise(m):
                            ids.append(m.id)
                    if not ids:
                        continue
                    dest_title = tname
                    tid = await get_or_create_topic(c, dst, existing_topics, state, dest_title)
                    save_state(state_path, state)
                    await forward_ids(
                        c, src_peer, dst_peer, tid, f"forum:{cid}:{tname}", ids, state, state_path,
                        args.batch_size, args.batch_delay, args.cooldown_every, args.cooldown_secs, counter,
                    )
            else:
                ids = []
                async for m in c.iter_messages(src, reverse=True):
                    if not is_noise(m):
                        ids.append(m.id)
                if not ids:
                    continue
                tid = await get_or_create_topic(c, dst, existing_topics, state, label)
                save_state(state_path, state)
                await forward_ids(
                    c, src_peer, dst_peer, tid, f"ch:{cid}", ids, state, state_path,
                    args.batch_size, args.batch_delay, args.cooldown_every, args.cooldown_secs, counter,
                )

    save_state(state_path, state)
    print(f"\nDONE! TotalForwardedThisRun={counter['sent']} | State={state_path}")
    await c.disconnect()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
