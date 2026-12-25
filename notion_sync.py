"""Minimal Notion API sync for the L1 revision batches.

One Notion database row is maintained per batch (matched by the database's
title property).  For each configured link column (Archive, Pone, Catbox by
default) the row is updated with all successful upload links of that batch.

Notion schema may evolve, so properties are discovered by common aliases;
missing columns can optionally be created as ``rich_text`` properties.  If a
column is a single-URL property and a batch has multiple links, a child page
holding the full list is created and its URL is stored in the URL column.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from typing import Any, Optional

import aiohttp

NOTION_API_BASE = "https://api.notion.com/v1"
NOTION_VERSION = "2022-06-28"

CANONICAL_HOST_NAMES: dict[str, str] = {
    "archive": "Archive",
    "pone": "Pone",
    "catbox": "Catbox",
    "byse": "Byse",
    "vidara": "Vidara",
    "abyss": "Abyss",
}

DEFAULT_SYNC_HOSTS = ("archive", "pone", "catbox")

_HOST_KEYWORDS: dict[str, set[str]] = {
    "archive": {
        "archive", "archiveorg", "archiveorglink", "archiveorglinks",
        "archivelink", "archivelinks", "archiveurl", "archiveurls",
        "archivefile", "archivefiles", "archivepdf", "archivepdfs",
    },
    "pone": {
        "pone", "poners", "ponelink", "ponelinks", "poneurl",
        "poneurls", "ponefile", "ponefiles",
    },
    "catbox": {
        "catbox", "catboxmoe", "catboxlink", "catboxlinks",
        "catboxurl", "catboxurls", "catboxfile", "catboxfiles",
    },
    "byse": {
        "byse", "bysesx", "byselink", "byselinks", "byseurl",
        "byseurls", "bysefile", "bysefiles",
    },
    "vidara": {
        "vidara", "vidaraso", "vidaralink", "vidaralinks", "vidarurl",
        "vidarurls", "vidaraurl", "vidaraurls", "vidarafile", "vidarafiles",
    },
    "abyss": {
        "abyss", "abyssto", "abysslink", "abyssl", "abysslinks",
        "abyssurl", "abyssurls", "abyssfile", "abyssfiles",
    },
}


def _norm_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (value or "").lower())


def parse_notion_database_id(value: str) -> str:
    """Extract a Notion database ID from a raw ID/UUID or database URL."""
    raw = (value or "").strip()
    if not raw:
        raise ValueError("Notion database ID/URL empty hai")
    # Remove query/hash so a view id (?v=...) is never mistaken for the DB id.
    base = raw.split("?", 1)[0].split("#", 1)[0]
    if re.fullmatch(r"[0-9a-fA-F]{32}", base):
        return base
    if re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", base):
        return base.replace("-", "")
    matches = re.findall(r"[0-9a-fA-F]{32}", base.replace("-", ""))
    if matches:
        return matches[-1]
    raise ValueError(f"Not valid Notion database id/url: {raw[:120]}")


def load_notion_config_from_env() -> Optional[dict[str, Any]]:
    """Return Notion config or None when token/database is not configured."""
    token = (os.getenv("NOTION_TOKEN") or "").strip()
    db_raw = (
        os.getenv("NOTION_DATABASE_ID")
        or os.getenv("NOTION_DATABASE_URL")
        or ""
    ).strip()
    if not token and not db_raw:
        return None
    if not token or not db_raw:
        raise ValueError("NOTION_TOKEN aur NOTION_DATABASE_ID/NOTION_DATABASE_URL dono chahiye")
    db_id = parse_notion_database_id(db_raw)

    raw_hosts = (os.getenv("NOTION_SYNC_HOSTS") or "").strip()
    if not raw_hosts:
        hosts = list(DEFAULT_SYNC_HOSTS)
    elif raw_hosts.lower() == "all":
        hosts = list(CANONICAL_HOST_NAMES)
    else:
        hosts = []
        for tok in re.split(r"[,\s]+", raw_hosts.lower()):
            if not tok:
                continue
            if tok in CANONICAL_HOST_NAMES and tok not in hosts:
                hosts.append(tok)
            elif tok == "catbox":
                if tok not in hosts:
                    hosts.append(tok)
            else:
                raise ValueError(f"Unknown NOTION_SYNC_HOSTS entry: {tok!r}")

    prop_map: dict[str, str] = {}
    raw_map = (os.getenv("NOTION_PROPERTY_MAP") or "").strip()
    if raw_map:
        try:
            payload = json.loads(raw_map)
        except ValueError as exc:
            raise ValueError(f"NOTION_PROPERTY_MAP valid JSON nahi hai: {exc}") from exc
        if isinstance(payload, dict):
            for host, prop in payload.items():
                hk = str(host).strip().lower()
                if hk in CANONICAL_HOST_NAMES and str(prop).strip():
                    prop_map[hk] = str(prop).strip()

    auto_create = (os.getenv("NOTION_CREATE_MISSING_PROPERTIES") or "true").strip().lower() not in {"0", "false", "no", "off"}
    return {
        "token": token,
        "database_id": db_id,
        "hosts": hosts,
        "property_map": prop_map,
        "create_missing_properties": auto_create,
    }


def chunk_text_lines(lines: list[str], max_chars: int = 1900) -> list[str]:
    """Group text lines into <=max_chars chunks for Notion rich_text objects."""
    chunks: list[str] = []
    cur = ""
    for raw_line in lines:
        line = str(raw_line or "").replace("\r", "").strip()
        if not line:
            continue
        if len(line) > max_chars:
            # Split a single overlong line rather than exceeding Notion's object limit.
            if cur:
                chunks.append(cur)
                cur = ""
            for i in range(0, len(line), max_chars):
                chunks.append(line[i : i + max_chars])
            continue
        candidate = f"{cur}\n{line}" if cur else line
        if len(candidate) > max_chars:
            chunks.append(cur)
            cur = line
        else:
            cur = candidate
    if cur:
        chunks.append(cur)
    return chunks


def make_rich_text_value(lines: list[str]) -> list[dict[str, Any]]:
    return [
        {"type": "text", "text": {"content": chunk}}
        for chunk in chunk_text_lines(lines)
    ]


def format_link_lines(links: list[dict[str, Any]]) -> list[str]:
    """Format state links deterministically for Notion."""
    ordered = sorted(links, key=lambda l: (int(l.get("seq") or 0), str(l.get("filename") or ""), int(l.get("msg_id") or 0)))
    lines: list[str] = []
    for item in ordered:
        url = str(item.get("url") or "").strip()
        if not url:
            continue
        seq = item.get("seq")
        fname = str(item.get("filename") or "").strip()
        prefix = f"{int(seq)}. " if seq is not None else ""
        lines.append(f"{prefix}{fname} - {url}" if fname else f"{prefix}{url}")
    return lines


def _block_plain_text(block: Any) -> str:
    found: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for k, v in node.items():
                if k in ("plain_text", "content") and isinstance(v, str):
                    found.append(v)
                else:
                    walk(v)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(block)
    return "\n".join(found)


def _paragraph_block(text: str) -> dict[str, Any]:
    clean = str(text or "")[:2000]
    return {
        "object": "block",
        "type": "paragraph",
        "paragraph": {
            "rich_text": [{"type": "text", "text": {"content": clean}}]
        },
    }


class NotionSyncError(Exception):
    pass


class NotionSyncClient:
    def __init__(
        self,
        token: str,
        database_id: str,
        *,
        hosts: Optional[list[str]] = None,
        property_map: Optional[dict[str, str]] = None,
        create_missing_properties: bool = True,
        session: Optional[aiohttp.ClientSession] = None,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.token = token.strip()
        self.database_id = parse_notion_database_id(database_id)
        self.hosts = list(hosts or DEFAULT_SYNC_HOSTS)
        self.property_map = dict(property_map or {})
        self.create_missing_properties = bool(create_missing_properties)
        self.session = session
        self.logger = logger or logging.getLogger("notion_sync")
        self._own_session = False
        self._schema: Optional[dict[str, Any]] = None
        self._title_property: Optional[str] = None
        self._resolved_props: dict[str, str] = {}

    @classmethod
    def from_env(
        cls,
        *,
        session: Optional[aiohttp.ClientSession] = None,
        logger: Optional[logging.Logger] = None,
    ) -> Optional["NotionSyncClient"]:
        cfg = load_notion_config_from_env()
        if cfg is None:
            return None
        return cls(**cfg, session=session, logger=logger)

    async def __aenter__(self) -> "NotionSyncClient":
        if self.session is None:
            self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60))
            self._own_session = True
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._own_session and self.session is not None:
            await self.session.close()
            self._own_session = False

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Notion-Version": NOTION_VERSION,
            "Content-Type": "application/json",
        }

    async def _request(self, method: str, path: str, payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        if self.session is None:
            self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60))
            self._own_session = True
        url = f"{NOTION_API_BASE}{path}"
        last_err = "Unknown Notion API error"
        for attempt in range(1, 5):
            try:
                async with self.session.request(
                    method, url, headers=self._headers(), json=payload
                ) as resp:
                    txt = await resp.text()
                    if resp.status == 429:
                        retry_after = 2.0
                        try:
                            retry_after = float(resp.headers.get("Retry-After", "2") or 2)
                        except ValueError:
                            pass
                        last_err = f"Notion HTTP 429 rate limited"
                        if attempt < 4:
                            await asyncio.sleep(min(max(retry_after, 1.0), 30.0) * attempt)
                            continue
                    if resp.status >= 500:
                        last_err = f"Notion HTTP {resp.status}: {txt[:200]}"
                        if attempt < 4:
                            await asyncio.sleep(2.0 * attempt)
                            continue
                    if resp.status >= 400:
                        raise NotionSyncError(f"Notion {method} {path} HTTP {resp.status}: {txt[:300]}")
                    if not txt.strip():
                        return {}
                    return json.loads(txt)
            except NotionSyncError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                last_err = str(exc) or exc.__class__.__name__
                if attempt < 4:
                    await asyncio.sleep(2.0 * attempt)
                    continue
        raise NotionSyncError(last_err)

    async def ensure_database_schema(self) -> dict[str, Any]:
        if self._schema is not None:
            return self._schema
        db = await self._request("GET", f"/databases/{self.database_id}")
        props = db.get("properties") or {}
        title_prop = None
        for name, cfg in props.items():
            if isinstance(cfg, dict) and cfg.get("type") == "title":
                title_prop = name
                break
        if not title_prop:
            raise NotionSyncError("Notion database me title property nahi mili")
        self._title_property = title_prop
        self._schema = db
        return db

    def _find_property(self, host: str) -> Optional[str]:
        if self._schema is None:
            return None
        props = self._schema.get("properties") or {}
        explicit = self.property_map.get(host)
        if explicit:
            for name in props:
                if name.strip().casefold() == explicit.strip().casefold():
                    return name
            return None
        aliases = _HOST_KEYWORDS.get(host, {host})
        for name in props:
            if _norm_key(name) in aliases:
                return name
        return None

    async def _ensure_link_properties(
        self, *, skip_create_hosts: Optional[set[str]] = None
    ) -> dict[str, str]:
        """Ensure configured host columns exist; return host -> actual property name."""
        await self.ensure_database_schema()
        assert self._schema is not None
        skip_create = skip_create_hosts or set()
        props = self._schema.get("properties") or {}
        resolved: dict[str, str] = {}
        missing_to_create: dict[str, str] = {}

        for host in self.hosts:
            found = self._find_property(host)
            if found:
                resolved[host] = found
                continue
            explicit = self.property_map.get(host)
            canonical = explicit or CANONICAL_HOST_NAMES.get(host, host.title())
            # If explicit/canonical name collides with an existing property name, use it.
            existing = next((n for n in props if n.strip().casefold() == canonical.strip().casefold()), None)
            if existing:
                resolved[host] = existing
                continue
            if host in skip_create:
                # Retired/empty host (Catbox): clear an existing column only;
                # do not create a new empty column in the database schema.
                continue
            if self.create_missing_properties:
                missing_to_create[host] = canonical
            else:
                self.logger.warning("Notion property missing for %s (auto-create off)", host)

        if missing_to_create:
            # Avoid two hosts mapping to same new property name.
            used_lower = {n.strip().casefold() for n in props}
            payload_props: dict[str, Any] = {}
            for host, name in missing_to_create.items():
                candidate = name
                if candidate.strip().casefold() in used_lower:
                    continue
                payload_props[candidate] = {"rich_text": {}}
                used_lower.add(candidate.strip().casefold())
            if payload_props:
                try:
                    updated = await self._request(
                        "PATCH", f"/databases/{self.database_id}", {"properties": payload_props}
                    )
                    self._schema = updated or self._schema
                    props = self._schema.get("properties") or {}
                    for host, name in missing_to_create.items():
                        matched = next((n for n in props if n.strip().casefold() == name.strip().casefold()), None)
                        if matched:
                            resolved[host] = matched
                    self.logger.info("Notion columns created/available: %s", ", ".join(payload_props))
                except NotionSyncError as exc:
                    # Page sync can still proceed with already-existing columns.
                    self.logger.warning("Notion columns create failed: %s", exc)
        self._resolved_props = resolved
        return resolved

    async def query_batch_page(self, batch_title: str) -> Optional[dict[str, Any]]:
        await self.ensure_database_schema()
        assert self._title_property is not None
        body = {
            "filter": {
                "property": self._title_property,
                "title": {"equals": batch_title[:2000]},
            },
            "page_size": 10,
        }
        res = await self._request("POST", f"/databases/{self.database_id}/query", body)
        results = res.get("results") or []
        for page in results:
            if page.get("archived") or page.get("in_trash"):
                continue
            return page
        return None

    async def ensure_batch_page(self, batch_title: str) -> dict[str, Any]:
        page = await self.query_batch_page(batch_title)
        if page is not None:
            return page
        assert self._title_property is not None
        body = {
            "parent": {"database_id": self.database_id},
            "properties": {
                self._title_property: {
                    "title": [{"type": "text", "text": {"content": batch_title[:2000]}}]
                }
            },
        }
        page = await self._request("POST", "/pages", body)
        self.logger.info("Notion row created: %s", batch_title)
        return page

    async def _list_children(self, block_id: str) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        cursor: Optional[str] = None
        while True:
            path = f"/blocks/{block_id}/children?page_size=100"
            if cursor:
                path += f"&start_cursor={cursor}"
            res = await self._request("GET", path)
            results.extend(res.get("results") or [])
            if not res.get("has_more"):
                break
            cursor = res.get("next_cursor")
            if not cursor:
                break
        return results

    async def _append_children(self, block_id: str, blocks: list[dict[str, Any]]) -> None:
        for i in range(0, len(blocks), 100):
            chunk = blocks[i : i + 100]
            if chunk:
                await self._request(
                    "PATCH", f"/blocks/{block_id}/children", {"children": chunk}
                )

    async def _ensure_links_child_page(
        self,
        parent_page_id: str,
        host_title: str,
        lines: list[str],
    ) -> str:
        child_title = f"{host_title} links"[:2000]
        children = await self._list_children(parent_page_id)
        existing = None
        for block in children:
            if block.get("type") == "child_page" and str((block.get("child_page") or {}).get("title") or "").strip() == child_title:
                existing = block
                break
        if existing is None:
            first_blocks = [_paragraph_block(line) for line in lines[:100]]
            page = await self._request(
                "POST",
                "/pages",
                {
                    "parent": {"page_id": parent_page_id},
                    "properties": {
                        "title": {"title": [{"type": "text", "text": {"content": child_title}}]}
                    },
                    "children": first_blocks,
                },
            )
            child_id = str(page.get("id") or "")
            if len(lines) > 100:
                await self._append_children(child_id, [_paragraph_block(l) for l in lines[100:]])
            url = str(page.get("url") or "")
            if not url:
                retrieved = await self._request("GET", f"/pages/{child_id}")
                url = str(retrieved.get("url") or "")
            return url
        child_id = str(existing.get("id") or "")
        existing_blocks = await self._list_children(child_id)
        existing_text = "\n".join(_block_plain_text(b) for b in existing_blocks)
        new_lines = [line for line in lines if line.split(" - ")[-1] not in existing_text]
        if new_lines:
            await self._append_children(child_id, [_paragraph_block(line) for line in new_lines[:900]])
        page = await self._request("GET", f"/pages/{child_id}")
        return str(page.get("url") or "")

    async def sync_batch(self, batch_title: str, links_by_host: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
        """Create/update one Notion row for ``batch_title`` with upload links."""
        if not self.token or not self.database_id:
            return {"ok": False, "skipped": True, "error": "Notion config missing"}
        await self.ensure_database_schema()
        page = await self.ensure_batch_page(batch_title)
        page_id = str(page.get("id") or "")
        if not page_id:
            raise NotionSyncError("Notion page id missing")
        skip_create = {
            h for h in self.hosts
            if h == "catbox" and not (links_by_host.get(h) or [])
        }
        resolved = await self._ensure_link_properties(skip_create_hosts=skip_create)
        props_cfg = (self._schema or {}).get("properties") or {}

        updates: dict[str, Any] = {}
        updated_hosts: list[str] = []
        skipped_hosts: list[str] = []
        created_child_urls: list[str] = []
        for host in self.hosts:
            links = links_by_host.get(host) or []
            lines = format_link_lines(links)
            prop_name = resolved.get(host)
            prop_type = str((props_cfg.get(prop_name) or {}).get("type") or "") if prop_name else ""
            if not lines:
                # Catbox is intentionally retired for these batches: clear any
                # stale Catbox link left on a pre-existing row.  Other hosts are
                # left untouched so a partial run never erases curated links.
                if host == "catbox" and prop_name:
                    if prop_type == "rich_text":
                        updates[prop_name] = {"rich_text": []}
                        updated_hosts.append(host)
                    elif prop_type == "url":
                        updates[prop_name] = {"url": None}
                        updated_hosts.append(host)
                    else:
                        skipped_hosts.append(host)
                else:
                    skipped_hosts.append(host)
                continue
            if not prop_name:
                self.logger.warning("Notion property not available for %s; skipping", host)
                skipped_hosts.append(host)
                continue
            if prop_type == "rich_text":
                updates[prop_name] = {"rich_text": make_rich_text_value(lines)}
            elif prop_type == "url":
                if len(links) == 1:
                    updates[prop_name] = {"url": str(links[0].get("url") or "").strip()}
                else:
                    child_url = await self._ensure_links_child_page(
                        page_id, CANONICAL_HOST_NAMES.get(host, host.title()), lines
                    )
                    created_child_urls.append(child_url)
                    if child_url:
                        updates[prop_name] = {"url": child_url}
                    else:
                        skipped_hosts.append(host)
                        continue
            else:
                self.logger.warning(
                    "Notion property '%s' type '%s' not supported for %s links; skipping",
                    prop_name,
                    prop_type,
                    host,
                )
                skipped_hosts.append(host)
                continue
            updated_hosts.append(host)

        if updates:
            await self._request("PATCH", f"/pages/{page_id}", {"properties": updates})
        result = {
            "ok": True,
            "page_id": page_id,
            "page_url": str(page.get("url") or ""),
            "updated_hosts": updated_hosts,
            "skipped_hosts": skipped_hosts,
            "child_page_urls": created_child_urls,
        }
        self.logger.info(
            "Notion synced '%s' (updated=%s%s)",
            batch_title,
            ",".join(updated_hosts) or "none",
            f", skipped={','.join(skipped_hosts)}" if skipped_hosts else "",
        )
        return result
