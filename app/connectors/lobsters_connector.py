from __future__ import annotations

import asyncio
import re
import time

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.utils.date_utils import parse_datetime
from app.utils.http_client import is_http_client_patched, use_http_client
from app.utils.text_utils import normalize_ws, significant_tokens, topic_matches

_NON_TAG_CHARS_RE = re.compile(r"[^a-z0-9]+")
_hottest_cache: tuple[float, list[dict]] | None = None


def _topic_to_lobsters_tag(topic: str) -> str:
    return _NON_TAG_CHARS_RE.sub("", topic.lower())


def _candidate_tags(topic: str) -> tuple[str | None, list[str]]:
    exact = _topic_to_lobsters_tag(topic) or None
    tags: list[str] = []
    for tok in sorted(significant_tokens(topic), key=len, reverse=True):
        t = _NON_TAG_CHARS_RE.sub("", tok.lower())
        if t and t != exact and t not in tags:
            tags.append(t)
        if len(tags) >= 2:
            break
    if re.search(r"\bai\b", topic, re.IGNORECASE) and "ai" not in tags and exact != "ai":
        tags.insert(0, "ai")
    return exact, tags[:2]


class LobstersConnector:
    """Lobsters tag JSON (/t/{tag}.json) + hottest.json matching."""

    name = "Lobsters"

    BASE_URL = "https://lobste.rs"

    async def enabled(self) -> bool:
        return not settings.enable_mock_data

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        exact, keyword_tags = _candidate_tags(topic)
        tags = ([exact] if exact else []) + keyword_tags
        if not tags:
            return []

        async with use_http_client(timeout=12.0) as client:
            tag_batches = await asyncio.gather(
                *(self._fetch_tag(client, tag) for tag in tags),
                return_exceptions=True,
            )
            hottest = await self._fetch_hottest(client)

        items: list[NormalizedRawItem] = []
        seen_urls: set[str] = set()

        batches: list[tuple[bool, list[dict]]] = []
        for tag, stories in zip(tags, tag_batches):
            if isinstance(stories, BaseException):
                continue
            batches.append((tag != exact, stories))
        if hottest:
            batches.append((True, hottest))

        for require_match, stories in batches:
            for s in stories:
                title = normalize_ws(s.get("title") or "")
                description = normalize_ws(s.get("description_plain_text") or s.get("description") or "")
                text = description or title
                if not text:
                    continue

                if require_match and not topic_matches(topic, f"{title} {description}", min_token_ratio=0.4):
                    continue

                source_url = s.get("url") or s.get("comments_url") or s.get("short_id_url") or ""
                if not source_url or source_url in seen_urls:
                    continue
                seen_urls.add(source_url)

                engagement = int(s.get("score") or 0) + int(s.get("comment_count") or 0)
                short_id = s.get("short_id")

                submitter = s.get("submitter_user")
                if isinstance(submitter, dict):
                    author = submitter.get("username") or submitter.get("name")
                else:
                    author = submitter or None

                items.append(
                    NormalizedRawItem(
                        source="Lobsters",
                        source_url=source_url,
                        topic=topic,
                        author=author,
                        title=title or None,
                        text=text,
                        published_at=parse_datetime(s.get("created_at")),
                        engagement_count=engagement or None,
                        language=None,
                        external_id=short_id,
                    )
                )
                if len(items) >= limit:
                    return items

        return items[:limit]

    async def _fetch_tag(self, client, tag: str) -> list[dict]:
        url = f"{self.BASE_URL}/t/{tag}.json"
        resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
        # Lobsters returns 404 or 500 on unknown tags; treat both as no stories for that tag.
        if resp.status_code in (404, 500):
            return []
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, list) else []

    async def _fetch_hottest(self, client) -> list[dict]:
        global _hottest_cache
        if not is_http_client_patched() and _hottest_cache and time.monotonic() < _hottest_cache[0]:
            return _hottest_cache[1]
        try:
            resp = await client.get(f"{self.BASE_URL}/hottest.json", headers={"User-Agent": settings.reddit_user_agent})
            if resp.status_code >= 400:
                return []
            data = resp.json()
            stories = data if isinstance(data, list) else []
            if not is_http_client_patched():
                _hottest_cache = (time.monotonic() + 300.0, stories)
            return stories
        except Exception:
            return []
