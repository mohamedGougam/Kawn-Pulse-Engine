from __future__ import annotations

import re
import time
import urllib.parse

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.utils.date_utils import parse_datetime
from app.utils.http_client import use_http_client
from app.utils.text_utils import normalize_ws, significant_tokens, strip_html, topic_matches

_WORD_RE = re.compile(r"[A-Za-z0-9]+")


def _clean_hn_query(topic: str) -> str:
    return normalize_ws(re.sub(r"[()\[\]{}\"-]+", " ", topic or "")) or topic


def _broad_hn_query(topic: str) -> str | None:
    sig = set(significant_tokens(topic))
    words: list[str] = []
    for raw in _WORD_RE.findall(topic or ""):
        low = raw.lower()
        if low in sig or (len(low) == 2 and (raw.isupper() or any(c.isdigit() for c in raw))):
            if low not in words:
                words.append(raw)
    if len(words) <= 2:
        return None
    # Keep the 2 longest/most specific words so Algolia AND matching isn't too narrow.
    top = sorted(words, key=len, reverse=True)[:2]
    return " ".join(top)


class HackerNewsConnector:
    name = "HackerNews"

    BASE_URL = "https://hn.algolia.com/api/v1/search"

    async def enabled(self) -> bool:
        return not settings.enable_mock_data

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        cleaned = _clean_hn_query(topic)
        hits_per_page = min(limit, 50)

        async with use_http_client(timeout=12.0) as client:
            hits = await self._search(client, cleaned, hits_per_page)
            broad_hits: list[dict] = []
            if len(hits) < 6:
                broad = _broad_hn_query(topic)
                if broad and broad.lower() != cleaned.lower():
                    broad_hits = await self._search(client, broad, hits_per_page)

        items: list[NormalizedRawItem] = []
        seen_urls: set[str] = set()

        for require_match, batch in ((False, hits), (True, broad_hits)):
            for h in batch:
                obj_id = h.get("objectID")
                tags = h.get("_tags") or []

                if "comment" in tags:
                    text = normalize_ws(strip_html(h.get("comment_text") or ""))
                    title = normalize_ws(h.get("story_title") or "") or None
                    source_url = f"https://news.ycombinator.com/item?id={obj_id}" if obj_id else ""
                else:
                    title = normalize_ws(h.get("title") or h.get("story_title") or "")
                    text = normalize_ws(strip_html(h.get("story_text") or "")) or title
                    story_url = h.get("url")
                    source_url = story_url or (f"https://news.ycombinator.com/item?id={obj_id}" if obj_id else "")

                if not text and not title:
                    continue
                if not source_url or source_url in seen_urls:
                    continue
                if require_match and not topic_matches(topic, f"{title or ''} {text or ''}", min_token_ratio=0.4):
                    continue
                seen_urls.add(source_url)

                engagement = h.get("points") or h.get("num_comments") or 0
                published_at = parse_datetime(h.get("created_at"))
                author = h.get("author") or None

                items.append(
                    NormalizedRawItem(
                        source="HackerNews",
                        source_url=source_url,
                        topic=topic,
                        author=author,
                        title=title,
                        text=text or title,
                        published_at=published_at,
                        engagement_count=int(engagement) if engagement else None,
                        language=None,
                        external_id=str(obj_id) if obj_id else None,
                    )
                )
                if len(items) >= limit:
                    return items

        return items[:limit]

    async def _search(self, client, query: str, hits_per_page: int) -> list[dict]:
        q = urllib.parse.quote_plus(query)
        cutoff = int(time.time()) - max(1, settings.source_freshness_days) * 86400
        url = (
            f"{self.BASE_URL}?query={q}&tags=(story,comment)"
            f"&numericFilters=created_at_i>{cutoff}&hitsPerPage={hits_per_page}"
        )
        resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
        resp.raise_for_status()
        data = resp.json()
        return data.get("hits") or []
