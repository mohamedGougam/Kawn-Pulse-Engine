"""Newsletter & long-form editorial connector (Substack + Medium).

Fetches:
- Substack articles via Google News RSS scoped to substack.com (with keyword
  fallback for multi-word topics so narrow phrases don't return zero hits).
- Medium articles via Medium's public tag RSS feeds (/feed/tag/<slug>) for the
  topic's significant keywords, filtered by topic_matches().

No API keys required. Outputs items attributed to "Substack" and "Medium"
so they land directly in the Newsletters feed tab and share the dedicated
"Newsletter" family in round-robin card selection.
"""
from __future__ import annotations

import asyncio
import re
import time
import urllib.parse

import feedparser

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.services import connector_health
from app.utils.date_utils import parse_datetime
from app.utils.http_client import use_http_client
from app.utils.http_errors import describe_error
from app.utils.text_utils import normalize_ws, significant_tokens, strip_html, topic_matches

_NON_SLUG_RE = re.compile(r"[^a-z0-9]+")
_WORD_RE = re.compile(r"\w+", re.UNICODE)


def _clean_query(topic: str) -> str:
    return normalize_ws(re.sub(r"[()\[\]{}\"]+", " ", topic or ""))


def _medium_candidate_tags(topic: str) -> list[str]:
    cleaned = _clean_query(topic)
    full_slug = _NON_SLUG_RE.sub("-", cleaned.lower()).strip("-")
    tokens = [t for t in significant_tokens(cleaned) if len(t) >= 2]
    tags: list[str] = []
    if full_slug:
        tags.append(full_slug)
    if len(tokens) >= 2:
        pair = f"{tokens[0]}-{tokens[1]}"
        if pair not in tags:
            tags.append(pair)
    for tok in sorted(tokens, key=len, reverse=True):
        slug = _NON_SLUG_RE.sub("-", tok.lower()).strip("-")
        if slug == "ai":
            slug = "artificial-intelligence"
        if slug and slug not in tags:
            tags.append(slug)
        if len(tags) >= 3:
            break
    return tags[:3]


def _substack_queries(topic: str) -> list[tuple[str, bool]]:
    """Return [(query, require_match), ...] for Google News site:substack.com."""
    cleaned = _clean_query(topic)
    tokens = [t for t in significant_tokens(cleaned) if len(t) >= 2]
    queries: list[tuple[str, bool]] = []
    if cleaned:
        queries.append((cleaned, False))
    if len(tokens) > 2:
        broad = " ".join(sorted(tokens, key=len, reverse=True)[:2])
        if broad.lower() != cleaned.lower():
            queries.append((broad, True))
    return queries


class NewsletterRssConnector:
    name = "Newsletter"

    async def enabled(self) -> bool:
        return settings.news_enabled and (not settings.enable_mock_data)

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        jobs: list[tuple[str, str, bool]] = []

        for q, req_match in _substack_queries(topic):
            encoded = urllib.parse.quote_plus(f"{q} site:substack.com")
            jobs.append((f"https://news.google.com/rss/search?q={encoded}", "Substack", req_match))

        for tag in _medium_candidate_tags(topic):
            jobs.append((f"https://medium.com/feed/tag/{urllib.parse.quote(tag)}", "Medium", True))

        if not jobs:
            return []

        async with use_http_client(timeout=12.0, follow_redirects=True) as client:
            tasks = [
                asyncio.create_task(self._fetch_feed(client, url, outlet, topic, language, require_match=req_match))
                for url, outlet, req_match in jobs
            ]
            done, pending = await asyncio.wait(tasks, timeout=settings.news_feed_deadline_seconds)
            for t in pending:
                t.cancel()
            batches = [t.result() if not t.exception() else [] for t in tasks if t in done and not t.cancelled()]

        # Interleave Substack and Medium items evenly while deduplicating URLs.
        out: list[NormalizedRawItem] = []
        seen_urls: set[str] = set()
        idx = 0
        while len(out) < limit and any(idx < len(b) for b in batches):
            for b in batches:
                if idx < len(b):
                    item = b[idx]
                    if item.source_url not in seen_urls:
                        seen_urls.add(item.source_url)
                        out.append(item)
                        if len(out) >= limit:
                            break
            idx += 1
        return out

    async def _fetch_feed(
        self,
        client,
        url: str,
        outlet: str,
        topic: str,
        language: str | None,
        *,
        require_match: bool,
    ) -> list[NormalizedRawItem]:
        started = time.monotonic()
        try:
            resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
            resp.raise_for_status()
        except Exception as e:
            connector_health.record_failure(outlet, describe_error(e), started)
            return []

        ctype = (resp.headers.get("content-type") or "").lower()
        body = resp.text or ""
        if "text/html" in ctype and "<rss" not in body[:400].lower() and "<feed" not in body[:400].lower():
            return []

        parsed = await asyncio.to_thread(feedparser.parse, body)
        if not parsed.entries and not parsed.get("version"):
            return []

        items: list[NormalizedRawItem] = []
        for e in parsed.entries[:40]:
            source_url = getattr(e, "link", None) or getattr(e, "id", None) or ""
            if not source_url:
                continue
            title = normalize_ws(strip_html(getattr(e, "title", "") or ""))
            summary = normalize_ws(strip_html(getattr(e, "summary", "") or ""))
            text = summary if summary and len(summary) >= 25 else title
            if not text:
                continue

            if require_match and not (topic_matches(topic, text, min_token_ratio=0.4) or topic_matches(topic, title, min_token_ratio=0.4)):
                continue

            entry_source = getattr(e, "source", None)
            pub_name = normalize_ws(getattr(entry_source, "title", "") or "") if entry_source else ""
            author = (getattr(e, "author", None) or pub_name or None)

            items.append(
                NormalizedRawItem(
                    source=outlet,
                    source_url=source_url,
                    topic=topic,
                    author=author,
                    title=title or None,
                    text=text,
                    published_at=parse_datetime(getattr(e, "published", None) or getattr(e, "updated", None)),
                    engagement_count=None,
                    language=language or None,
                    external_id=None,
                )
            )
            if len(items) >= 18:
                break

        connector_health.record_success(outlet, len(items), started)
        return items
