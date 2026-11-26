from __future__ import annotations

import asyncio
import re
import time
import urllib.parse

import feedparser

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.services import connector_health
from app.services.outlet_registry import (
    canonical_outlet_name,
    outlet_for_article_url,
    outlet_name_for_feed_url,
    regional_outlet_feeds,
)
from app.utils.date_utils import parse_datetime
from app.utils.http_client import is_http_client_patched, use_http_client
from app.utils.http_errors import BAD_RESPONSE, ErrorInfo, describe_error
from app.utils.text_utils import normalize_ws, topic_matches


_LANG_REGION = {
    "en": ("en", "US"),
    "ar": ("ar", "SA"),
    "fr": ("fr", "FR"),
    "es": ("es", "ES"),
    "de": ("de", "DE"),
    "pt": ("pt", "BR"),
    "it": ("it", "IT"),
    "ru": ("ru", "RU"),
    "he": ("he", "IL"),
    "hi": ("hi", "IN"),
    "ja": ("ja", "JP"),
    "ko": ("ko", "KR"),
    "zh": ("zh", "CN"),
    "tr": ("tr", "TR"),
}


# Maps a distinctive fragment of each fixed outlet feed's URL (see
# settings.major_outlet_rss_feeds) to the publisher's display name, so
# items pulled from these feeds are attributed to the actual outlet
# ("BBC", "CNN", "Al Arabiya", "Euronews", ...) instead of the generic
# connector name "News". Checked with simple substring matching against
# the feed URL, not the entry/article URL, since outlets sometimes proxy
# article links through other domains.
_OUTLET_NAME_BY_URL_FRAGMENT: list[tuple[str, str]] = [
    ("bbci.co.uk", "BBC"),
    ("cnn.com", "CNN"),
    ("nytimes.com", "NYT"),
    ("aljazeera.com", "Al Jazeera"),
    ("alarabiya.net", "Al Arabiya"),
    ("euronews", "Euronews"),
    ("reuters.com", "Reuters"),
    ("france24.com", "France24"),
]


def _outlet_name_for_feed_url(feed_url: str) -> str | None:
    # Regional outlets are defined in app/services/outlet_registry.py (feed
    # URL, domains and visibility in one place); the list above only covers
    # the global outlets configured through settings.major_outlet_rss_feeds.
    registry_name = outlet_name_for_feed_url(feed_url)
    if registry_name:
        return registry_name
    for fragment, outlet_name in _OUTLET_NAME_BY_URL_FRAGMENT:
        if fragment in feed_url:
            return outlet_name
    return None


# In-memory cache for static section RSS feeds (BBC, CNN, NYT, regional outlets).
# These feeds do not depend on the search query, so caching their parsed entries
# avoids re-downloading and re-parsing ~12 XML feeds on every topic refresh.
_static_feed_cache: dict[str, tuple[float, list[dict]]] = {}


def reset_feed_cache() -> None:
    """Test helper."""
    _static_feed_cache.clear()


def _interleave(batches: list[list], limit: int) -> list:
    """Round-robin across feeds, then truncate, capping single-feed dominance."""
    out: list = []
    # Don't let one high-volume feed (e.g. Reuters-scoped search) fill >60%
    # when other feeds also contributed items.
    non_empty = sum(1 for b in batches if b)
    per_batch_cap = max(8, (limit * 2) // 3) if non_empty > 1 else limit
    i = 0
    while len(out) < limit and any(i < min(len(b), per_batch_cap) for b in batches):
        for b in batches:
            if i < min(len(b), per_batch_cap):
                out.append(b[i])
                if len(out) >= limit:
                    break
        i += 1
    return out


class NewsRssConnector:
    name = "News"

    async def enabled(self) -> bool:
        return settings.news_enabled

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        hl, gl = _LANG_REGION.get((language or "").lower(), (None, None))
        clean_topic = normalize_ws(re.sub(r"[()\[\]{}\"]+", " ", topic or "")) or topic

        # Query-templated feeds: Google News search + the Reuters workaround
        # (Reuters has published no public RSS since 2020, so this scopes a
        # Google News search to reuters.com instead of a dead feed URL).
        # Every entry here is already query-relevant, no client-side
        # filtering needed.
        templated_feeds = settings.rss_feed_templates() + [settings.reuters_rss_workaround_template]

        fetch_jobs: list[tuple[str, bool]] = []
        for tpl in templated_feeds:
            url = tpl.format(query=urllib.parse.quote_plus(clean_topic))
            if hl and gl and "news.google.com" in url and "hl=" not in url:
                sep = "&" if "?" in url else "?"
                url = f"{url}{sep}hl={hl}&gl={gl}&ceid={gl}:{hl}"
            fetch_jobs.append((url, False))

        # Fixed-URL outlet feeds (CNN/BBC/NYT/Al Jazeera): these publish
        # whole sections, not per-query search results, so every entry has
        # to be matched against the topic ourselves.
        # Plus the regional outlets from the registry. De-duplicated, so a
        # URL that is both in an env-provided MAJOR_OUTLET_RSS_FEEDS and in
        # the registry (France24 used to live only in the former) is fetched
        # once, not twice.
        fixed_urls = list(dict.fromkeys(
            settings.major_outlet_feeds() + [f.feed_url for f in regional_outlet_feeds()]
        ))
        for url in fixed_urls:
            fetch_jobs.append((url, True))

        async with use_http_client(timeout=15.0, follow_redirects=True) as client:
            tasks = [
                asyncio.create_task(self._fetch_feed(client, url, topic, language, require_match=require_match))
                for url, require_match in fetch_jobs
            ]
            # Take whatever has answered by the deadline; don't let one slow feed
            # (or a dead one hanging until its own 15s timeout) cost every other
            # feed's results too.
            done, pending = await asyncio.wait(tasks, timeout=settings.news_feed_deadline_seconds)
            for t in pending:
                t.cancel()
            results = [t.result() if not t.exception() else [] for t in tasks if t in done and not t.cancelled()]

        return _interleave(results, limit)

    async def _fetch_feed(
        self,
        client,
        url: str,
        topic: str,
        language: str | None,
        *,
        require_match: bool,
    ) -> list[NormalizedRawItem]:
        feed_outlet_name = _outlet_name_for_feed_url(url)
        health_key = feed_outlet_name or (urllib.parse.urlparse(url).hostname or "news-feed")
        started = time.monotonic()

        raw_entries: list[dict] | None = None
        use_cache = (
            require_match
            and settings.news_static_feed_cache_ttl_seconds > 0
            and not is_http_client_patched()
        )
        if use_cache:
            cached = _static_feed_cache.get(url)
            if cached and time.monotonic() < cached[0]:
                raw_entries = cached[1]

        if raw_entries is None:
            try:
                resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
                resp.raise_for_status()
            except Exception as e:
                connector_health.record_failure(health_key, describe_error(e), started)
                return []

            ctype = (resp.headers.get("content-type") or "").lower()
            body = resp.text or ""
            if "text/html" in ctype and "<rss" not in body[:400].lower() and "<feed" not in body[:400].lower():
                connector_health.record_failure(
                    health_key,
                    ErrorInfo(BAD_RESPONSE, "response was not a valid RSS/Atom feed (HTML returned)"),
                    started,
                )
                return []

            # CPU-bound and synchronous: on the event loop, ~15 feeds parsed back to
            # back froze every other connector (and the search's own timers).
            parsed = await asyncio.to_thread(feedparser.parse, body)
            if not parsed.entries and not parsed.get("version"):
                connector_health.record_failure(
                    health_key,
                    ErrorInfo(BAD_RESPONSE, "response was not a valid RSS/Atom feed (no entries could be parsed)"),
                    started,
                )
                return []

            raw_entries = []
            for e in parsed.entries:
                source_url = getattr(e, "link", None) or getattr(e, "id", None) or url
                title = normalize_ws(getattr(e, "title", "") or "")
                summary = normalize_ws(getattr(e, "summary", "") or "")
                text = summary if summary else title
                if not text:
                    continue
                entry_source = getattr(e, "source", None)
                entry_outlet_name = normalize_ws(getattr(entry_source, "title", "") or "") if entry_source else ""
                raw_entries.append({
                    "source_url": source_url,
                    "title": title,
                    "text": text,
                    "published_at": parse_datetime(getattr(e, "published", None) or getattr(e, "updated", None)),
                    "author": getattr(e, "author", None) or None,
                    "entry_outlet_name": entry_outlet_name,
                })

            if use_cache:
                _static_feed_cache[url] = (
                    time.monotonic() + settings.news_static_feed_cache_ttl_seconds,
                    raw_entries,
                )

        items: list[NormalizedRawItem] = []
        for e in raw_entries:
            title = e["title"]
            text = e["text"]
            if require_match and not (topic_matches(topic, text) or topic_matches(topic, title)):
                continue

            source_url = e["source_url"]
            entry_outlet_name = e["entry_outlet_name"]
            resolved_outlet = (
                feed_outlet_name
                or outlet_for_article_url(source_url)
                or canonical_outlet_name(entry_outlet_name)
            )
            outlet_name = (resolved_outlet or "News")[:40]
            author = e["author"] or (entry_outlet_name if not resolved_outlet and entry_outlet_name else None)

            items.append(
                NormalizedRawItem(
                    source=outlet_name,
                    source_url=source_url,
                    topic=topic,
                    author=author,
                    title=title or None,
                    text=text or None,
                    published_at=e["published_at"],
                    engagement_count=None,
                    language=(language or None),
                    external_id=None,
                )
            )

        connector_health.record_success(health_key, len(items), started)
        return items

