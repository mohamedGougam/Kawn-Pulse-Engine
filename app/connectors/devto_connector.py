from __future__ import annotations

import asyncio
import re

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.utils.date_utils import parse_datetime
from app.utils.http_client import use_http_client
from app.utils.text_utils import normalize_ws, significant_tokens, topic_matches

_NON_TAG_CHARS_RE = re.compile(r"[^a-z0-9]+")


def _topic_to_devto_tag(topic: str) -> str:
    """Dev.to tags are lowercase, no spaces/punctuation (e.g. "webdev")."""
    return _NON_TAG_CHARS_RE.sub("", topic.lower())


def _candidate_tags(topic: str) -> tuple[str | None, list[str]]:
    exact = _topic_to_devto_tag(topic) or None
    keywords: list[str] = []
    for tok in sorted(significant_tokens(topic), key=len, reverse=True):
        t = _NON_TAG_CHARS_RE.sub("", tok.lower())
        if t and t != exact and t not in keywords:
            keywords.append(t)
        if len(keywords) >= 3:
            break
    # Keep "ai" if present since significant_tokens skips 2-letter words.
    if re.search(r"\bai\b", topic, re.IGNORECASE) and "ai" not in keywords and exact != "ai":
        keywords.insert(0, "ai")
    return exact, keywords[:3]


class DevToConnector:
    """Dev.to's public articles API needs no authentication for reads."""

    name = "DevTo"

    BASE_URL = "https://dev.to/api/articles"

    async def enabled(self) -> bool:
        return not settings.enable_mock_data

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        exact, keyword_tags = _candidate_tags(topic)
        tags = ([exact] if exact else []) + keyword_tags
        if not tags:
            return []

        async with use_http_client(timeout=12.0) as client:
            batches = await asyncio.gather(
                *(self._fetch_tag(client, tag, limit) for tag in tags),
                return_exceptions=True,
            )

        failures = [b for b in batches if isinstance(b, BaseException)]
        if failures and len(failures) == len(batches):
            raise failures[0]

        items: list[NormalizedRawItem] = []
        seen_urls: set[str] = set()
        for tag, articles in zip(tags, batches):
            if isinstance(articles, BaseException):
                continue
            is_exact = tag == exact
            for a in articles:
                title = normalize_ws(a.get("title") or "")
                description = normalize_ws(a.get("description") or "")
                text = description or title
                if not text:
                    continue
                if not is_exact and not (
                    topic_matches(topic, f"{title} {description}", min_token_ratio=0.4)
                ):
                    continue

                source_url = a.get("url") or ""
                if not source_url or source_url in seen_urls:
                    continue
                seen_urls.add(source_url)

                user = a.get("user") or {}
                author = user.get("name") or user.get("username") or None
                engagement = int(a.get("positive_reactions_count") or 0) + int(a.get("comments_count") or 0)
                article_id = a.get("id")

                items.append(
                    NormalizedRawItem(
                        source="DevTo",
                        source_url=source_url,
                        topic=topic,
                        author=author,
                        title=title or None,
                        text=text,
                        published_at=parse_datetime(a.get("published_at")),
                        engagement_count=engagement or None,
                        language=None,
                        external_id=str(article_id) if article_id is not None else None,
                    )
                )
                if len(items) >= limit:
                    return items

        return items[:limit]

    async def _fetch_tag(self, client, tag: str, limit: int) -> list[dict]:
        url = f"{self.BASE_URL}?tag={tag}&per_page={min(max(limit, 15), 35)}"
        resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, list) else []
