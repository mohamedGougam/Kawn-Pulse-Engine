from __future__ import annotations

import re
import urllib.parse

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.utils.date_utils import parse_datetime
from app.utils.http_client import use_http_client
from app.utils.text_utils import normalize_ws, significant_tokens, topic_matches


def _clean_query(topic: str) -> str:
    return normalize_ws(re.sub(r"[()\[\]{}\"-]+", " ", topic or "")) or topic


class LemmyConnector:
    """Lemmy is federated, but each instance only knows about content it has
    already federated with — there's no single global search across every
    Lemmy instance. This connector targets one configured instance's public
    /api/v3/search endpoint (no auth needed for public communities).
    """

    name = "Lemmy"

    async def enabled(self) -> bool:
        return not settings.enable_mock_data

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        instance = settings.lemmy_instance_url.rstrip("/")
        cleaned = _clean_query(topic)

        async with use_http_client(timeout=12.0) as client:
            posts = await self._search(client, instance, cleaned, limit)
            broad_posts: list[dict] = []
            if len(posts) < 5:
                tokens = sorted(significant_tokens(cleaned), key=len, reverse=True)[:2]
                if tokens:
                    broad = " ".join(tokens)
                    if broad.lower() != cleaned.lower():
                        try:
                            broad_posts = await self._search(client, instance, broad, limit)
                        except Exception:
                            broad_posts = []

        items: list[NormalizedRawItem] = []
        seen_urls: set[str] = set()

        for require_match, batch in ((False, posts), (True, broad_posts)):
            for p in batch:
                post = p.get("post") or {}
                title = normalize_ws(post.get("name") or "")
                body = normalize_ws(post.get("body") or "")
                text = body or title
                if not text:
                    continue

                source_url = post.get("ap_id") or ""
                if not source_url or source_url in seen_urls:
                    continue
                if require_match and not topic_matches(topic, f"{title} {body}", min_token_ratio=0.45):
                    continue
                seen_urls.add(source_url)

                post_id = post.get("id")
                creator = (p.get("creator") or {}).get("name")
                counts = p.get("counts") or {}

                items.append(
                    NormalizedRawItem(
                        source="Lemmy",
                        source_url=source_url,
                        topic=topic,
                        author=creator,
                        title=title or None,
                        text=text,
                        published_at=parse_datetime(post.get("published")),
                        engagement_count=int(counts.get("score") or post.get("score") or 0) or None,
                        language=None,
                        external_id=str(post_id) if post_id is not None else None,
                    )
                )
                if len(items) >= limit:
                    return items

        return items[:limit]

    async def _search(self, client, instance: str, query: str, limit: int) -> list[dict]:
        q = urllib.parse.quote_plus(query)
        url = f"{instance}/api/v3/search?q={q}&type_=Posts&sort=New&limit={min(limit, 50)}"
        resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
        resp.raise_for_status()
        data = resp.json()

        posts = data.get("posts")
        if posts is None:
            results = data.get("results")
            if not isinstance(results, list):
                raise ValueError(f"unrecognized Lemmy search response; top-level keys: {sorted(data)[:8]}")
            posts = [r for r in results if isinstance(r, dict) and isinstance(r.get("post"), dict)]
        return posts
