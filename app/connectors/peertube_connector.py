from __future__ import annotations

import re
import urllib.parse

from app.config import settings
from app.connectors.base import NormalizedRawItem
from app.utils.date_utils import parse_datetime
from app.utils.http_client import use_http_client
from app.utils.text_utils import normalize_ws, significant_tokens, topic_matches


class PeerTubeConnector:
    """Federated video platform search (SepiaSearch global index by default)."""

    name = "PeerTube"

    async def enabled(self) -> bool:
        return not settings.enable_mock_data

    async def fetch(self, topic: str, *, limit: int, language: str | None = None) -> list[NormalizedRawItem]:
        instance = settings.peertube_instance_url.rstrip("/")
        cleaned = normalize_ws(re.sub(r"[()\[\]{}\"-]+", " ", topic or "")) or topic

        async with use_http_client(timeout=12.0) as client:
            videos = await self._search(client, instance, cleaned, limit)
            broad_videos: list[dict] = []
            if len(videos) < 4:
                tokens = sorted(significant_tokens(cleaned), key=len, reverse=True)[:2]
                if tokens:
                    broad = " ".join(tokens)
                    if broad.lower() != cleaned.lower():
                        try:
                            broad_videos = await self._search(client, instance, broad, limit)
                        except Exception:
                            broad_videos = []

        items: list[NormalizedRawItem] = []
        seen_urls: set[str] = set()

        for require_match, batch in ((False, videos), (True, broad_videos)):
            for v in batch:
                title = normalize_ws(v.get("name") or "")
                description = normalize_ws(v.get("description") or v.get("truncatedDescription") or "")
                text = description or title
                if not text:
                    continue

                uuid = v.get("uuid")
                source_url = v.get("url") or (f"{instance}/videos/watch/{uuid}" if uuid else "")
                if not source_url or source_url in seen_urls:
                    continue
                if require_match and not topic_matches(topic, f"{title} {description}", min_token_ratio=0.45):
                    continue
                seen_urls.add(source_url)

                account = v.get("account") or {}
                author = account.get("displayName") or account.get("name") or None
                engagement = int(v.get("likes") or 0) - int(v.get("dislikes") or 0)

                items.append(
                    NormalizedRawItem(
                        source="PeerTube",
                        source_url=source_url,
                        topic=topic,
                        author=author,
                        title=title or None,
                        text=text,
                        published_at=parse_datetime(v.get("publishedAt")),
                        engagement_count=engagement if engagement else None,
                        language=(v.get("language") or {}).get("id") if isinstance(v.get("language"), dict) else None,
                        external_id=str(uuid) if uuid else None,
                    )
                )
                if len(items) >= limit:
                    return items

        return items[:limit]

    async def _search(self, client, instance: str, query: str, limit: int) -> list[dict]:
        q = urllib.parse.quote_plus(query)
        url = f"{instance}/api/v1/search/videos?search={q}&count={min(limit, 25)}&sort=-publishedAt"
        resp = await client.get(url, headers={"User-Agent": settings.reddit_user_agent})
        resp.raise_for_status()
        data = resp.json()
        return data.get("data") or []
