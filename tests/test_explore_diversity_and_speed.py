"""Regression tests for Explore card diversity/volume and connector fallbacks."""
from datetime import datetime
from unittest.mock import patch

import httpx
import pytest

from app.config import settings
from app.connectors.devto_connector import DevToConnector
from app.connectors.hackernews_connector import HackerNewsConnector
from app.connectors.lobsters_connector import LobstersConnector
from app.connectors.newsletter_connector import NewsletterRssConnector
from app.connectors.peertube_connector import PeerTubeConnector
from app.models.db_models import PulseCard
from app.repositories.topic_repository import TopicRepository
from app.services.ai_service import AIService
from app.services.category_service import category_for_source
from app.services.normalization_service import NormalizedItem
from app.services.pulse_card_service import PulseCardService, connector_family_for_source


@pytest.fixture
def http(monkeypatch):
    real = httpx.AsyncClient
    state = {"handler": lambda request: httpx.Response(500), "calls": []}

    def factory(*args, **kwargs):
        kwargs.pop("transport", None)

        def handler(request):
            state["calls"].append(request)
            return state["handler"](request)

        return real(*args, transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", factory)
    return state


def test_newsletter_and_social_categories():
    assert category_for_source("Substack") == "newsletter"
    assert category_for_source("Medium") == "newsletter"
    assert category_for_source("TechCrunch") == "newsletter"
    assert category_for_source("Lemmy") == "social"
    assert category_for_source("Lobsters") == "social"
    assert category_for_source("PeerTube") == "social"
    assert connector_family_for_source("Substack") == "Newsletter"
    assert connector_family_for_source("Medium") == "Newsletter"


def test_card_builder_caps_wikipedia_and_preserves_social_and_newsletter():
    svc = PulseCardService(AIService())
    items: list[NormalizedItem] = []
    for i in range(15):
        items.append(NormalizedItem(
            source="Wikipedia", source_url=f"https://en.wikipedia.org/wiki/Talk:{i}",
            topic="Smart AI Assistants", author=None,
            text=f"Wikipedia noticeboard editing policy discussion item number {i} for review.",
            title=f"Talk {i}", published_at=datetime.utcnow(), engagement_count=None,
            language="en", external_id=f"w{i}",
        ))
    for i in range(10):
        items.append(NormalizedItem(
            source="Mastodon", source_url=f"https://mastodon.social/@u/{i}",
            topic="Smart AI Assistants", author="u",
            text=f"People are building smart AI assistants locally today number {i}.",
            title=None, published_at=datetime.utcnow(), engagement_count=i,
            language="en", external_id=f"m{i}",
        ))
    for i in range(10):
        items.append(NormalizedItem(
            source="Substack", source_url=f"https://example.substack.com/p/{i}",
            topic="Smart AI Assistants", author="Writer",
            text=f"Weekly AI digest covering smart assistants and tool adoption {i}.",
            title=f"AI Digest {i}", published_at=datetime.utcnow(), engagement_count=None,
            language="en", external_id=f"s{i}",
        ))

    drafts = svc.build_cards("Smart AI Assistants", items, max_cards=24)
    sources = [items[d.source_index].source for d in drafts]
    assert len(drafts) == 24
    assert sources.count("Mastodon") == 10
    assert sources.count("Substack") == 10
    assert sources.count("Wikipedia") == 4  # only fills remaining 4 slots after all social+newsletter taken

    # When plenty of social + newsletter items exist, Wikipedia stays capped <= 3.
    more_items = items + [
        NormalizedItem(
            source="Mastodon", source_url=f"https://mastodon.social/@u/extra-{i}",
            topic="Smart AI Assistants", author="u",
            text=f"Extra social media reaction on smart AI assistants number {i}.",
            title=None, published_at=datetime.utcnow(), engagement_count=i,
            language="en", external_id=f"me{i}",
        )
        for i in range(10)
    ]
    capped_drafts = svc.build_cards("Smart AI Assistants", more_items, max_cards=24)
    capped_sources = [more_items[d.source_index].source for d in capped_drafts]
    assert len(capped_drafts) == 24
    assert capped_sources.count("Wikipedia") <= 3
    assert capped_sources.count("Mastodon") + capped_sources.count("Substack") >= 21


async def test_explore_feed_balances_categories_and_deep_filters_per_category(db):
    from httpx import ASGITransport, AsyncClient
    from app.main import app

    subject = "Explore Balance Subject"
    topic = await TopicRepository().upsert(db, subject)
    await db.commit()

    # Seed 15 News, 8 Wikipedia, and 8 Mastodon cards on the same topic.
    for i in range(15):
        db.add(PulseCard(
            topic_id=topic.id, source_item_id=f"n{i}", quote=f"News quote {i}",
            source="Reuters", source_url=f"https://reuters.com/{i}", display_label="Reuters quote",
        ))
    for i in range(8):
        db.add(PulseCard(
            topic_id=topic.id, source_item_id=f"w{i}", quote=f"Wiki note {i}",
            source="Wikipedia", source_url=f"https://en.wikipedia.org/{i}", display_label="Wikipedia reaction",
        ))
    for i in range(8):
        db.add(PulseCard(
            topic_id=topic.id, source_item_id=f"m{i}", quote=f"Mastodon post {i}",
            source="Mastodon", source_url=f"https://mastodon.social/@a/{i}", display_label="Mastodon post",
        ))
    await db.commit()

    with patch("app.config.settings.Discover_subjects", [subject]):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
            all_cards = (await client.get("/api/topics/explore-feed")).json()
            social_cards = (await client.get("/api/topics/explore-feed", params={"category": "social_media"})).json()
            news_cards = (await client.get("/api/topics/explore-feed", params={"category": "newsletters"})).json()

    assert sum(1 for c in all_cards if c["category"] == "social") == 6
    assert sum(1 for c in all_cards if c["category"] == "newsletter") == 6
    assert sum(1 for c in all_cards if c["category"] == "other") == 2
    assert len(social_cards) == 8
    assert len(news_cards) == 12


async def test_connector_fallbacks_for_devto_hn_lobsters_peertube_and_newsletter(http, monkeypatch):
    monkeypatch.setattr(settings, "enable_mock_data", False)

    def handler(request):
        url = str(request.url)
        if "dev.to/api/articles" in url:
            if "tag=smartaiassistants" in url:
                return httpx.Response(200, json=[])
            return httpx.Response(200, json=[{
                "id": 1, "title": "Building Smart AI Assistants in Python",
                "description": "How smart assistants work in practice.",
                "url": "https://dev.to/a/smart-ai-assistants", "published_at": "2026-11-20T10:00:00Z",
                "positive_reactions_count": 12, "comments_count": 3, "user": {"username": "dev"},
            }])
        if "hn.algolia.com" in url:
            if "Smart+AI+Assistants" in url:
                return httpx.Response(200, json={"hits": []})
            return httpx.Response(200, json={"hits": [{
                "objectID": "99", "title": "Smart AI assistants are changing search",
                "url": "https://example.org/hn99", "_tags": ["story"], "points": 44,
                "created_at": "2026-11-20T10:00:00Z", "author": "pg",
            }]})
        if "lobste.rs/t/" in url:
            return httpx.Response(500)
        if "lobste.rs/hottest.json" in url:
            return httpx.Response(200, json=[{
                "short_id": "abc", "title": "Smart AI assistants benchmarked",
                "url": "https://example.org/lob", "score": 15, "comment_count": 2,
                "created_at": "2026-11-20T10:00:00Z", "submitter_user": "alice",
            }])
        if "api/v1/search/videos" in url:
            return httpx.Response(200, json={"data": [{
                "uuid": "vid-1", "name": "Smart AI assistants demo",
                "description": "Walkthrough of smart AI assistants.",
                "url": "https://peertube.example/videos/watch/vid-1",
                "publishedAt": "2026-11-20T10:00:00Z", "likes": 5, "dislikes": 0,
                "account": {"displayName": "Creator"},
            }]})
        if "news.google.com" in url or "medium.com/feed/tag" in url:
            rss = (
                '<?xml version="1.0"?><rss version="2.0"><channel><title>Feed</title>'
                '<item><title>Smart AI Assistants Weekly</title>'
                '<link>https://example.substack.com/p/smart-ai</link>'
                '<description>Deep dive into smart AI assistants this week.</description></item>'
                '</channel></rss>'
            )
            return httpx.Response(200, text=rss, headers={"content-type": "application/xml"})
        return httpx.Response(404)

    http["handler"] = handler

    devto_items = await DevToConnector().fetch("Smart AI Assistants", limit=10)
    hn_items = await HackerNewsConnector().fetch("Smart AI Assistants", limit=10)
    lob_items = await LobstersConnector().fetch("Smart AI Assistants", limit=10)
    pt_items = await PeerTubeConnector().fetch("Smart AI Assistants", limit=10)
    nl_items = await NewsletterRssConnector().fetch("Smart AI Assistants", limit=10)

    assert len(devto_items) == 1 and devto_items[0].source == "DevTo"
    assert len(hn_items) == 1 and hn_items[0].source == "HackerNews"
    assert len(lob_items) == 1 and lob_items[0].source == "Lobsters"
    assert len(pt_items) == 1 and pt_items[0].source_url == "https://peertube.example/videos/watch/vid-1"
    assert len(nl_items) >= 1 and {i.source for i in nl_items} <= {"Substack", "Medium"}


async def test_explore_and_bulk_cards_pagination(db):
    from httpx import ASGITransport, AsyncClient
    from unittest.mock import patch
    from app.main import app
    from app.models.db_models import PulseCard, Topic

    subject = "Paginated Pulse Topic"
    topic = Topic(query=subject)
    db.add(topic)
    await db.flush()

    for i in range(18):
        db.add(PulseCard(
            topic_id=topic.id, source_item_id=f"s{i}", quote=f"Substack deep note {i}",
            source="Substack", source_url=f"https://example.substack.com/{i}", display_label="Substack post",
        ))
    for i in range(12):
        db.add(PulseCard(
            topic_id=topic.id, source_item_id=f"m{i}", quote=f"Mastodon thread {i}",
            source="Mastodon", source_url=f"https://mastodon.social/@user/{i}", display_label="Mastodon post",
        ))
    await db.commit()

    with patch("app.config.settings.Discover_subjects", [subject]):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as client:
            p1_all = (await client.get("/api/topics/explore-feed", params={"page": 1})).json()
            p2_all = (await client.get("/api/topics/explore-feed", params={"page": 2})).json()
            p1_news = (await client.get("/api/topics/explore-feed", params={"category": "newsletters", "page": 1})).json()
            p2_news = (await client.get("/api/topics/explore-feed", params={"category": "newsletters", "page": 2})).json()
            b1 = (await client.post("/api/topics/bulk-cards", json={"topic_ids": [topic.id], "page": 1, "limit_per_topic": 6})).json()
            b2 = (await client.post("/api/topics/bulk-cards", json={"topic_ids": [topic.id], "page": 2, "limit_per_topic": 6})).json()

    assert len(p1_all) == 14
    assert len(p2_all) == 14
    assert not ({c["id"] for c in p1_all} & {c["id"] for c in p2_all})
    assert len(p1_news) == 12
    assert len(p2_news) == 6
    assert not ({c["id"] for c in p1_news} & {c["id"] for c in p2_news})
    assert len(b1) == 6 and len(b2) == 6
    assert not ({c["id"] for c in b1} & {c["id"] for c in b2})
